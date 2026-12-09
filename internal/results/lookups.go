package results

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"

	"github.com/ritikmahy5/cairn/internal/config"
)

// A live request run also records, in lookups.json, how its segment
// lookups spread over the index replicas and what the routers saw of
// them. It is computed from the metrics scrapes alone, over the same
// window as the summary, so the validator can recompute it. Simulation
// runs report their own imbalance and have no such file.

// LookupLoad is the lookup load of a live request run.
type LookupLoad struct {
	SchemaVersion int   `json:"schema_version"`
	WindowStartNs int64 `json:"window_start_ns"`
	WindowEndNs   int64 `json:"window_end_ns"`
	// StartUnixNs is when the run's clock read zero, which places the
	// scrapes (stamped in Unix time) in the run's time.
	StartUnixNs int64            `json:"start_unix_ns"`
	Replicas    []ReplicaLookups `json:"replicas"`
	// Imbalance is the busiest replica's lookups per second over the mean
	// replica's (1 is perfectly even); ShardImbalance is the same over
	// shards, each the sum of its replicas. Both are nil unless every
	// replica's rate was measured and some replica answered lookups;
	// ShardImbalance also needs every replica named replica-<shard>-<n>.
	Imbalance      *float64        `json:"imbalance"`
	ShardImbalance *float64        `json:"shard_imbalance"`
	Routers        []RouterLookups `json:"routers"`
}

// ReplicaLookups is one replica's share of the lookups.
type ReplicaLookups struct {
	Node  string `json:"node"`
	Shard *int   `json:"shard"`
	// LookupsPerS is the replica's lookups answered per second between the
	// first scrape at or after the window start and the last at or before
	// its end; nil without two such scrapes.
	LookupsPerS *float64 `json:"lookups_per_s"`
	// SegmentsPerS is the same rate for segments looked up, which differs
	// from LookupsPerS when lookups are batched by shard. It is left out
	// when the replica did not export the counter (runs recorded before
	// it existed), so their lookups.json stays as it was.
	SegmentsPerS *float64 `json:"segments_per_s,omitempty"`
	Scrapes      int      `json:"scrapes"`
}

// RouterLookups is what one router counted between the first and last of
// its scrapes in the window; every count is nil without two such scrapes.
type RouterLookups struct {
	Node      string   `json:"node"`
	Decisions *float64 `json:"decisions"`
	Sent      *float64 `json:"lookups_sent"`
	Responses *float64 `json:"lookup_responses"`
	Late      *float64 `json:"lookup_late"`
	Timeouts  *float64 `json:"lookup_timeouts"`
	Hedges    *float64 `json:"hedges"`
	Errors    *float64 `json:"lookup_errors"`
	// CacheHits and CacheMisses are the segment cache's counts (zero
	// without a cache).
	CacheHits   *float64 `json:"cache_hits"`
	CacheMisses *float64 `json:"cache_misses"`
	Scrapes     int      `json:"scrapes"`
}

var replicaNode = regexp.MustCompile(`^replica-(\d+)-\d+$`)

// ComputeLookupLoad summarizes the lookups of a live request run from its
// scrapes. startUnixNs is when the run's clock read zero.
func ComputeLookupLoad(scrapes []Scrape, cfg *config.Config, startUnixNs int64) LookupLoad {
	ws, we := int64(cfg.Warmup()), int64(cfg.Duration())
	ll := LookupLoad{SchemaVersion: SchemaVersion, WindowStartNs: ws, WindowEndNs: we, StartUnixNs: startUnixNs}
	replicas, routers := map[string][]Scrape{}, map[string][]Scrape{}
	for _, s := range scrapes {
		if _, ok := s.Value["cairn_replica_lookups_total"]; ok {
			replicas[s.Node] = append(replicas[s.Node], s)
		}
		if _, ok := s.Value["cairn_router_decisions_total"]; ok {
			routers[s.Node] = append(routers[s.Node], s)
		}
	}
	// inWindow returns ss's scrapes inside the window, in time order.
	inWindow := func(ss []Scrape) []*Scrape {
		var out []*Scrape
		for i := range ss {
			if t := ss[i].AtNs - startUnixNs; t >= ws && t <= we {
				out = append(out, &ss[i])
			}
		}
		return out
	}

	measured, named := len(replicas) > 0, true
	var rates []float64
	byShard := map[int]float64{}
	for _, node := range slices.Sorted(maps.Keys(replicas)) {
		r := ReplicaLookups{Node: node, Scrapes: len(replicas[node])}
		if m := replicaNode.FindStringSubmatch(node); m != nil {
			s, err := strconv.Atoi(m[1])
			if err == nil {
				r.Shard = &s
			}
		}
		named = named && r.Shard != nil
		w := inWindow(replicas[node])
		if len(w) >= 2 && w[len(w)-1].AtNs > w[0].AtNs {
			secs := float64(w[len(w)-1].AtNs-w[0].AtNs) / 1e9
			v := counterBetween(w, "cairn_replica_lookups_total") / secs
			r.LookupsPerS = &v
			rates = append(rates, v)
			if r.Shard != nil {
				byShard[*r.Shard] += v
			}
			// Only from scrapes that all carry the segment counter: a missing
			// value would read as zero, which looks like a restart.
			if !slices.ContainsFunc(w, func(s *Scrape) bool { _, ok := s.Value["cairn_replica_lookup_segments_total"]; return !ok }) {
				sv := counterBetween(w, "cairn_replica_lookup_segments_total") / secs
				r.SegmentsPerS = &sv
			}
		} else {
			measured = false
		}
		ll.Replicas = append(ll.Replicas, r)
	}
	if measured {
		ll.Imbalance = maxOverMean(rates)
		if named {
			// In shard order: a float sum depends on its order, and the
			// validator must get exactly the same value.
			var perShard []float64
			for _, s := range slices.Sorted(maps.Keys(byShard)) {
				perShard = append(perShard, byShard[s])
			}
			ll.ShardImbalance = maxOverMean(perShard)
		}
	}

	for _, node := range slices.Sorted(maps.Keys(routers)) {
		r := RouterLookups{Node: node, Scrapes: len(routers[node])}
		if w := inWindow(routers[node]); len(w) >= 2 {
			count := func(name string) *float64 {
				v := counterBetween(w, name)
				return &v
			}
			r.Decisions, r.Sent = count("cairn_router_decisions_total"), count("cairn_router_lookups_sent_total")
			r.Responses, r.Late = count("cairn_router_lookup_responses_total"), count("cairn_router_lookup_late_total")
			r.Timeouts, r.Hedges = count("cairn_router_lookup_timeouts_total"), count("cairn_router_hedges_total")
			r.Errors = count("cairn_router_lookup_errors_total")
			r.CacheHits, r.CacheMisses = count("cairn_router_cache_hits_total"), count("cairn_router_cache_misses_total")
		}
		ll.Routers = append(ll.Routers, r)
	}
	return ll
}

// maxOverMean returns max/mean of xs, or nil if the mean is not positive.
func maxOverMean(xs []float64) *float64 {
	var sum, top float64
	for _, x := range xs {
		sum += x
		top = max(top, x)
	}
	if len(xs) == 0 || sum <= 0 {
		return nil
	}
	v := top / (sum / float64(len(xs)))
	return &v
}

// validateLookups checks lookups.json against the lookup load recomputed
// from the scrapes.
func validateLookups(dir string, scrapes []Scrape, cfg *config.Config) error {
	var stored LookupLoad
	if err := decodeStrict(filepath.Join(dir, "lookups.json"), &stored); err != nil {
		return err
	}
	a, _ := marshal(stored)
	b, _ := marshal(ComputeLookupLoad(scrapes, cfg, stored.StartUnixNs))
	if !bytes.Equal(a, b) {
		return errors.New("lookups.json does not match the lookup load recomputed from metrics/")
	}
	return nil
}

// hasLookups reports whether dir has a lookups.json; runs recorded before
// it existed do not.
func hasLookups(dir string) (bool, error) {
	_, err := os.Stat(filepath.Join(dir, "lookups.json"))
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, os.ErrNotExist):
		return false, nil
	default:
		return false, fmt.Errorf("lookups.json: %w", err)
	}
}
