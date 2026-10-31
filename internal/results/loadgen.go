package results

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/ritikmahy5/cairn/internal/config"
)

// A load-generator run (workload kind "mutations") has no requests: its
// agents are fed cache events at a fixed rate and the run measures what
// the index ingests. Its directory holds the manifest, the resolved
// config, timeseries.jsonl.gz of LoadBuckets, the metrics scrapes,
// invariants.json and a LoadSummary computed from the time series and the
// scrapes alone, so the validator can recompute it.

// LoadBucket is the agents' state at the end of one second of a
// load-generator run. Counters are cumulative from the start of the run.
type LoadBucket struct {
	TNs      int64  `json:"t_ns"` // time since the start of the run
	Offered  uint64 `json:"offered"`
	Acked    uint64 `json:"acked"`   // acknowledged by every replica of their shard
	Pending  uint64 `json:"pending"` // waiting to be batched
	Unacked  uint64 `json:"unacked"` // sent, not yet acknowledged by every replica
	Dropped  uint64 `json:"dropped"` // dropped before reaching a stream (retransmitted later)
	Overflow uint64 `json:"overflow"`
}

// LoadSummary is the summary of a load-generator run.
type LoadSummary struct {
	SchemaVersion int    `json:"schema_version"`
	WindowStartNs int64  `json:"window_start_ns"`
	WindowEndNs   int64  `json:"window_end_ns"`
	TimeUnit      string `json:"time_unit"`
	// StartUnixNs is when the run's clock read zero, which places the
	// scrapes (stamped in Unix time) in the run's time; OfferEndNs is when
	// offering stopped.
	StartUnixNs int64 `json:"start_unix_ns"`
	OfferEndNs  int64 `json:"offer_end_ns"`
	// OfferedPerS and AckedPerS are mutations offered and acknowledged per
	// second in the window; nil without two load samples in it (a starved
	// load generator can miss the window), since nothing was measured.
	OfferedPerS *float64 `json:"offered_per_s"`
	AckedPerS   *float64 `json:"acked_per_s"`
	// Backlog is pending + unacked mutations at the end of the window, and
	// the most it reached in the window; nil without a load sample in it.
	BacklogEnd *uint64 `json:"backlog_end"`
	BacklogMax *uint64 `json:"backlog_max"`
	// DrainedAtNs is when, after offering stopped, every mutation had been
	// acknowledged; nil if the backlog never drained.
	DrainedAtNs *int64 `json:"drained_at_ns"`
	// AppliedPerS is the replicas' total applied rate over the window; nil
	// unless every replica's rate was measured.
	AppliedPerS *float64         `json:"applied_per_s"`
	Replicas    []ReplicaSummary `json:"replicas"`
	Extra       map[string]any   `json:"extra"`
}

// ReplicaSummary is one replica's share of a load-generator run, from its
// metrics scrapes.
type ReplicaSummary struct {
	Node string `json:"node"`
	// AppliedPerS is the replica's applied mutations per second between the
	// first scrape at or after the window start and the last at or before
	// its end; nil without two such scrapes.
	AppliedPerS *float64 `json:"applied_per_s"`
	// Largest resident set and Go heap in use seen in any scrape, and the
	// entries and keys held at the last scrape.
	MaxRSSBytes  *float64 `json:"max_rss_bytes"`
	MaxHeapInUse *float64 `json:"max_heap_inuse_bytes"`
	EntriesEnd   *float64 `json:"entries_end"`
	KeysEnd      *float64 `json:"keys_end"`
	Scrapes      int      `json:"scrapes"`
}

// Scrape is one metrics scrape of one component.
type Scrape struct {
	Node  string
	AtNs  int64              // Unix nanoseconds
	Value map[string]float64 // by metric name; labels are dropped (one component per file)
}

var scrapeFile = regexp.MustCompile(`^(.+)\.(\d{4,})\.prom$`)

// ReadScrapes reads every scrape under dir/metrics, ordered by node and time.
func ReadScrapes(dir string) ([]Scrape, error) {
	entries, err := os.ReadDir(filepath.Join(dir, "metrics"))
	if err != nil {
		return nil, err
	}
	var out []Scrape
	for _, e := range entries {
		m := scrapeFile.FindStringSubmatch(e.Name())
		if m == nil {
			return nil, fmt.Errorf("metrics/%s: not <node>.<seq>.prom", e.Name())
		}
		data, err := os.ReadFile(filepath.Join(dir, "metrics", e.Name()))
		if err != nil {
			return nil, err
		}
		s, err := ParseScrape(m[1], data)
		if err != nil {
			return nil, fmt.Errorf("metrics/%s: %w", e.Name(), err)
		}
		out = append(out, s)
	}
	slices.SortFunc(out, func(a, b Scrape) int {
		if c := strings.Compare(a.Node, b.Node); c != 0 {
			return c
		}
		return int(a.AtNs - b.AtNs)
	})
	return out, nil
}

// ParseScrape reads a scrape file: a "# scraped_at <time> unix_ns <n>"
// line, then Prometheus text exposition. Each metric name keeps the value
// of its last sample, which is exact for the single-series counters and
// gauges summaries read (a metric with several series, such as a
// histogram, is not meaningful here).
func ParseScrape(node string, data []byte) (Scrape, error) {
	s := Scrape{Node: node, Value: map[string]float64{}}
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	first := true
	for sc.Scan() {
		line := sc.Text()
		if first {
			first = false
			f := strings.Fields(line)
			if len(f) != 5 || f[1] != "scraped_at" || f[3] != "unix_ns" {
				return s, errors.New(`first line is not "# scraped_at <time> unix_ns <n>"`)
			}
			ns, err := strconv.ParseInt(f[4], 10, 64)
			if err != nil {
				return s, fmt.Errorf("scrape time: %w", err)
			}
			s.AtNs = ns
			continue
		}
		if line == "" || line[0] == '#' {
			continue
		}
		name := line
		if i := strings.IndexAny(line, "{ "); i >= 0 {
			name = line[:i]
		}
		rest := line[len(name):]
		if strings.HasPrefix(rest, "{") {
			j := strings.LastIndex(rest, "}")
			if j < 0 {
				return s, fmt.Errorf("unterminated labels: %q", line)
			}
			rest = rest[j+1:]
		}
		f := strings.Fields(rest)
		if len(f) < 1 {
			return s, fmt.Errorf("no value: %q", line)
		}
		v, err := strconv.ParseFloat(f[0], 64)
		if err != nil {
			return s, fmt.Errorf("value of %s: %w", name, err)
		}
		s.Value[name] = v
	}
	return s, sc.Err()
}

// ComputeLoadSummary summarizes a load-generator run from its time series
// and scrapes. startUnixNs is when the run's clock read zero, to place the
// scrapes in the run's time; offerEndNs is when offering stopped.
func ComputeLoadSummary(series []LoadBucket, scrapes []Scrape, cfg *config.Config, startUnixNs, offerEndNs int64) LoadSummary {
	ws, we := int64(cfg.Warmup()), int64(cfg.Duration())
	sum := LoadSummary{SchemaVersion: SchemaVersion, WindowStartNs: ws, WindowEndNs: we, TimeUnit: "wall",
		StartUnixNs: startUnixNs, OfferEndNs: offerEndNs, Extra: map[string]any{}}
	var first, last *LoadBucket
	var backlogMax uint64
	for i := range series {
		b := &series[i]
		if b.TNs < ws || b.TNs > we {
			continue
		}
		if first == nil {
			first = b
		}
		last = b
		backlogMax = max(backlogMax, b.Pending+b.Unacked)
	}
	if last != nil {
		end := last.Pending + last.Unacked
		sum.BacklogEnd, sum.BacklogMax = &end, &backlogMax
	}
	if first != nil && last != first {
		secs := float64(last.TNs-first.TNs) / 1e9
		offered, acked := float64(last.Offered-first.Offered)/secs, float64(last.Acked-first.Acked)/secs
		sum.OfferedPerS, sum.AckedPerS = &offered, &acked
	}
	for _, b := range series {
		if b.TNs >= offerEndNs && b.Pending+b.Unacked == 0 && b.Acked == b.Offered {
			t := b.TNs
			sum.DrainedAtNs = &t
			break
		}
	}
	byNode := map[string][]Scrape{}
	for _, s := range scrapes {
		if _, ok := s.Value["cairn_replica_mutations_applied_total"]; ok {
			byNode[s.Node] = append(byNode[s.Node], s)
		}
	}
	total, measured := 0.0, len(byNode) > 0
	for _, node := range slices.Sorted(maps.Keys(byNode)) {
		ss := byNode[node]
		r := ReplicaSummary{Node: node, Scrapes: len(ss)}
		var a, b *Scrape
		var inWindow []*Scrape
		for i := range ss {
			t := ss[i].AtNs - startUnixNs
			if t >= ws && t <= we {
				if a == nil {
					a = &ss[i]
				}
				b = &ss[i]
				inWindow = append(inWindow, &ss[i])
			}
			r.MaxRSSBytes = maxPtr(r.MaxRSSBytes, ss[i].Value, "process_resident_memory_bytes")
			r.MaxHeapInUse = maxPtr(r.MaxHeapInUse, ss[i].Value, "go_memstats_heap_inuse_bytes")
		}
		if a != nil && b != a {
			v := counterBetween(inWindow, "cairn_replica_mutations_applied_total") / (float64(b.AtNs-a.AtNs) / 1e9)
			r.AppliedPerS = &v
			total += v
		} else {
			measured = false
		}
		end := ss[len(ss)-1].Value
		if v, ok := end["cairn_replica_entries"]; ok {
			r.EntriesEnd = &v
		}
		if v, ok := end["cairn_replica_keys"]; ok {
			r.KeysEnd = &v
		}
		sum.Replicas = append(sum.Replicas, r)
	}
	if measured {
		sum.AppliedPerS = &total
	}
	return sum
}

func maxPtr(cur *float64, vals map[string]float64, name string) *float64 {
	v, ok := vals[name]
	if !ok {
		return cur
	}
	if cur == nil || v > *cur {
		return &v
	}
	return cur
}

// ReadLoadSeries reads a load-generator time series (timeseries.jsonl.gz).
func ReadLoadSeries(path string) ([]LoadBucket, error) {
	var series []LoadBucket
	err := eachLine(path, func(line []byte, n int) error {
		var b LoadBucket
		if err := unmarshalStrict(line, &b); err != nil {
			return fmt.Errorf("%s line %d: %w", filepath.Base(path), n, err)
		}
		series = append(series, b)
		return nil
	})
	return series, err
}

// validateLoadGen checks the load-generator variant of a run directory and
// recomputes its summary.
func validateLoadGen(dir string, m Manifest, cfg *config.Config) error {
	var errs []error
	fail := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	if m.Mode != "live" {
		fail("manifest: a load-generator run is live, not %q", m.Mode)
	}
	var series []LoadBucket
	if err := eachLine(filepath.Join(dir, "timeseries.jsonl.gz"), func(line []byte, n int) error {
		var b LoadBucket
		if err := unmarshalStrict(line, &b); err != nil {
			return fmt.Errorf("timeseries.jsonl.gz line %d: %w", n, err)
		}
		if len(series) > 0 {
			p := series[len(series)-1]
			if b.TNs <= p.TNs || b.Offered < p.Offered || b.Acked < p.Acked {
				return fmt.Errorf("timeseries.jsonl.gz line %d: time or cumulative counters went backwards", n)
			}
		}
		if b.Acked > b.Offered {
			return fmt.Errorf("timeseries.jsonl.gz line %d: more acknowledged than offered", n)
		}
		series = append(series, b)
		return nil
	}); err != nil {
		fail("%v", err)
	}
	scrapes, err := ReadScrapes(dir)
	if err != nil {
		fail("metrics: %v", err)
	}
	var invariants []Invariant
	if err := decodeStrict(filepath.Join(dir, "invariants.json"), &invariants); err != nil {
		fail("%v", err)
	}
	var stored LoadSummary
	if err := decodeStrict(filepath.Join(dir, "summary.json"), &stored); err != nil {
		return errors.Join(append(errs, err)...)
	}
	want := ComputeLoadSummary(series, scrapes, cfg, stored.StartUnixNs, stored.OfferEndNs)
	want.Extra, stored.Extra = nil, nil
	a, _ := marshal(stored)
	b, _ := marshal(want)
	if !bytes.Equal(a, b) {
		fail("summary.json does not match the summary recomputed from timeseries.jsonl.gz and metrics/")
	}
	if want.OfferedPerS == nil {
		fail("timeseries.jsonl.gz: fewer than two load samples in the measurement window, so the run measured no rate")
	}
	if want.AppliedPerS == nil {
		fail("metrics/: some replica has fewer than two scrapes in the measurement window, so no total applied rate")
	}
	return errors.Join(errs...)
}

// counterBetween is how much counter name rose between the first and last
// of a component's scrapes ss. A counter that went down means the
// component restarted and counted again from zero, so its count after the
// restart is all new.
func counterBetween(ss []*Scrape, name string) float64 {
	restarted := false
	for i := 1; i < len(ss); i++ {
		restarted = restarted || ss[i].Value[name] < ss[i-1].Value[name]
	}
	if !restarted {
		return ss[len(ss)-1].Value[name] - ss[0].Value[name]
	}
	var n float64
	for i := 1; i < len(ss); i++ {
		if d := ss[i].Value[name] - ss[i-1].Value[name]; d >= 0 {
			n += d
		} else {
			n += ss[i].Value[name]
		}
	}
	return n
}
