package results

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/config"
)

// lookupScrapes are a component's scrapes of one counter.
func lookupScrapes(node, counter string, at []int64, v []float64) []Scrape {
	var ss []Scrape
	for i := range at {
		ss = append(ss, Scrape{Node: node, AtNs: at[i], Value: map[string]float64{counter: v[i]}})
	}
	return ss
}

func replicaLookups(node string, at []int64, v []float64) []Scrape {
	return lookupScrapes(node, "cairn_replica_lookups_total", at, v)
}

func TestLookupLoadComparesReplicasAndShards(t *testing.T) {
	at := []int64{1 * sec, 2 * sec, 10 * sec} // the first is before the window
	var scrapes []Scrape
	scrapes = append(scrapes, replicaLookups("replica-0-0", at, []float64{0, 100, 900})...) // 100/s
	scrapes = append(scrapes, replicaLookups("replica-0-1", at, []float64{0, 100, 900})...) // 100/s
	scrapes = append(scrapes, replicaLookups("replica-1-0", at, []float64{0, 0, 3200})...)  // 400/s
	scrapes = append(scrapes, replicaLookups("replica-1-1", at, []float64{50, 50, 50})...)  // 0/s
	ll := ComputeLookupLoad(scrapes, loadConfig(t), 0)
	if len(ll.Replicas) != 4 || *ll.Replicas[2].LookupsPerS != 400 || *ll.Replicas[2].Shard != 1 {
		t.Fatalf("replicas %+v", ll.Replicas)
	}
	// Replicas: max 400 over mean 150; shards: 400 over mean 300.
	if ll.Imbalance == nil || *ll.Imbalance != 400.0/150 {
		t.Errorf("imbalance %v, want %v", ll.Imbalance, 400.0/150)
	}
	if ll.ShardImbalance == nil || *ll.ShardImbalance != 400.0/300 {
		t.Errorf("shard imbalance %v, want %v", ll.ShardImbalance, 400.0/300)
	}
}

// One replica's rate unknown makes the busiest and the mean unknown.
func TestLookupLoadHasNoImbalanceWhenAReplicaWasNotMeasured(t *testing.T) {
	scrapes := append(replicaLookups("replica-0-0", []int64{2 * sec, 10 * sec}, []float64{0, 800}),
		replicaLookups("replica-1-0", []int64{3 * sec}, []float64{10})...)
	ll := ComputeLookupLoad(scrapes, loadConfig(t), 0)
	if ll.Imbalance != nil || ll.ShardImbalance != nil {
		t.Fatalf("replica-1-0 has one scrape in the window, yet imbalance %v, shard imbalance %v", ll.Imbalance, ll.ShardImbalance)
	}
	if ll.Replicas[1].LookupsPerS != nil {
		t.Fatalf("replica-1-0 rate %v from one scrape", *ll.Replicas[1].LookupsPerS)
	}
}

// Replicas that are not named by shard still give the replica imbalance.
func TestLookupLoadNeedsShardNamesOnlyForShardImbalance(t *testing.T) {
	scrapes := append(replicaLookups("replica-0-0", []int64{2 * sec, 10 * sec}, []float64{0, 800}),
		replicaLookups("store", []int64{2 * sec, 10 * sec}, []float64{0, 2400})...)
	ll := ComputeLookupLoad(scrapes, loadConfig(t), 0)
	if ll.Imbalance == nil || *ll.Imbalance != 1.5 || ll.ShardImbalance != nil {
		t.Fatalf("imbalance %v (want 1.5), shard imbalance %v (want none)", ll.Imbalance, ll.ShardImbalance)
	}
}

func TestLookupLoadCountsWhatRoutersSaw(t *testing.T) {
	at := []int64{2 * sec, 6 * sec, 12 * sec} // the last is after the window
	var scrapes []Scrape
	for _, s := range lookupScrapes("router-0", "cairn_router_decisions_total", at, []float64{10, 30, 90}) {
		s.Value["cairn_router_lookup_timeouts_total"] = map[int64]float64{2 * sec: 1, 6 * sec: 4, 12 * sec: 9}[s.AtNs]
		scrapes = append(scrapes, s)
	}
	scrapes = append(scrapes, lookupScrapes("router-1", "cairn_router_decisions_total", []int64{3 * sec}, []float64{5})...)
	ll := ComputeLookupLoad(scrapes, loadConfig(t), 0)
	if len(ll.Routers) != 2 {
		t.Fatalf("routers %+v", ll.Routers)
	}
	r := ll.Routers[0]
	if r.Decisions == nil || *r.Decisions != 20 || *r.Timeouts != 3 || *r.Hedges != 0 {
		t.Errorf("router-0 counted %v decisions, %v timeouts, %v hedges; want 20, 3, 0", r.Decisions, r.Timeouts, r.Hedges)
	}
	if ll.Routers[1].Decisions != nil {
		t.Errorf("router-1 has one scrape in the window, yet counted %v decisions", *ll.Routers[1].Decisions)
	}
}

// writeLiveRun is a live run directory with replica scrapes and its
// lookups.json, as the simulator writes them.
func writeLiveRun(t *testing.T) string {
	t.Helper()
	return writeRunIn(t, "live", func(run *Run, cfg *config.Config) {
		start := time.Date(2026, 10, 20, 1, 2, 3, 0, time.UTC).UnixNano()
		for i, at := range []int64{0, 2 * sec, 9 * sec} {
			for _, node := range []string{"replica-0-0", "replica-1-0"} {
				body := fmt.Sprintf("# scraped_at x unix_ns %d\ncairn_replica_lookups_total{shard=\"0\"} %d\n", start+at, (i+1)*100*len(node))
				if err := run.WriteFile(fmt.Sprintf("metrics/%s.%04d.prom", node, i+1), []byte(body)); err != nil {
					t.Fatal(err)
				}
			}
		}
		scrapes, err := ReadScrapes(run.Dir())
		if err != nil {
			t.Fatal(err)
		}
		if err := run.WriteJSON("lookups.json", ComputeLookupLoad(scrapes, cfg, start)); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLiveRunWithLookupsPasses(t *testing.T) {
	if err := ValidateDir(writeLiveRun(t)); err != nil {
		t.Fatal(err)
	}
}

func TestEditedLookupsFail(t *testing.T) {
	for name, tamper := range map[string]func(dir string){
		"edited imbalance": func(dir string) {
			path := filepath.Join(dir, "lookups.json")
			data, _ := os.ReadFile(path)
			_ = os.WriteFile(path, []byte(strings.Replace(string(data), `"imbalance": 1`, `"imbalance": 2`, 1)), 0o644)
		},
		"scrape removed": func(dir string) { _ = os.Remove(filepath.Join(dir, "metrics", "replica-1-0.0003.prom")) },
	} {
		dir := writeLiveRun(t)
		tamper(dir)
		if err := ValidateDir(dir); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// The validator recomputes lookups.json and compares it byte for byte, so
// the computation must not depend on map iteration order, even in the last
// bit of a float sum.
func TestLookupLoadIsTheSameEveryTime(t *testing.T) {
	var scrapes []Scrape
	for s := range 8 {
		for r := range 2 {
			// Rates whose sum depends on the order it is taken in.
			v := 0.1*float64(s+1) + 1e-9*float64(r) + 1e7*float64(s%3)
			scrapes = append(scrapes, replicaLookups(fmt.Sprintf("replica-%d-%d", s, r), []int64{2 * sec, 10 * sec}, []float64{0, v * 8})...)
		}
	}
	first, _ := marshal(ComputeLookupLoad(scrapes, loadConfig(t), 0))
	for range 200 {
		if again, _ := marshal(ComputeLookupLoad(scrapes, loadConfig(t), 0)); !bytes.Equal(first, again) {
			t.Fatalf("two computations of the same scrapes differ:\n%s\n%s", first, again)
		}
	}
}

// A replica that counts segments gets a segment rate beside its call rate;
// one that does not (a run recorded before the counter) gets none, and its
// entry in lookups.json stays as it was.
func TestLookupLoadReportsSegmentsOnlyWhenCounted(t *testing.T) {
	at := []int64{2 * sec, 10 * sec}
	batched := replicaLookups("replica-0-0", at, []float64{0, 800}) // 100 calls/s
	for i, v := range []float64{0, 3200} {                          // 400 segments/s
		batched[i].Value["cairn_replica_lookup_segments_total"] = v
	}
	old := replicaLookups("replica-1-0", at, []float64{0, 800})
	ll := ComputeLookupLoad(append(batched, old...), loadConfig(t), 0)
	if s := ll.Replicas[0].SegmentsPerS; s == nil || *s != 400 || *ll.Replicas[0].LookupsPerS != 100 {
		t.Fatalf("replica-0-0 %+v, want 100 calls/s and 400 segments/s", ll.Replicas[0])
	}
	if ll.Replicas[1].SegmentsPerS != nil {
		t.Fatalf("replica-1-0 has no segment counter, yet a rate of %v", *ll.Replicas[1].SegmentsPerS)
	}
	data, err := marshal(ll)
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(string(data), "segments_per_s"); n != 1 {
		t.Fatalf("segments_per_s appears %d times, want once:\n%s", n, data)
	}
}
