package des

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/detrand"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/results"
	"github.com/ritikmahy5/cairn/internal/sim"
	"github.com/ritikmahy5/cairn/internal/sm"
)

var policies = []string{"random", "least_loaded", "approximate", "full_replica", "cells", "cairn", "oracle"}

// smallConfig is a quick configuration: 8 workers, a short synthetic
// workload with plenty of sharing.
func smallConfig(t *testing.T, policy string) *config.Config {
	t.Helper()
	doc := fmt.Sprintf(`experiment: des-test
mode: des
seed: 7
duration_s: 30
warmup_s: 0
fleet: {workers: 8, capacity_blocks: 4000, max_concurrency: 8}
namespace: {block_size: 16}
workload:
  kind: synthetic
  synthetic:
    arrival: {rate_per_s: 4}
    system_prompts: {count: 4, tokens: 256}
    documents: {count: 10, tokens: 128, probability: 0.5}
    conversations: {mean_turns: 3, user_tokens_min: 16, user_tokens_max: 64, output_tokens_min: 8, output_tokens_max: 32, think_time_s: 2}
index: {shards: 2, replicas: 2, segment_len: 4}
router: {replicas: 2, policy: %s}
network: {latency: {median_us: 200, p99_us: 2000}}
`, policy)
	cfg, err := config.Parse([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

type collect struct{ recs []results.RequestRecord }

func (c *collect) Write(r results.RequestRecord) error { c.recs = append(c.recs, r); return nil }

func runCollect(t *testing.T, cfg *config.Config, src sim.Source) (*RunOutput, []results.RequestRecord) {
	t.Helper()
	c := &collect{}
	out, err := runWith(cfg, nil, src, c)
	if err != nil {
		t.Fatalf("policy %s: %v", cfg.Router.Policy, err)
	}
	for _, inv := range out.Invariants {
		if !inv.Passed {
			t.Fatalf("policy %s: invariant %s failed: %s", cfg.Router.Policy, inv.Name, inv.Detail)
		}
	}
	return out, c.recs
}

func TestEveryPolicyRunsAndKeepsInvariants(t *testing.T) {
	for _, p := range policies {
		out, recs := runCollect(t, smallConfig(t, p), nil)
		if out.Requests == 0 || len(recs) != out.Requests {
			t.Fatalf("%s: %d requests, %d records", p, out.Requests, len(recs))
		}
		sum := summarize(smallConfig(t, p), recs)
		t.Logf("%-12s requests %d events %d reuse %.3f oracle gap %v fp %v fn %v index-fn %v net %+v",
			p, out.Requests, out.Events, deref(sum.ReuseRatio), deref(sum.OracleGap), deref(sum.FalsePositive),
			deref(sum.FalseNegative), deref(sum.IndexFalseNeg), out.Network)
		for _, r := range recs {
			if r.DecideNs < r.ArriveNs || r.StartNs < r.DecideNs || r.FirstTokenNs <= r.StartNs || r.DoneNs < r.FirstTokenNs {
				t.Fatalf("%s: request %d times out of order: %+v", p, r.Req, r)
			}
			if r.TrueBlocks > r.OracleBlocks+0 && p == "oracle" {
				t.Fatalf("oracle: true %d above oracle %d", r.TrueBlocks, r.OracleBlocks)
			}
		}
	}
}

func TestRunsAreReproducibleFromTheSeed(t *testing.T) {
	a, _ := runCollect(t, smallConfig(t, "cairn"), nil)
	b, _ := runCollect(t, smallConfig(t, "cairn"), nil)
	cfg := smallConfig(t, "cairn")
	cfg.Seed++
	c, _ := runCollect(t, cfg, nil)
	if a.EventLogSHA256 != b.EventLogSHA256 || a.Events != b.Events {
		t.Fatalf("same seed, different runs: %s vs %s", a.EventLogSHA256, b.EventLogSHA256)
	}
	if a.EventLogSHA256 == c.EventLogSHA256 {
		t.Fatal("different seeds gave the same run")
	}
}

// listSource replays a fixed list of requests.
type listSource struct{ reqs []*sim.Request }

func (l *listSource) Next() (*sim.Request, bool) {
	if len(l.reqs) == 0 {
		return nil, false
	}
	r := l.reqs[0]
	l.reqs = l.reqs[1:]
	return r, true
}
func (l *listSource) Err() error { return nil }

func tokens(seed uint64, n int) []uint32 {
	r := tokenStream(seed)
	t := make([]uint32, n)
	for i := range t {
		t[i] = r.Uint32()
	}
	return t
}

func tokenStream(seed uint64) interface{ Uint32() uint32 } {
	return detrand.NewStreams(seed).Stream("tokens")
}

func requestOf(id uint64, at time.Duration, prompt []uint32, ns keys.NamespaceID, bs int) *sim.Request {
	return &sim.Request{ID: id, Arrival: sm.Time(at), Prompt: prompt, Output: tokens(1000+id, 8),
		Keys: keys.DeriveChain(ns, uint32(bs), prompt)}
}

func summarize(cfg *config.Config, recs []results.RequestRecord) results.Summary {
	s := results.NewSummarizer(int(cfg.Namespace.BlockSize), cfg.Warmup(), cfg.Duration())
	for _, r := range recs {
		_ = s.Write(r)
	}
	return s.Summary("virtual")
}

func nsOf(cfg *config.Config) keys.NamespaceID {
	return keys.Namespace{ModelID: cfg.Namespace.ModelID, ModelRevision: cfg.Namespace.ModelRevision,
		KVLayout: cfg.Namespace.KVLayout, BlockSize: cfg.Namespace.BlockSize, LoRAID: cfg.Namespace.LoRAID,
		TenantSalt: []byte(cfg.Namespace.TenantSalt)}.ID()
}

// With no shared tokens there is nothing to reuse, whatever the policy.
func TestNoSharedTokensMeansNoReuse(t *testing.T) {
	for _, p := range policies {
		cfg := smallConfig(t, p)
		var reqs []*sim.Request
		for i := range uint64(40) {
			reqs = append(reqs, requestOf(i+1, time.Duration(i)*500*time.Millisecond, tokens(i+1, 300), nsOf(cfg), 16))
		}
		_, recs := runCollect(t, cfg, &listSource{reqs: reqs})
		sum := summarize(cfg, recs)
		if sum.Requests != 40 || sum.ReuseRatio == nil || *sum.ReuseRatio != 0 {
			t.Fatalf("%s: %d requests, reuse ratio %v; want exactly 0", p, sum.Requests, deref(sum.ReuseRatio))
		}
	}
}

// One prompt of P full blocks (plus a partial block), sent k times to a
// single worker that can hold it, reuses all P blocks on every repeat:
// reuse ratio (k−1)·P·block_size / (k·input_tokens), exactly.
func TestRepeatedPromptOnOneWorkerHasTheAnalyticReuseRatio(t *testing.T) {
	const k, P, bs, extra = 10, 20, 16, 5
	for _, p := range policies {
		cfg := smallConfig(t, p)
		cfg.Fleet.Workers, cfg.Router.Cells = 1, 1
		prompt := tokens(99, P*bs+extra)
		var reqs []*sim.Request
		for i := range uint64(k) {
			// 2 s apart: each request finishes before the next arrives.
			reqs = append(reqs, requestOf(i+1, time.Duration(i)*2*time.Second, prompt, nsOf(cfg), bs))
		}
		_, recs := runCollect(t, cfg, &listSource{reqs: reqs})
		sum := summarize(cfg, recs)
		want := float64((k-1)*P*bs) / float64(k*(P*bs+extra))
		if sum.Requests != k || sum.ReuseRatio == nil || *sum.ReuseRatio != want {
			t.Fatalf("%s: reuse ratio %v over %d requests, want exactly %v", p, deref(sum.ReuseRatio), sum.Requests, want)
		}
	}
}

func deref(f *float64) any {
	if f == nil {
		return nil
	}
	return *f
}

// With an instant, lossless network, every mutation flushed at once, no
// eviction and a policy that always takes the best match, the index is never
// behind the workers: what the router claims is exactly what the worker
// reuses, and nothing anywhere was missed.
func TestIndexFidelityWithAPerfectNetwork(t *testing.T) {
	for _, p := range []string{"cairn", "full_replica"} {
		cfg := smallConfig(t, p)
		cfg.Network.Latency.Dist, cfg.Network.Latency.MedianUs, cfg.Network.Latency.P99Us = "constant", 0, 0
		cfg.Index.Batch.MaxMutations = 1
		cfg.Router.Score.Beta, cfg.Router.Score.Epsilon = 0, 1000
		cfg.Fleet.CapacityBlocks, cfg.Fleet.MaxConcurrency = 1_000_000, 1000
		if err := cfg.Validate(); err != nil {
			t.Fatal(err)
		}
		_, recs := runCollect(t, cfg, nil)
		mismatched := 0
		for _, r := range recs {
			if r.ClaimedBlocks != r.TrueBlocks {
				mismatched++
			}
		}
		sum := summarize(cfg, recs)
		if mismatched != 0 || *sum.FalsePositive != 0 || *sum.FalseNegative != 0 || *sum.IndexFalseNeg != 0 {
			t.Fatalf("%s: %d of %d requests claimed differently from what was reused; fp %v fn %v index fn %v",
				p, mismatched, len(recs), *sum.FalsePositive, *sum.FalseNegative, *sum.IndexFalseNeg)
		}
		t.Logf("%s: %d requests, every claim exact, reuse %.3f", p, len(recs), *sum.ReuseRatio)

		// Control: with network latency and batching the index lags the
		// workers, and the same comparison must notice.
		lagCfg := smallConfig(t, p)
		lagCfg.Network.Latency.MedianUs, lagCfg.Network.Latency.P99Us = 50_000, 500_000
		lagCfg.Index.Batch.MaxDelayMs = 200
		_, lagging := runCollect(t, lagCfg, nil)
		lag := 0
		for _, r := range lagging {
			if r.ClaimedBlocks != r.TrueBlocks {
				lag++
			}
		}
		if lag == 0 {
			t.Fatalf("%s: control run with a real network shows no lag, so the check above proves nothing", p)
		}
	}
}

func TestRequestTooLargeForAnyCacheFailsTheRunAndNamesIt(t *testing.T) {
	cfg := smallConfig(t, "cairn")
	cfg.Fleet.CapacityBlocks = 20 // 320 tokens: smaller than most prompts and their output
	_, err := runWith(cfg, nil, nil, &collect{})
	if err == nil || !strings.Contains(err.Error(), "more than a worker's cache") || !strings.Contains(err.Error(), "request ") {
		t.Fatalf("err = %v", err)
	}
}

func TestImbalanceIsMaxOverMeanOfFirstReplicas(t *testing.T) {
	got := Imbalance([]ShardStats{
		{Shard: 0, Replica: 0, Applied: 10, Entries: 4, Lookups: 0},
		{Shard: 0, Replica: 1, Applied: 99, Entries: 99, Lookups: 99}, // second replicas are ignored
		{Shard: 1, Replica: 0, Applied: 30, Entries: 4, Lookups: 0},
	})
	if got["applied"] != 1.5 || got["entries"] != 1 || got["lookups"] != 1 {
		t.Fatalf("imbalance %v, want applied 1.5 (30 over a mean of 20), entries 1, lookups 1", got)
	}
	if Imbalance(nil) != nil {
		t.Fatal("imbalance without an index")
	}
}

func TestRecordsCountTheHedgesRoutersSent(t *testing.T) {
	cfg := smallConfig(t, "cairn")
	// Hedge after the median, with a long-tailed network: hedges happen.
	cfg.Router.Lookup.HedgeAfterQuantile = 0.5
	out, recs := runCollect(t, cfg, nil)
	sum := 0
	for _, r := range recs {
		sum += r.Hedged
	}
	if out.Hedges == 0 || uint64(sum) != out.Hedges {
		t.Fatalf("records count %d hedges, routers sent %d", sum, out.Hedges)
	}
}

// Unbatched, every lookup call carries one segment; batched by shard, calls
// carry several segments each, and the system invariants still hold.
func TestBatchedLookupsCarrySeveralSegmentsPerCall(t *testing.T) {
	for _, batch := range []bool{false, true} {
		cfg := smallConfig(t, "cairn")
		cfg.Router.Lookup.BatchByShard = batch
		out, _ := runCollect(t, cfg, nil)
		for _, inv := range out.Invariants {
			if !inv.Passed {
				t.Fatalf("batch=%v: invariant %s failed", batch, inv.Name)
			}
		}
		switch {
		case out.LookupsSent == 0:
			t.Fatalf("batch=%v: no lookups sent", batch)
		case !batch && out.SegmentsSent != out.LookupsSent:
			t.Fatalf("unbatched: %d calls carried %d segments", out.LookupsSent, out.SegmentsSent)
		case batch && out.SegmentsSent <= out.LookupsSent:
			t.Fatalf("batched: %d calls carried only %d segments", out.LookupsSent, out.SegmentsSent)
		}
	}
}

// conversationConfig is smallConfig with the conversations workload: few
// shared system prompts and long private contexts.
func conversationConfig(t *testing.T, policy string) *config.Config {
	t.Helper()
	doc := fmt.Sprintf(`experiment: des-test
mode: des
seed: 7
duration_s: 30
warmup_s: 0
fleet: {workers: 8, capacity_blocks: 4000, max_concurrency: 8}
namespace: {block_size: 16}
workload:
  kind: conversations
  conversations:
    rate_per_s: 1
    system_prompts: {count: 4, tokens: 128}
    context_tokens_min: 512
    context_tokens_max: 2048
    mean_turns: 4
    user_tokens_min: 16
    user_tokens_max: 64
    output_tokens_min: 8
    output_tokens_max: 32
    think_time_s: 1
    max_context_tokens: 4096
index: {shards: 2, replicas: 2, segment_len: 4}
router: {replicas: 2, policy: %s}
network: {latency: {median_us: 200, p99_us: 2000}}
`, policy)
	cfg, err := config.Parse([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestConversationsRunUnderEveryPolicy(t *testing.T) {
	for _, p := range policies {
		out, recs := runCollect(t, conversationConfig(t, p), nil)
		if out.Requests == 0 || len(recs) != out.Requests || out.Rejected != 0 {
			t.Fatalf("%s: %d requests, %d records, %d rejected", p, out.Requests, len(recs), out.Rejected)
		}
		// A later turn can reuse its whole history, far more than the
		// 128-token (8-block) system prompt.
		beyond := 0
		for _, r := range recs {
			if r.OracleBlocks > 8 {
				beyond++
			}
		}
		if beyond == 0 {
			t.Fatalf("%s: no request could reuse more than a system prompt", p)
		}
	}
}

// Under the cells baseline a request is routed only within its cell, and
// each cell's routers know only that cell's workers.
func TestCellsRouteWithinTheCellOfTheFirstBlock(t *testing.T) {
	cfg := smallConfig(t, "cells")
	cfg.Router.Cells = 4 // 8 workers: cells {1,2} {3,4} {5,6} {7,8}
	out, recs := runCollect(t, cfg, nil)
	if out.Requests == 0 {
		t.Fatal("no requests")
	}
	used := map[int]bool{}
	for _, rec := range recs {
		var router int
		if _, err := fmt.Sscanf(rec.Router, "router-%d", &router); err != nil {
			t.Fatal(err)
		}
		cell := (router - 1) / cfg.Router.Replicas
		used[cell] = true
		if lo, hi := uint32(2*cell+1), uint32(2*cell+2); rec.Worker < lo || rec.Worker > hi {
			t.Fatalf("request %d decided by %s (cell %d) went to worker %d", rec.Req, rec.Router, cell, rec.Worker)
		}
	}
	if len(used) < 2 {
		t.Fatalf("requests reached only cells %v", used)
	}
}

// A hot shard's extra replicas are full copies: agents send them every
// mutation of the shard, so they hold what its other replicas hold, and
// routers can ask any of them.
func TestHotShardReplicasHoldTheWholeShard(t *testing.T) {
	cfg := smallConfig(t, "cairn")
	cfg.Index.HotShards, cfg.Index.HotReplicas = []int{1}, 4
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	out, _ := runCollect(t, cfg, nil)
	perShard := map[int][]ShardStats{}
	for _, s := range out.Shards {
		perShard[s.Shard] = append(perShard[s.Shard], s)
	}
	if len(perShard[0]) != 2 || len(perShard[1]) != 4 {
		t.Fatalf("shard 0 has %d replicas, shard 1 %d; want 2 and 4", len(perShard[0]), len(perShard[1]))
	}
	for s, reps := range perShard {
		for _, r := range reps {
			if r.Applied == 0 || r.Applied != reps[0].Applied || r.Entries != reps[0].Entries || r.Keys != reps[0].Keys {
				t.Errorf("shard %d replica %d applied %d, holds %d entries of %d keys; replica 0 applied %d, holds %d of %d",
					s, r.Replica, r.Applied, r.Entries, r.Keys, reps[0].Applied, reps[0].Entries, reps[0].Keys)
			}
		}
	}
}

// A segment cache whose answers expire at once is consulted on every
// lookup but never answers one, and must leave the run exactly as it is
// without a cache: same events, same records.
func TestSegmentCacheThatNeverHitsChangesNothing(t *testing.T) {
	plain := smallConfig(t, "cairn")
	cached := smallConfig(t, "cairn")
	cached.Router.Lookup.CacheTTLMs, cached.Router.Lookup.CacheEntries = 1e-6, 1024 // 1 ns
	if err := cached.Validate(); err != nil {
		t.Fatal(err)
	}
	a, recsA := runCollect(t, plain, nil)
	b, recsB := runCollect(t, cached, nil)
	if b.CacheHits != 0 || b.CacheMisses == 0 {
		t.Fatalf("cache hits %d, misses %d; want none and some", b.CacheHits, b.CacheMisses)
	}
	if a.EventLogSHA256 != b.EventLogSHA256 || a.Events != b.Events || fmt.Sprint(recsA) != fmt.Sprint(recsB) {
		t.Fatalf("seed %d: a cache that never answers changed the run (events %d vs %d)", plain.Seed, a.Events, b.Events)
	}
}

func TestSegmentCacheAnswersRepeatedPrefixes(t *testing.T) {
	cfg := smallConfig(t, "cairn")
	cfg.Router.Lookup.CacheTTLMs, cfg.Router.Lookup.CacheEntries = 1000, 1024
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	out, recs := runCollect(t, cfg, nil)
	queried := 0
	for _, r := range recs {
		queried += r.SegmentsQueried
	}
	// Shared system prompts repeat their first segments across requests.
	if out.CacheHits == 0 || queried == 0 {
		t.Fatalf("seed %d: %d cache hits, %d segments looked up", cfg.Seed, out.CacheHits, queried)
	}
	t.Logf("%d requests, %d segments looked up, %d answered from the cache", len(recs), queried, out.CacheHits)
}
