package route

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// replicaWith returns a replica in which worker w holds the blocks of chain
// at the depths in held[w], which need not be a prefix.
func replicaWith(chain []keys.BlockKey, held map[sm.WorkerID][]int) *index.Replica {
	r := index.NewReplica(index.Config{ReorderWindow: 4, ReplayRetry: time.Millisecond, TombstoneGrace: time.Second, MapEpoch: 1})
	for w, depths := range held {
		var ms []sm.Mutation
		for i, d := range depths {
			ms = append(ms, sm.Mutation{Key: chain[d], OpVersion: uint64(i + 1), Op: sm.OpPut})
		}
		r.Handle(0, "agent", &sm.MutationBatch{Stream: sm.StreamID{Worker: w, WorkerEpoch: 1, MapEpoch: 1}, FirstSeq: 1, Mutations: ms})
	}
	return r
}

// recorder passes decisions to a scoring policy and keeps the candidates
// of each, with the match the router found for every worker.
type recorder struct {
	inner Policy
	cands [][]Candidate
}

func (p *recorder) Choose(a Ask, cands []Candidate) Choice {
	p.cands = append(p.cands, slices.Clone(cands))
	return p.inner.Choose(a, cands)
}

func replicaName(shard, replica int) sm.NodeID {
	return sm.NodeID(fmt.Sprintf("replica-%d-%d", shard, replica))
}

// Batching changes how many calls a request takes, not what it learns: with
// every answer delivered, in any order, a batched router finds the same
// match for every worker, and so makes the same decision, as an unbatched
// one.
func TestBatchedLookupsDecideAsUnbatchedOnes(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		blocks := rapid.IntRange(1, 24).Draw(rt, "blocks")
		segLen := rapid.IntRange(1, 5).Draw(rt, "segment_len")
		shards := rapid.IntRange(1, 4).Draw(rt, "shards")
		parallelism := rapid.IntRange(1, 4).Draw(rt, "parallelism")
		prompt := toks(0, blocks*bs+1)
		chain := keys.DeriveChain(ns.ID(), bs, prompt)
		// Each worker holds a prefix of the chain plus some later blocks, so
		// a worker can fully match a later segment after missing an earlier
		// one.
		held := map[sm.WorkerID][]int{}
		for _, w := range workers(3) {
			prefix := rapid.IntRange(0, blocks).Draw(rt, fmt.Sprintf("prefix_%d", w))
			for d := range chain {
				if d < prefix || rapid.Bool().Draw(rt, fmt.Sprintf("held_%d_%d", w, d)) {
					held[w] = append(held[w], d)
				}
			}
		}
		replica := replicaWith(chain, held)
		m, err := shardmap.Uniform(1, shards, 1, 16, replicaName)
		if err != nil {
			rt.Fatal(err)
		}

		run := func(batch bool) (Decision, []Candidate, Stats) {
			rec := &recorder{inner: Score{Alpha: 1, Beta: 0, Epsilon: 100}}
			cfg := Config{Namespace: ns, Workers: workers(3), Policy: rec, Source: SourceIndex, SegmentLen: segLen,
				Parallelism: parallelism, Timeout: time.Second, Map: m, BatchByShard: batch}
			if err := cfg.Validate(); err != nil {
				rt.Fatal(err)
			}
			r := New(cfg)
			ds, out := r.Submit(0, Request{ID: 1, Tokens: prompt})
			for len(ds) == 0 {
				if len(out) == 0 {
					rt.Fatalf("batch=%v: no decision and nothing in flight", batch)
				}
				i := rapid.IntRange(0, len(out)-1).Draw(rt, "deliver")
				e := out[i]
				out = slices.Delete(out, i, i+1)
				if _, single := e.Msg.(*sm.LookupRequest); single == batch {
					rt.Fatalf("batch=%v: router sent %T", batch, e.Msg)
				}
				d, more := r.Handle(0, e.To, replica.Handle(0, "router", e.Msg)[0].Msg)
				ds, out = append(ds, d...), append(out, more...)
			}
			if len(ds) != 1 || len(rec.cands) != 1 {
				rt.Fatalf("batch=%v: %d decisions, %d policy calls", batch, len(ds), len(rec.cands))
			}
			return ds[0], rec.cands[0], r.Stats()
		}
		plain, plainCands, plainStats := run(false)
		batched, batchedCands, batchedStats := run(true)

		if !slices.Equal(plainCands, batchedCands) {
			rt.Fatalf("candidates differ:\nunbatched %+v\nbatched   %+v", plainCands, batchedCands)
		}
		if plain.Worker != batched.Worker || plain.Claimed != batched.Claimed || batched.SegmentsFailed != 0 {
			rt.Fatalf("decisions differ:\nunbatched %+v\nbatched   %+v", plain, batched)
		}
		segs := (len(chain) + segLen - 1) / segLen
		if batched.SegmentsQueried != segs || plain.SegmentsQueried > segs {
			rt.Fatalf("segments queried: batched %d, unbatched %d, of %d", batched.SegmentsQueried, plain.SegmentsQueried, segs)
		}
		if batchedStats.LookupsSent > uint64(min(shards, segs)) || batchedStats.SegmentsSent != uint64(segs) {
			rt.Fatalf("batched router sent %d calls carrying %d segments; %d shards, %d segments",
				batchedStats.LookupsSent, batchedStats.SegmentsSent, shards, segs)
		}
		if plainStats.LookupsSent != plainStats.SegmentsSent {
			rt.Fatalf("unbatched stats %+v: every call should carry one segment", plainStats)
		}
	})
}

func TestBatchedLookupsSendOneCallPerShard(t *testing.T) {
	m, err := shardmap.Uniform(1, 4, 2, 16, replicaName)
	if err != nil {
		t.Fatal(err)
	}
	r := newRouter(t, Config{Source: SourceIndex, SegmentLen: 1, Parallelism: 1, Timeout: time.Second, Map: m, BatchByShard: true})
	prompt := toks(0, 40*bs+1)
	chain := keys.DeriveChain(ns.ID(), bs, prompt)
	_, out := r.Submit(0, Request{ID: 1, Tokens: prompt})
	seen := map[int]bool{}
	shardsAsked := map[uint32]bool{}
	for _, e := range out {
		b, ok := e.Msg.(*sm.LookupBatchRequest)
		if !ok {
			t.Fatalf("sent %T, want a batch", e.Msg)
		}
		owner := m.Owner(b.Segments[0].Keys[0])
		if shardsAsked[owner.ID] {
			t.Fatalf("shard %d asked twice", owner.ID)
		}
		shardsAsked[owner.ID] = true
		if !slices.Contains(owner.Replicas, e.To) {
			t.Fatalf("batch for shard %d sent to %s", owner.ID, e.To)
		}
		for _, s := range b.Segments {
			if o := m.Owner(s.Keys[0]); o.ID != owner.ID {
				t.Fatalf("segment at depth %d (shard %d) in the batch for shard %d", s.FirstDepth, o.ID, owner.ID)
			}
			if d := int(s.FirstDepth); seen[d] || s.Keys[0] != chain[d] {
				t.Fatalf("segment at depth %d sent twice or with the wrong keys", d)
			}
			seen[int(s.FirstDepth)] = true
		}
	}
	// 40 one-block segments over 4 shards: every shard owns some, and
	// parallelism 1 does not hold any of them back.
	if len(out) != 4 || len(seen) != 40 {
		t.Fatalf("%d calls covering %d segments; want 4 covering 40", len(out), len(seen))
	}
}

// batchRig is a batching router whose one shard has the given replicas, and
// a prompt of four segments of two blocks.
func batchRig(t *testing.T, cfg Config, replicas ...sm.NodeID) (*Router, []uint32, []keys.BlockKey) {
	cfg.Source, cfg.SegmentLen, cfg.Parallelism, cfg.Map, cfg.BatchByShard = SourceIndex, 2, 1, shardmap.Single(1, replicas...), true
	if cfg.Timeout == 0 {
		cfg.Timeout = 10 * time.Millisecond
	}
	prompt := toks(0, 8*bs+1)
	return newRouter(t, cfg), prompt, keys.DeriveChain(ns.ID(), bs, prompt)
}

func TestBatchTimeoutFailsEverySegment(t *testing.T) {
	r, prompt, _ := batchRig(t, Config{}, "replica")
	_, out := r.Submit(0, Request{ID: 1, Tokens: prompt})
	if len(out) != 1 || len(out[0].Msg.(*sm.LookupBatchRequest).Segments) != 4 {
		t.Fatalf("sent %+v; want one batch of 4 segments", out)
	}
	// Every segment fails at once; the merge stops at the first, which no
	// worker matches, so the decision counts one failed segment of four
	// queried, and the router counts four timed out.
	d, _ := r.Tick(sm.Time(10 * time.Millisecond))
	if len(d) != 1 || d[0].SegmentsFailed != 1 || d[0].SegmentsQueried != 4 || d[0].Claimed != 0 {
		t.Fatalf("after the timeout %+v", d)
	}
	if s := r.Stats(); s.LookupTimeouts != 4 || s.LookupsSent != 1 || s.SegmentsSent != 4 {
		t.Fatalf("stats %+v", s)
	}
	id := out[0].Msg.(*sm.LookupBatchRequest).ID
	late := &sm.LookupBatchResponse{ID: id, Matches: make([][]sm.WorkerMatch, 4), ServedMapEpoch: 1}
	if ds, _ := r.Handle(sm.Time(20*time.Millisecond), "replica", late); ds != nil || r.Stats().LateResponses != 1 {
		t.Fatal("late answer was used")
	}
}

func TestBatchHedgeResendsTheWholeBatch(t *testing.T) {
	ms := sm.Time(time.Millisecond)
	r, prompt, chain := batchRig(t, Config{Timeout: 40 * time.Millisecond, HedgeQuantile: 0.95}, "fast", "slow")
	_, out := r.Submit(0, Request{ID: 1, Tokens: prompt})
	_, hedge := r.Tick(10 * ms) // a quarter of the timeout, without latency samples
	if len(out) != 1 || len(hedge) != 1 || hedge[0].To == out[0].To {
		t.Fatalf("first %+v, hedge %+v", out, hedge)
	}
	first, second := out[0].Msg.(*sm.LookupBatchRequest), hedge[0].Msg.(*sm.LookupBatchRequest)
	if len(first.Segments) != len(second.Segments) {
		t.Fatalf("hedge carries %d segments, the first call %d", len(second.Segments), len(first.Segments))
	}
	for i := range first.Segments {
		if first.Segments[i].FirstDepth != second.Segments[i].FirstDepth || !slices.Equal(first.Segments[i].Keys, second.Segments[i].Keys) {
			t.Fatalf("segment %d of the hedge differs from the first call's", i)
		}
	}
	replica := replicaHolding(chain, map[sm.WorkerID]int{2: 8})
	d, _ := r.Handle(12*ms, hedge[0].To, replica.Handle(12*ms, "router", hedge[0].Msg)[0].Msg)
	// Hedged counts segments asked of a second replica: all four.
	if len(d) != 1 || d[0].Worker != 2 || d[0].Claimed != 8 || d[0].Hedged != 4 || r.Stats().Hedges != 1 {
		t.Fatalf("decision %+v stats %+v", d, r.Stats())
	}
	if late, _ := r.Handle(15*ms, out[0].To, replica.Handle(15*ms, "router", out[0].Msg)[0].Msg); late != nil || r.Stats().LateResponses != 1 {
		t.Fatal("the first call's late answer was used")
	}
}

func TestBatchAnsweredUnderAnotherShardMapFailsEverySegment(t *testing.T) {
	r, prompt, _ := batchRig(t, Config{}, "replica")
	_, out := r.Submit(0, Request{ID: 1, Tokens: prompt})
	id := out[0].Msg.(*sm.LookupBatchRequest).ID
	// As with a timeout, the merge stops at the first failed segment.
	d, _ := r.Handle(1, "replica", &sm.LookupBatchResponse{ID: id, ServedMapEpoch: 2})
	if len(d) != 1 || d[0].SegmentsFailed != 1 || d[0].Claimed != 0 || r.Stats().WrongEpochResponses != 1 {
		t.Fatalf("decision %+v stats %+v", d, r.Stats())
	}
}

func TestColdBatchAnswerGivesWayToAWarmPeer(t *testing.T) {
	r, prompt, chain := batchRig(t, Config{}, "a", "b")
	_, out := r.Submit(0, Request{ID: 1, Tokens: prompt})
	replica := replicaHolding(chain, map[sm.WorkerID]int{1: 8})
	cold := replica.Handle(1, "router", out[0].Msg)[0].Msg.(*sm.LookupBatchResponse)
	cold.Cold = true
	d, retry := r.Handle(1, out[0].To, cold)
	if d != nil || len(retry) != 1 || retry[0].To == out[0].To || r.Stats().ColdRetries != 1 {
		t.Fatalf("decision %+v, retry %+v, stats %+v", d, retry, r.Stats())
	}
	if n := len(retry[0].Msg.(*sm.LookupBatchRequest).Segments); n != 4 {
		t.Fatalf("retry carries %d segments, want the whole batch of 4", n)
	}
	d, _ = r.Handle(2, retry[0].To, replica.Handle(2, "router", retry[0].Msg)[0].Msg)
	if len(d) != 1 || d[0].Worker != 1 || d[0].Claimed != 8 {
		t.Fatalf("decision %+v", d)
	}
}

func TestCachedSegmentsAreLeftOutOfBatches(t *testing.T) {
	r, prompt, chain := batchRig(t, Config{CacheTTL: time.Second, CacheEntries: 64}, "replica")
	replica := replicaHolding(chain, map[sm.WorkerID]int{1: 8})
	_, out := r.Submit(0, Request{ID: 1, Tokens: prompt})
	if d, _ := r.Handle(1, "replica", replica.Handle(1, "router", out[0].Msg)[0].Msg); len(d) != 1 {
		t.Fatalf("first request not decided: %+v", d)
	}
	// Same first four blocks, then different: segments 0 and 1 come from
	// the cache, 2 and 3 go to the index in one call.
	other := append(toks(0, 4*bs), toks(1000, 4*bs+1)...)
	_, out = r.Submit(2, Request{ID: 2, Tokens: other})
	if len(out) != 1 {
		t.Fatalf("%d calls, want 1", len(out))
	}
	b := out[0].Msg.(*sm.LookupBatchRequest)
	if len(b.Segments) != 2 || b.Segments[0].FirstDepth != 4 || b.Segments[1].FirstDepth != 6 {
		t.Fatalf("batch %+v; want the segments at depths 4 and 6", b.Segments)
	}
	d, _ := r.Handle(3, "replica", replica.Handle(3, "router", b)[0].Msg)
	if len(d) != 1 || d[0].Claimed != 4 || d[0].SegmentsQueried != 2 {
		t.Fatalf("decision %+v", d)
	}
	// The same prompt again: every segment is cached, so nothing is sent.
	if d, out := r.Submit(4, Request{ID: 3, Tokens: prompt}); len(d) != 1 || len(out) != 0 || d[0].Claimed != 8 {
		t.Fatalf("decision %+v, %d calls", d, len(out))
	}
}
