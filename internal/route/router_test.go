package route

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

const bs = 4

var ns = keys.Namespace{ModelID: "route-test", BlockSize: bs}

func toks(start, n int) []uint32 {
	t := make([]uint32, n)
	for i := range t {
		t[i] = uint32(start + i)
	}
	return t
}

func workers(n int) []sm.WorkerID {
	ws := make([]sm.WorkerID, n)
	for i := range ws {
		ws[i] = sm.WorkerID(i + 1)
	}
	return ws
}

// replicaHolding returns a replica in which worker w holds the first n
// blocks of chain, for each (w, n) in held.
func replicaHolding(chain []keys.BlockKey, held map[sm.WorkerID]int) *index.Replica {
	r := index.NewReplica(index.Config{ReorderWindow: 4, ReplayRetry: time.Millisecond, TombstoneGrace: time.Second, MapEpoch: 1})
	for w, n := range held {
		var ms []sm.Mutation
		for i, k := range chain[:n] {
			ms = append(ms, sm.Mutation{Key: k, OpVersion: uint64(i + 1), Op: sm.OpPut})
		}
		r.Handle(0, "agent", &sm.MutationBatch{Stream: sm.StreamID{Worker: w, WorkerEpoch: 1, MapEpoch: 1}, FirstSeq: 1, Mutations: ms})
	}
	return r
}

func askOf(prefix, request uint64) Ask {
	return Ask{InputTokens: 64, BlockSize: bs, PrefixTie: prefix, RequestTie: request}
}

func TestScorePrefersReuseWithinTheLoadCap(t *testing.T) {
	cands := []Candidate{
		{Worker: 1, Matched: 10, Outstanding: 9, QueuedTokens: 0}, // most reuse, every slot busy
		{Worker: 2, Matched: 6, Outstanding: 1, QueuedTokens: 100},
		{Worker: 3, Matched: 0, Outstanding: 0, QueuedTokens: 0},
	}
	// Cap ⌈1.25·(10+1)/3⌉ = 5 requests including the new one: worker 1 (9
	// outstanding) is not eligible even though its prefill queue is empty.
	c := Score{Alpha: 1, Beta: 0, Epsilon: 0.25}.Choose(askOf(7, 7), cands)
	if c.Worker != 2 {
		t.Fatalf("chose %d, want 2 (most reuse among eligible)", c.Worker)
	}
	// With a generous cap, reuse wins outright.
	if c := (Score{Alpha: 1, Beta: 0, Epsilon: 10}).Choose(askOf(7, 7), cands); c.Worker != 1 {
		t.Fatalf("chose %d, want 1", c.Worker)
	}
	// With queued prefill weighted heavily, an idle worker wins.
	if c := (Score{Alpha: 1, Beta: 10, Epsilon: 10}).Choose(askOf(7, 7), cands); c.Worker == 2 {
		t.Fatalf("chose %d, the worker with queued prefill", c.Worker)
	}
}

func TestScoreBreaksTiesByPrefixAndLeastLoadedByRequest(t *testing.T) {
	cands := []Candidate{{Worker: 1}, {Worker: 2}, {Worker: 3}, {Worker: 4}}
	byPrefix, byRequest := map[sm.WorkerID]bool{}, map[sm.WorkerID]bool{}
	for tie := uint64(0); tie < 64; tie++ {
		a := Score{Alpha: 1, Beta: 1}.Choose(askOf(tie, 1), cands)
		b := Score{Alpha: 1, Beta: 1}.Choose(askOf(tie, 2), slices.Clone(cands))
		if a.Worker != b.Worker {
			t.Fatal("the score broke the same prefix tie differently for two requests")
		}
		byPrefix[a.Worker] = true
		// Least-loaded must not care about content: one shared prefix, many
		// requests, many workers.
		byRequest[(LeastLoaded{}).Choose(askOf(42, tie), cands).Worker] = true
	}
	if len(byPrefix) != 4 || len(byRequest) != 4 {
		t.Fatalf("ties concentrate: by prefix %v, by request %v", byPrefix, byRequest)
	}
}

func TestRandomAndLeastLoaded(t *testing.T) {
	cands := []Candidate{{Worker: 1, Outstanding: 5}, {Worker: 2, Outstanding: 1}, {Worker: 3, Outstanding: 9}}
	if c := (LeastLoaded{}).Choose(askOf(0, 0), cands); c.Worker != 2 {
		t.Fatalf("least loaded chose %d", c.Worker)
	}
	a, b := Random{R: rand.New(rand.NewPCG(1, 1))}, Random{R: rand.New(rand.NewPCG(1, 1))}
	counts := map[sm.WorkerID]int{}
	for range 300 {
		x, y := a.Choose(askOf(0, 0), cands), b.Choose(askOf(0, 0), cands)
		if x != y {
			t.Fatal("random is not reproducible from its seed")
		}
		counts[x.Worker]++
	}
	if len(counts) != 3 {
		t.Fatalf("random never chose some worker: %v", counts)
	}
}

func newRouter(t *testing.T, cfg Config) *Router {
	t.Helper()
	cfg.Namespace = ns
	if cfg.Workers == nil {
		cfg.Workers = workers(3)
	}
	if cfg.Policy == nil {
		cfg.Policy = Score{Alpha: 1, Beta: 0, Epsilon: 100}
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	return New(cfg)
}

func TestApproximateRouterRemembersItsOwnDecisions(t *testing.T) {
	r := newRouter(t, Config{Source: SourceApproximate, ApproxCapacity: 100})
	prompt := toks(0, 5*bs+1)
	first, _ := r.Submit(0, Request{ID: 1, Tokens: prompt})
	second, _ := r.Submit(1, Request{ID: 2, Tokens: prompt})
	if first[0].Claimed != 0 || second[0].Worker != first[0].Worker || second[0].Claimed != 5 {
		t.Fatalf("first %+v, second %+v", first[0], second[0])
	}
	// A small assumed cache keeps a prompt's first blocks, the ones that
	// can still match, and forgets its deepest ones.
	small := newRouter(t, Config{Source: SourceApproximate, ApproxCapacity: 3})
	small.Submit(0, Request{ID: 1, Tokens: prompt})
	if d, _ := small.Submit(1, Request{ID: 2, Tokens: prompt}); d[0].Claimed != 3 {
		t.Fatalf("claimed %d blocks; the first 3 should be remembered", d[0].Claimed)
	}
	// A second prompt pushes out the first one's blocks, deepest first, and
	// what remains of the first prompt is still a usable prefix.
	other := toks(1000, 2*bs+1)
	small.Submit(2, Request{ID: 3, Tokens: other})
	if d, _ := small.Submit(3, Request{ID: 4, Tokens: prompt}); d[0].Claimed != 1 {
		t.Fatalf("claimed %d blocks of the first prompt, want its 1 remaining head block", d[0].Claimed)
	}
}

func TestFullReplicaRouterIsFedByMutationBatches(t *testing.T) {
	r := newRouter(t, Config{Source: SourceFullReplica,
		Replica: index.Config{ReorderWindow: 4, ReplayRetry: time.Millisecond, TombstoneGrace: time.Second, MapEpoch: 1}})
	prompt := toks(0, 4*bs+2)
	chain := keys.DeriveChain(ns.ID(), bs, prompt)
	batch := &sm.MutationBatch{Stream: sm.StreamID{Worker: 3, WorkerEpoch: 1, MapEpoch: 1}, FirstSeq: 1}
	for i, k := range chain[:3] {
		batch.Mutations = append(batch.Mutations, sm.Mutation{Key: k, OpVersion: uint64(i + 1), Op: sm.OpPut})
	}
	_, acks := r.Handle(0, "agent-3", batch)
	if len(acks) != 1 || acks[0].To != "agent-3" {
		t.Fatalf("acks %+v", acks)
	}
	d, _ := r.Submit(1, Request{ID: 1, Tokens: prompt})
	if d[0].Worker != 3 || d[0].Claimed != 3 {
		t.Fatalf("decision %+v", d[0])
	}
}

func TestOracleUsesTrueCachesAndLoads(t *testing.T) {
	r := newRouter(t, Config{Source: SourceOracle,
		TrueMatch: func(w sm.WorkerID, chain []keys.BlockKey) int {
			if w == 2 {
				return len(chain)
			}
			return 0
		},
		TrueLoad: func(sm.WorkerID) (int64, int64) { return 0, 0 },
	})
	if d, _ := r.Submit(0, Request{ID: 1, Tokens: toks(0, 3*bs)}); d[0].Worker != 2 || d[0].Claimed != 2 {
		t.Fatalf("decision %+v (an aligned prompt can reuse all but its last block)", d[0])
	}
}

// lookupRig routes through a real replica with segment length 2.
type lookupRig struct {
	t       *testing.T
	router  *Router
	replica *index.Replica
	prompt  []uint32
	chain   []keys.BlockKey
}

func newLookupRig(t *testing.T, parallelism int, held map[sm.WorkerID]int) *lookupRig {
	prompt := toks(0, 8*bs+1) // 8 reusable blocks: 4 segments of 2
	chain := keys.DeriveChain(ns.ID(), bs, prompt)
	return &lookupRig{
		t: t, prompt: prompt, chain: chain, replica: replicaHolding(chain, held),
		router: newRouter(t, Config{Source: SourceIndex, SegmentLen: 2, Parallelism: parallelism,
			Timeout: 10 * time.Millisecond, Map: shardmap.Single(1, "replica")}),
	}
}

func (g *lookupRig) answer(now sm.Time, req sm.Envelope) ([]Decision, []sm.Envelope) {
	resp := g.replica.Handle(now, "router", req.Msg)
	return g.router.Handle(now, "replica", resp[0].Msg)
}

func TestIndexLookupsMergeSegmentsInOrder(t *testing.T) {
	g := newLookupRig(t, 4, map[sm.WorkerID]int{1: 8, 2: 5, 3: 2})
	d, out := g.router.Submit(0, Request{ID: 1, Tokens: g.prompt})
	if d != nil || len(out) != 4 {
		t.Fatalf("submit: %d decisions, %d lookups; want 0 and 4", len(d), len(out))
	}
	// Answers arrive in reverse order; the decision waits for all of them.
	var final []Decision
	for i := len(out) - 1; i >= 0; i-- {
		ds, _ := g.answer(1, out[i])
		final = append(final, ds...)
	}
	if len(final) != 1 || final[0].Worker != 1 || final[0].Claimed != 8 || final[0].SegmentsQueried != 4 {
		t.Fatalf("decision %+v", final)
	}
}

func TestIndexLookupsStopWhenNoWorkerCanStillMatch(t *testing.T) {
	g := newLookupRig(t, 1, map[sm.WorkerID]int{1: 3}) // worker 1 misses block 3, in segment 1
	_, out := g.router.Submit(0, Request{ID: 1, Tokens: g.prompt})
	_, out = g.answer(1, out[0]) // segment 0: fully matched by worker 1
	if len(out) != 1 {
		t.Fatalf("segment 1 not requested after a full match of segment 0")
	}
	d, out := g.answer(2, out[0]) // segment 1: worker 1 matches only one key
	if len(d) != 1 || len(out) != 0 || d[0].Claimed != 3 || d[0].SegmentsQueried != 2 {
		t.Fatalf("decision %+v, %d more lookups; want claimed 3 after 2 segments", d, len(out))
	}
	if g.router.Stats().EarlyTerminations != 1 {
		t.Fatalf("stats %+v", g.router.Stats())
	}
}

// An unanswered segment counts as unmatched for every worker, so a timeout
// can only lower a match, never raise it.
func TestTimedOutSegmentsNeverIncreaseAMatch(t *testing.T) {
	held := map[sm.WorkerID]int{1: 8, 2: 6}
	full := newLookupRig(t, 4, held)
	_, out := full.router.Submit(0, Request{ID: 1, Tokens: full.prompt})
	var all []Decision
	for _, e := range out {
		ds, _ := full.answer(1, e)
		all = append(all, ds...)
	}

	g := newLookupRig(t, 4, held)
	_, out = g.router.Submit(0, Request{ID: 1, Tokens: g.prompt})
	g.answer(1, out[0])
	g.answer(1, out[1])
	g.answer(1, out[3]) // segment 2 never answers
	if next, ok := g.router.NextTick(); !ok || next != sm.Time(10*time.Millisecond) {
		t.Fatalf("NextTick %v %v", next, ok)
	}
	d, _ := g.router.Tick(sm.Time(10 * time.Millisecond))
	if len(d) != 1 || d[0].SegmentsFailed != 1 || d[0].Claimed != 4 || d[0].Claimed > all[0].Claimed {
		t.Fatalf("after timeout %+v; with every answer %+v", d, all)
	}
	// A late answer for the timed-out segment is ignored.
	if ds, _ := g.answer(20, out[2]); ds != nil || g.router.Stats().LateResponses != 1 {
		t.Fatal("late answer was used")
	}
}

func TestShortPromptsAreRoutedWithoutLookups(t *testing.T) {
	r := newRouter(t, Config{Source: SourceIndex, SegmentLen: 2, Parallelism: 2, Timeout: time.Millisecond,
		Map: shardmap.Single(1, "replica")})
	d, out := r.Submit(0, Request{ID: 1, Tokens: toks(0, bs)}) // one block: nothing reusable
	if len(d) != 1 || out != nil {
		t.Fatalf("%d decisions, %d lookups", len(d), len(out))
	}
}

func TestLoadSamplesAndRoutedWorkShapeTheEstimate(t *testing.T) {
	r := newRouter(t, Config{Source: SourceNone, Policy: LeastLoaded{}, Workers: workers(2)})
	r.Handle(0, "agent-1", &sm.LoadSample{Worker: 1, At: 10, Running: 3, Queued: 1, QueuedTokens: 100})
	r.Handle(0, "agent-2", &sm.LoadSample{Worker: 2, At: 10, Running: 2, QueuedTokens: 50})
	d, _ := r.Submit(11, Request{ID: 1, Tokens: toks(0, 80)})
	if d[0].Worker != 2 {
		t.Fatalf("chose %d, want worker 2 with fewer outstanding requests", d[0].Worker)
	}
	d, _ = r.Submit(12, Request{ID: 2, Tokens: toks(0, 80)})
	d2, _ := r.Submit(13, Request{ID: 3, Tokens: toks(0, 80)})
	// Worker 2 now has 2 sampled + 2 routed = 4, like worker 1: the third
	// goes by queued tokens (worker 1: 100, worker 2: 50 + 160).
	if d[0].Worker != 2 || d2[0].Worker != 1 {
		t.Fatalf("chose %d then %d, want 2 then 1 after accounting for routed work", d[0].Worker, d2[0].Worker)
	}
	// A sample older than the last one is ignored; a newer one resets.
	r.Handle(14, "agent-1", &sm.LoadSample{Worker: 1, At: 5})
	if out, queued := r.loadOf(1); r.Stats().StaleLoadSamples != 1 || out != 5 || queued != 180 {
		t.Fatalf("stale sample: load %d/%d stats %+v", out, queued, r.Stats())
	}
	r.Handle(15, "agent-1", &sm.LoadSample{Worker: 1, At: 14, Running: 1, QueuedTokens: 7})
	if out, queued := r.loadOf(1); out != 1 || queued != 7 {
		t.Fatalf("load after a fresh sample %d/%d", out, queued)
	}
}

// Requests that all share one prefix must still spread over the fleet under
// least-loaded routing: it is the cache-oblivious baseline.
func TestLeastLoadedSpreadsASharedPrefix(t *testing.T) {
	r := newRouter(t, Config{Source: SourceNone, Policy: LeastLoaded{}, Workers: workers(8)})
	used := map[sm.WorkerID]int{}
	for i := range uint64(16) {
		d, _ := r.Submit(sm.Time(i), Request{ID: i + 1, Tokens: toks(0, 10*bs)})
		used[d[0].Worker]++
	}
	for w, n := range used {
		if n != 2 {
			t.Fatalf("worker %d got %d of 16 requests (all: %v); want 2 each", w, n, used)
		}
	}
}

func TestConfigValidation(t *testing.T) {
	for name, cfg := range map[string]Config{
		"no workers": {Namespace: ns, Source: SourceNone, Policy: LeastLoaded{}},
		"no policy":  {Namespace: ns, Source: SourceNone, Workers: workers(1)},
		"index":      {Namespace: ns, Source: SourceIndex, Workers: workers(1), Policy: LeastLoaded{}},
		"approx":     {Namespace: ns, Source: SourceApproximate, Workers: workers(1), Policy: LeastLoaded{}},
		"oracle":     {Namespace: ns, Source: SourceOracle, Workers: workers(1), Policy: LeastLoaded{}},
		"unknown":    {Namespace: ns, Source: "psychic", Workers: workers(1), Policy: LeastLoaded{}},
	} {
		if cfg.Validate() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// The cap is ⌈(1+ε)·(outstanding+1)/workers⌉ including the new request.
// With 3 requests on 4 workers it is ⌈1.25·4/4⌉ = 2, so a worker already
// serving one request can still take a request that matches its cache; a
// cap of (1+ε)·mean without the ceiling (0.94) would exclude it. With 1
// request on 4 workers the cap is 1: the rule spreads very light load.
func TestLoadCapFollowsBoundedLoadHashing(t *testing.T) {
	cands := []Candidate{{Worker: 1, Matched: 8, Outstanding: 1}, {Worker: 2, Outstanding: 1}, {Worker: 3, Outstanding: 1}, {Worker: 4}}
	if c := (Score{Alpha: 1, Epsilon: 0.25}).Choose(askOf(1, 1), cands); c.Worker != 1 {
		t.Fatalf("chose %d; worker 1 is within the cap and has the match", c.Worker)
	}
	light := []Candidate{{Worker: 1, Matched: 8, Outstanding: 1}, {Worker: 2}, {Worker: 3}, {Worker: 4}}
	if c := (Score{Alpha: 1, Epsilon: 0.25}).Choose(askOf(1, 1), light); c.Worker == 1 {
		t.Fatal("worker 1 exceeds the cap of 1 but was chosen")
	}
}

// A sample taken before some routed requests must not erase them.
func TestLateSampleKeepsLaterRoutedRequests(t *testing.T) {
	r := newRouter(t, Config{Source: SourceNone, Policy: LeastLoaded{}, Workers: workers(2)})
	r.Submit(10, Request{ID: 1, Tokens: toks(0, 40)})
	r.Submit(10, Request{ID: 2, Tokens: toks(0, 40)})
	r.Handle(11, "agent-1", &sm.LoadSample{Worker: 1, At: 5})
	r.Handle(11, "agent-2", &sm.LoadSample{Worker: 2, At: 5})
	o1, _ := r.loadOf(1)
	o2, _ := r.loadOf(2)
	if o1+o2 != 2 {
		t.Fatalf("outstanding %d + %d after a sample older than both decisions, want 2", o1, o2)
	}
	r.Handle(12, "agent-1", &sm.LoadSample{Worker: 1, At: 12, Running: 1})
	if o, _ := r.loadOf(1); o != 1 {
		t.Fatalf("worker 1 outstanding %d after a sample covering its request, want 1", o)
	}
}

func TestLookupsAnsweredUnderAnotherShardMapCountAsUnmatched(t *testing.T) {
	g := newLookupRig(t, 4, map[sm.WorkerID]int{1: 8})
	_, out := g.router.Submit(0, Request{ID: 1, Tokens: g.prompt})
	var d []Decision
	for _, e := range out {
		resp := g.replica.Handle(1, "router", e.Msg)[0].Msg.(*sm.LookupResponse)
		resp.ServedMapEpoch = 2
		ds, _ := g.router.Handle(1, "replica", resp)
		d = append(d, ds...)
	}
	if len(d) != 1 || d[0].Claimed != 0 || g.router.Stats().WrongEpochResponses == 0 {
		t.Fatalf("decision %+v stats %+v", d, g.router.Stats())
	}
}

func TestDeadWorkersAreNotChosen(t *testing.T) {
	r := newRouter(t, Config{Source: SourceNone, Policy: LeastLoaded{}, Workers: workers(3)})
	r.Handle(0, "registry", &sm.MembershipUpdate{Worker: 2, Incarnation: 1, Alive: false})
	for i := range uint64(30) {
		if d, _ := r.Submit(sm.Time(i), Request{ID: i + 1, Tokens: toks(0, 40)}); d[0].Worker == 2 {
			t.Fatal("chose a worker whose lease expired")
		}
	}
	// An update from an older incarnation does not revive it.
	r.Handle(1, "registry", &sm.MembershipUpdate{Worker: 2, Incarnation: 0, Alive: true})
	if r.live[2].alive || r.Stats().StaleMembership != 1 {
		t.Fatal("stale membership update applied")
	}
	r.Handle(2, "registry", &sm.MembershipUpdate{Worker: 1, Incarnation: 1, Alive: false})
	r.Handle(2, "registry", &sm.MembershipUpdate{Worker: 3, Incarnation: 1, Alive: false})
	if d, _ := r.Submit(3, Request{ID: 99, Tokens: toks(0, 40)}); !d[0].NoLiveWorker || d[0].Worker != 0 {
		t.Fatalf("with every lease expired: %+v", d[0])
	}
}

// hedgeRig is a router with one shard on two replicas.
func hedgeRig(t *testing.T) (*Router, []uint32) {
	r := newRouter(t, Config{Source: SourceIndex, SegmentLen: 64, Parallelism: 1, Timeout: 40 * time.Millisecond,
		HedgeQuantile: 0.95, Map: shardmap.Single(1, "fast", "slow")})
	return r, toks(0, 4*bs+1)
}

func respond(r *Router, now sm.Time, e sm.Envelope) []Decision {
	req := e.Msg.(*sm.LookupRequest)
	d, _ := r.Handle(now, e.To, &sm.LookupResponse{ID: req.ID, ServedMapEpoch: 1})
	return d
}

func TestSlowLookupsAreHedgedToAnotherReplica(t *testing.T) {
	r, prompt := hedgeRig(t)
	ms := sm.Time(time.Millisecond)
	_, out := r.Submit(0, Request{ID: 1, Tokens: prompt})
	if len(out) != 1 {
		t.Fatalf("%d lookups", len(out))
	}
	first := out[0].To
	// Without latency samples the hedge waits a quarter of the timeout.
	if next, _ := r.NextTick(); next != 10*ms {
		t.Fatalf("hedge scheduled at %v, want 10ms", next)
	}
	_, hedge := r.Tick(10 * ms)
	if len(hedge) != 1 || hedge[0].To == first {
		t.Fatalf("hedge %+v (first went to %s)", hedge, first)
	}
	// The hedge answers first and decides; the original's late answer is
	// ignored.
	d := respond(r, 12*ms, hedge[0])
	if len(d) != 1 || d[0].Hedged != 1 || r.Stats().Hedges != 1 {
		t.Fatalf("decision %+v stats %+v", d, r.Stats())
	}
	if late := respond(r, 15*ms, out[0]); late != nil || r.Stats().LateResponses != 1 {
		t.Fatal("late answer from the original replica was used")
	}
}

func TestLookupsGoToTheFasterReplica(t *testing.T) {
	r, prompt := hedgeRig(t)
	// Teach the router that "slow" takes 20 ms and "fast" 1 ms.
	for i := range uint64(10) {
		at := sm.Time(i) * sm.Time(100*time.Millisecond)
		_, out := r.Submit(at, Request{ID: i + 1, Tokens: prompt})
		lat := time.Millisecond
		if out[0].To == "slow" {
			lat = 20 * time.Millisecond
		}
		respond(r, at.Add(lat), out[0])
	}
	for i := range uint64(5) {
		_, out := r.Submit(sm.Time(5*time.Second)+sm.Time(i), Request{ID: 100 + i, Tokens: prompt})
		if out[0].To != "fast" {
			t.Fatalf("lookup went to %s after the router measured both", out[0].To)
		}
	}
	// With enough samples the hedge delay follows the replica's own tail.
	if d := r.hedgeDelay("fast"); d != time.Millisecond {
		t.Fatalf("hedge delay for the fast replica %v, want 1ms", d)
	}
}

// A replica that has not yet heard of a worker's restart still reports the
// old incarnation's blocks; a router that knows the new lease ignores them.
func TestMatchesOfAReplacedIncarnationAreIgnored(t *testing.T) {
	g := newLookupRig(t, 4, map[sm.WorkerID]int{1: 8}) // held by incarnation 1
	g.router.Handle(0, "registry", &sm.MembershipUpdate{Worker: 1, Incarnation: 2, Alive: true})
	_, out := g.router.Submit(0, Request{ID: 1, Tokens: g.prompt})
	var d []Decision
	for _, e := range out {
		ds, _ := g.answer(1, e)
		d = append(d, ds...)
	}
	if len(d) != 1 || d[0].Claimed != 0 || g.router.Stats().StaleIncarnationMatches == 0 {
		t.Fatalf("decision %+v stats %+v", d, g.router.Stats())
	}
}

// A replica whose answers always lose to the hedge is still measured by
// its late answers, so the router stops asking it first.
func TestAReplicaThatAlwaysLosesToTheHedgeStopsBeingAskedFirst(t *testing.T) {
	r, prompt := hedgeRig(t)
	ms := sm.Time(time.Millisecond)
	firsts := map[sm.NodeID]int{}
	for i := range uint64(30) {
		at := sm.Time(i) * 100 * ms
		_, out := r.Submit(at, Request{ID: i + 1, Tokens: prompt})
		first := out[0]
		firsts[first.To]++
		if first.To == "fast" {
			respond(r, at+ms, first)
			continue
		}
		// "slow" never answers in time: the hedge to "fast" decides, and
		// slow's answer arrives late.
		next, _ := r.NextTick()
		_, hedge := r.Tick(next)
		respond(r, next+ms, hedge[0])
		respond(r, at+30*ms, first)
	}
	if firsts["slow"] > 3 {
		t.Fatalf("slow replica asked first %d times of 30", firsts["slow"])
	}
}

// Without membership heartbeats for longer than the maximum freeze, the
// router stops trusting what it knows and routes by load alone.
func TestRoutingFallsBackToLoadAfterTheMaximumFreeze(t *testing.T) {
	g := newLookupRig(t, 4, map[sm.WorkerID]int{1: 8})
	g.router.cfg.MaxFreeze = time.Second
	g.router.Handle(0, "registry", &sm.MembershipHeartbeat{})
	// Within the freeze: the lookup finds worker 1's prefix.
	_, out := g.router.Submit(sm.Time(500*time.Millisecond), Request{ID: 1, Tokens: g.prompt})
	if len(out) == 0 {
		t.Fatal("no lookups within the freeze")
	}
	// Past it: decided at once, by load, claiming nothing.
	d, out := g.router.Submit(sm.Time(2*time.Second), Request{ID: 2, Tokens: g.prompt})
	if len(out) != 0 || len(d) != 1 || d[0].Claimed != 0 || g.router.Stats().FrozenDecisions != 1 {
		t.Fatalf("past the freeze: %d lookups, decision %+v, stats %+v", len(out), d, g.router.Stats())
	}
	// A heartbeat ends the freeze.
	g.router.Handle(sm.Time(2*time.Second), "registry", &sm.MembershipHeartbeat{})
	if _, out := g.router.Submit(sm.Time(2*time.Second), Request{ID: 3, Tokens: g.prompt}); len(out) == 0 {
		t.Fatal("still frozen after a heartbeat")
	}
}

func nextMap(t *testing.T) *shardmap.Map {
	t.Helper()
	m, err := shardmap.New(2, []shardmap.Shard{{ID: 0, Replicas: []sm.NodeID{"a", "b"}}, {ID: 1, Replicas: []sm.NodeID{"c", "d"}}}, 8)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// The router moves to a new shard map only once every shard of it has a
// warm replica; until then requests are routed under the old map.
func TestRouterSwitchesMapsOnceEveryNewShardIsWarm(t *testing.T) {
	r := newRouter(t, Config{Source: SourceIndex, SegmentLen: 2, Parallelism: 4, Timeout: 10 * time.Millisecond,
		Map: shardmap.Single(1, "old")})
	if err := r.Prepare(nextMap(t)); err != nil {
		t.Fatal(err)
	}
	r.Handle(0, "a", &sm.ReplicaWarm{Shard: 0, MapEpoch: 2})
	if r.MapEpoch() != 1 {
		t.Fatal("switched with shard 1 still cold")
	}
	_, out := r.Submit(0, Request{ID: 1, Tokens: toks(0, 8*bs+1)})
	for _, e := range out {
		if e.To != "old" || e.Msg.(*sm.LookupRequest).MapEpoch != 1 {
			t.Fatalf("lookup %+v before the switch", e)
		}
	}
	r.Handle(1, "d", &sm.ReplicaWarm{Shard: 1, MapEpoch: 2})
	if r.MapEpoch() != 2 || r.Stats().MapSwitches != 1 {
		t.Fatalf("map epoch %d after every shard warmed", r.MapEpoch())
	}
	// Under the new map the warm replica of each shard is asked first.
	_, out = r.Submit(2, Request{ID: 2, Tokens: toks(100, 8*bs+1)})
	for _, e := range out {
		if e.To == "b" || e.To == "c" || e.Msg.(*sm.LookupRequest).MapEpoch != 2 {
			t.Fatalf("lookup %+v went to a cold replica or the old map", e)
		}
	}
	if err := r.Prepare(nextMap(t)); err == nil {
		t.Fatal("prepared an epoch that is not newer")
	}
}

// A replica that has already moved to the new map answers under it; the
// router takes that as its cue to switch too.
func TestRouterSwitchesWhenAReplicaAnswersUnderTheNewMap(t *testing.T) {
	g := newLookupRig(t, 4, map[sm.WorkerID]int{1: 8})
	m, _ := shardmap.New(2, []shardmap.Shard{{ID: 0, Replicas: []sm.NodeID{"replica"}}}, 8)
	if err := g.router.Prepare(m); err != nil {
		t.Fatal(err)
	}
	_, out := g.router.Submit(0, Request{ID: 1, Tokens: g.prompt})
	resp := g.replica.Handle(1, "router", out[0].Msg)[0].Msg.(*sm.LookupResponse)
	resp.ServedMapEpoch = 2
	g.router.Handle(1, "replica", resp)
	if g.router.MapEpoch() != 2 {
		t.Fatalf("still at map epoch %d after an answer under epoch 2", g.router.MapEpoch())
	}
}

// Replicas of a new map may warm up before the router hears of the map;
// their notices are kept, so the router switches as soon as it does.
func TestWarmNoticesThatArriveBeforeTheMapAreKept(t *testing.T) {
	r := newRouter(t, Config{Source: SourceIndex, SegmentLen: 2, Parallelism: 4, Timeout: 10 * time.Millisecond,
		Map: shardmap.Single(1, "old")})
	r.Handle(0, "a", &sm.ReplicaWarm{Shard: 0, MapEpoch: 2})
	r.Handle(0, "d", &sm.ReplicaWarm{Shard: 1, MapEpoch: 2})
	if err := r.Prepare(nextMap(t)); err != nil {
		t.Fatal(err)
	}
	if r.MapEpoch() != 2 {
		t.Fatalf("map epoch %d although every shard of epoch 2 had said it was warm", r.MapEpoch())
	}
}

// A replica still being rebuilt flags its answers as cold. While a warm
// peer exists the router asks the peer instead, and asks it first from then
// on; an unflagged answer makes the replica warm again.
func TestColdAnswersGiveWayToAWarmPeer(t *testing.T) {
	r, prompt := hedgeRig(t)
	_, out := r.Submit(0, Request{ID: 1, Tokens: prompt})
	cold := out[0].To
	d, retry := r.Handle(1, cold, &sm.LookupResponse{ID: out[0].Msg.(*sm.LookupRequest).ID, ServedMapEpoch: 1, Cold: true,
		Matches: []sm.WorkerMatch{{Worker: 1, WorkerEpoch: 1, Matched: 1}}})
	if len(d) != 0 || len(retry) != 1 || retry[0].To == cold || r.Stats().ColdRetries != 1 {
		t.Fatalf("decisions %+v, retry %+v, stats %+v", d, retry, r.Stats())
	}
	if d := respond(r, 2, retry[0]); len(d) != 1 || d[0].Claimed != 0 {
		t.Fatalf("decision %+v; want the warm peer's answer (no match)", d)
	}
	_, out = r.Submit(3, Request{ID: 2, Tokens: prompt})
	if out[0].To == cold {
		t.Fatal("the cold replica was asked first while its peer is warm")
	}
	respond(r, 4, out[0])
	// A warm notice, or an unflagged answer, makes the replica warm again.
	r.Handle(5, cold, &sm.ReplicaWarm{Shard: 0, MapEpoch: 1})
	if r.cold[epochNode{1, cold}] {
		t.Fatal("still cold after its warm notice")
	}
	r.cold[epochNode{1, "fast"}], r.cold[epochNode{1, "slow"}] = true, true
	_, out = r.Submit(6, Request{ID: 3, Tokens: prompt})
	if d := respond(r, 7, out[0]); len(d) != 1 || r.cold[epochNode{1, out[0].To}] {
		t.Fatalf("decision %+v; %s still cold after an unflagged answer", d, out[0].To)
	}
}

// With no warm replica to ask, a cold answer is used: its matches are true,
// only possibly incomplete.
func TestColdAnswerIsUsedWithoutAWarmPeer(t *testing.T) {
	r := newRouter(t, Config{Source: SourceIndex, SegmentLen: 64, Parallelism: 1, Timeout: 40 * time.Millisecond,
		Map: shardmap.Single(1, "only")})
	prompt := toks(0, 4*bs+1)
	_, out := r.Submit(0, Request{ID: 1, Tokens: prompt})
	d, retry := r.Handle(1, "only", &sm.LookupResponse{ID: out[0].Msg.(*sm.LookupRequest).ID, ServedMapEpoch: 1, Cold: true,
		Matches: []sm.WorkerMatch{{Worker: 2, WorkerEpoch: 1, Matched: 3}}})
	if len(retry) != 0 || len(d) != 1 || d[0].Worker != 2 || d[0].Claimed != 3 || r.Stats().ColdAnswers != 1 {
		t.Fatalf("decisions %+v, retry %+v, stats %+v", d, retry, r.Stats())
	}
}

// The full-replica baseline drops a replaced incarnation's matches too.
func TestFullReplicaRouterIgnoresAReplacedIncarnation(t *testing.T) {
	r := newRouter(t, Config{Source: SourceFullReplica,
		Replica: index.Config{ReorderWindow: 4, ReplayRetry: time.Millisecond, TombstoneGrace: time.Second, MapEpoch: 1}})
	prompt := toks(0, 4*bs+2)
	chain := keys.DeriveChain(ns.ID(), bs, prompt)
	batch := &sm.MutationBatch{Stream: sm.StreamID{Worker: 3, WorkerEpoch: 1, MapEpoch: 1}, FirstSeq: 1}
	for i, k := range chain[:3] {
		batch.Mutations = append(batch.Mutations, sm.Mutation{Key: k, OpVersion: uint64(i + 1), Op: sm.OpPut})
	}
	r.Handle(0, "agent-3", batch)
	r.Handle(0, "registry", &sm.MembershipUpdate{Worker: 3, Incarnation: 2, Alive: true})
	d, _ := r.Submit(1, Request{ID: 1, Tokens: prompt})
	if d[0].Claimed != 0 || r.Stats().StaleIncarnationMatches == 0 {
		t.Fatalf("decision %+v stats %+v", d[0], r.Stats())
	}
}

// spreadRig is a router with one shard on four replicas, choosing by
// choice, and a prompt of one segment.
func spreadRig(t *testing.T, choice ReplicaChoice, seed uint64) (*Router, []uint32) {
	r := newRouter(t, Config{Source: SourceIndex, SegmentLen: 64, Parallelism: 1, Timeout: 40 * time.Millisecond,
		Map: shardmap.Single(1, "r0", "r1", "r2", "r3"), ReplicaChoice: choice, ChoiceSeed: seed})
	return r, toks(0, 4*bs+1)
}

// asked submits n requests whose lookups are never answered and returns
// how many lookups each replica was sent.
func asked(r *Router, prompt []uint32, n int) map[sm.NodeID]int {
	counts := map[sm.NodeID]int{}
	for i := range uint64(n) {
		_, out := r.Submit(sm.Time(i), Request{ID: i + 1, Tokens: prompt})
		for _, e := range out {
			counts[e.To]++
		}
	}
	return counts
}

// With no latency measured yet every replica looks equally fast, and
// "fastest" sends everything to the first: the herding that two choices
// avoids.
func TestFastestSendsEveryLookupToOneReplicaUntilItMeasures(t *testing.T) {
	r, prompt := spreadRig(t, ChooseFastest, 0)
	if got := asked(r, prompt, 40); got["r0"] != 40 {
		t.Fatalf("lookups per replica %v, want all 40 on r0", got)
	}
}

// Two choices asks the less busy of two drawn replicas, so lookups left
// in flight spread over every replica, within a few of each other.
func TestTwoChoicesSpreadsLookupsOverEveryReplica(t *testing.T) {
	r, prompt := spreadRig(t, ChooseTwo, 1)
	got := asked(r, prompt, 400)
	lo, hi := 400, 0
	for _, rep := range []sm.NodeID{"r0", "r1", "r2", "r3"} {
		lo, hi = min(lo, got[rep]), max(hi, got[rep])
	}
	if lo == 0 || hi-lo > 3 {
		t.Fatalf("lookups per replica %v: some replica unused or the spread exceeds 3", got)
	}
}

// Of two replicas, two choices always draws both and picks the one with
// fewer lookups in flight; answering a replica's lookups frees it again.
func TestTwoChoicesPrefersTheReplicaWithFewerLookupsInFlight(t *testing.T) {
	r := newRouter(t, Config{Source: SourceIndex, SegmentLen: 64, Parallelism: 1, Timeout: 40 * time.Millisecond,
		Map: shardmap.Single(1, "a", "b"), ReplicaChoice: ChooseTwo, ChoiceSeed: 9})
	prompt := toks(0, 4*bs+1)
	var toA []sm.Envelope
	for i := range uint64(6) {
		_, out := r.Submit(sm.Time(i), Request{ID: i + 1, Tokens: prompt})
		if out[0].To == "a" {
			toA = append(toA, out[0])
		}
	}
	if len(toA) != 3 {
		t.Fatalf("%d of 6 unanswered lookups went to a, want 3", len(toA))
	}
	// a answers all of its lookups; b's stay in flight, so a is chosen next.
	for _, e := range toA {
		respond(r, sm.Time(time.Millisecond), e)
	}
	for i := range uint64(3) {
		if _, out := r.Submit(sm.Time(2*time.Millisecond)+sm.Time(i), Request{ID: 100 + i, Tokens: prompt}); out[0].To != "a" {
			t.Fatalf("lookup %d went to %s while b had more in flight", i, out[0].To)
		}
	}
}

// Routers seeded differently draw different replicas; the same seed draws
// the same ones, so simulation runs stay reproducible.
func TestTwoChoicesDrawsFollowTheSeed(t *testing.T) {
	order := func(seed uint64) []sm.NodeID {
		r, prompt := spreadRig(t, ChooseTwo, seed)
		var to []sm.NodeID
		for i := range uint64(32) {
			_, out := r.Submit(sm.Time(i), Request{ID: i + 1, Tokens: prompt})
			to = append(to, out[0].To)
			respond(r, sm.Time(i), out[0]) // nothing stays in flight: draws alone decide
		}
		return to
	}
	if !slices.Equal(order(5), order(5)) {
		t.Fatal("the same seed drew different replicas")
	}
	if slices.Equal(order(5), order(6)) {
		t.Fatal("two seeds drew the same 32 replicas")
	}
}

func TestTwoChoicesSkipsColdReplicasWhileAWarmOneExists(t *testing.T) {
	r, prompt := spreadRig(t, ChooseTwo, 3)
	for _, rep := range []sm.NodeID{"r0", "r1", "r2"} {
		r.cold[epochNode{1, rep}] = true
	}
	if got := asked(r, prompt, 20); got["r3"] != 20 {
		t.Fatalf("lookups per replica %v, want all 20 on r3, the only warm one", got)
	}
}
