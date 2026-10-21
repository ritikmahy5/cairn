package sim

import (
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/agent"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

const bs = 4

var testNS = keys.Namespace{ModelID: "sim-test", BlockSize: bs}

func cost(t *testing.T) CostModel {
	t.Helper()
	c, err := NewCostModel(1, 10, 0, 0, 2) // 1 ms + 10 µs/token prefill, 2 ms per output token
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func newWorker(t *testing.T, capacity, concurrency int) *Worker {
	return NewWorker(WorkerConfig{ID: 1, BlockSize: bs, CapacityBlocks: capacity, MaxConcurrency: concurrency,
		Cost: cost(t), Namespace: testNS.ID()})
}

func request(id uint64, at sm.Time, prompt, output []uint32) *Request {
	return &Request{ID: id, Arrival: at, Prompt: prompt, Output: output,
		Keys: keys.DeriveChain(testNS.ID(), bs, prompt)}
}

func seqTokens(start, n int) []uint32 {
	t := make([]uint32, n)
	for i := range t {
		t[i] = uint32(start + i)
	}
	return t
}

// run drives w until idle, feeding its events to a, and returns everything
// the worker reported.
func run(t *testing.T, w *Worker, a *agent.Agent, out Output) Output {
	t.Helper()
	all := out
	feed := func(o Output) {
		for _, ev := range o.Events {
			a.OnEngineEvent(0, ev)
		}
	}
	feed(out)
	for {
		next, ok := w.NextTick()
		if !ok {
			break
		}
		o := w.Advance(next)
		feed(o)
		all.merge(o)
		if err := w.Check(); err != nil {
			t.Fatal(err)
		}
	}
	return all
}

func newAgent() *agent.Agent {
	return agent.New(agent.Config{Worker: 1, WorkerEpoch: 1, Namespace: testNS, SegmentLen: 4,
		Map: shardmap.Single(1, "r"), MaxBatch: 64, BatchDelay: time.Millisecond,
		ReplayBuffer: 1 << 20, RetransmitAfter: time.Second})
}

func TestCostModelIsExactIntegerArithmetic(t *testing.T) {
	c, err := NewCostModel(5, 60, 0.5, 0.75, 20)
	if err != nil {
		t.Fatal(err)
	}
	// 5 ms + 6,000 × 60 µs + 6,000 × 7,000 × 0.5 ns + 7,000 × 0.75 µs
	// = 5 + 360 + 21 + 5.25 ms.
	if got, want := c.Prefill(6000, 7000), 391250*time.Microsecond; got != want {
		t.Fatalf("Prefill = %v, want %v", got, want)
	}
	if got := c.Decode(500); got != 10*time.Second {
		t.Fatalf("Decode = %v, want 10s", got)
	}
	if _, err := NewCostModel(-1, 0, 0, 0, 0); err == nil {
		t.Fatal("negative coefficient accepted")
	}
}

func TestRepeatedPromptReusesItsBlocks(t *testing.T) {
	w := newWorker(t, 100, 1)
	a := newAgent()
	prompt := seqTokens(0, 3*bs+1) // three full blocks and one partial
	all := run(t, w, a, w.Admit(0, request(1, 0, prompt, seqTokens(1000, 2))))
	all = run(t, w, a, mergeOut(all, w.Admit(sm.Time(time.Second), request(2, sm.Time(time.Second), prompt, seqTokens(2000, 2)))))
	if len(all.Started) != 2 || all.Started[0].TrueBlocks != 0 || all.Started[1].TrueBlocks != 3 {
		t.Fatalf("started %+v", all.Started)
	}
	// The second request recomputes only its partial block: prefill of one
	// token, so first token at 1 s + 1 ms + 10 µs.
	if f := all.Finished[1]; f.FirstToken != sm.Time(time.Second+time.Millisecond+10*time.Microsecond) {
		t.Fatalf("second first token at %v", f.FirstToken)
	}
}

func mergeOut(a, b Output) Output { a.merge(b); return a }

func TestFullyCachedAlignedPromptRecomputesItsLastBlock(t *testing.T) {
	w := newWorker(t, 100, 1)
	a := newAgent()
	prompt := seqTokens(0, 3*bs) // exactly three blocks
	all := run(t, w, a, w.Admit(0, request(1, 0, prompt, nil)))
	all = run(t, w, a, mergeOut(all, w.Admit(sm.Time(time.Second), request(2, sm.Time(time.Second), prompt, nil))))
	if got := all.Started[1].TrueBlocks; got != 2 {
		t.Fatalf("reused %d blocks, want 2 (at least one token is always computed)", got)
	}
}

func TestOutputBlocksAreCachedForTheNextTurn(t *testing.T) {
	w := newWorker(t, 100, 1)
	a := newAgent()
	turn1 := seqTokens(0, 2*bs+2)
	out1 := seqTokens(500, 2*bs) // the conversation's first response
	all := run(t, w, a, w.Admit(0, request(1, 0, turn1, out1)))
	// The next turn's prompt is the previous prompt, the response, and more.
	turn2 := append(append(slices.Clone(turn1), out1...), seqTokens(900, 3)...)
	all = run(t, w, a, mergeOut(all, w.Admit(sm.Time(time.Minute), request(2, sm.Time(time.Minute), turn2, nil))))
	// turn1+out1 is 18 tokens = 4 full blocks, all reusable by turn 2.
	if got := all.Started[1].TrueBlocks; got != 4 {
		t.Fatalf("turn 2 reused %d blocks, want 4", got)
	}
}

func TestEvictionIsLeastRecentlyReleasedTailFirst(t *testing.T) {
	w := newWorker(t, 8, 1)
	a := newAgent()
	p1, p2 := seqTokens(0, 3*bs+1), seqTokens(100, 3*bs+1) // 4 blocks each (3 cacheable)
	all := run(t, w, a, w.Admit(0, request(1, 0, p1, nil)))
	all = run(t, w, a, mergeOut(all, w.Admit(1e9, request(2, 1e9, p2, nil))))
	k1 := keys.DeriveChain(testNS.ID(), bs, p1)
	// A third request needs 4 blocks; 2 are free, so the two least recently
	// released go: request 1's tail first, i.e. its blocks 2 and 1.
	run(t, w, a, mergeOut(all, w.Admit(2e9, request(3, 2e9, seqTokens(200, 3*bs+1), nil))))
	if !w.Cached(k1[0]) || w.Cached(k1[1]) || w.Cached(k1[2]) {
		t.Fatalf("cached after eviction: %v %v %v, want only block 0", w.Cached(k1[0]), w.Cached(k1[1]), w.Cached(k1[2]))
	}
}

func TestBlocksInUseAreNotEvictedAndRequestsWaitForSpace(t *testing.T) {
	w := newWorker(t, 6, 2)
	a := newAgent()
	big := request(1, 0, seqTokens(0, 4*bs), nil) // 4 blocks, pinned while running
	out := w.Admit(0, big)
	out.merge(w.Admit(0, request(2, 0, seqTokens(100, 3*bs), nil)))
	if len(out.Started) != 1 || len(w.queue) != 1 {
		t.Fatalf("started %d, queued %d; want the second to wait for space", len(out.Started), len(w.queue))
	}
	if l := w.Load(); l.Running != 1 || l.Queued != 1 || l.QueuedTokens != int64(4*bs+3*bs) {
		t.Fatalf("load %+v", l)
	}
	all := run(t, w, a, out)
	if len(all.Started) != 2 || all.Started[1].At != all.Finished[0].Done {
		t.Fatalf("second request did not start when the first finished: %+v", all)
	}
}

func TestConcurrentIdenticalPromptsShareBlocksWithoutDuplicateEvents(t *testing.T) {
	w := newWorker(t, 100, 2)
	a := newAgent()
	prompt := seqTokens(0, 3*bs+1)
	out := w.Admit(0, request(1, 0, prompt, nil))
	out.merge(w.Admit(0, request(2, 0, prompt, nil)))
	all := run(t, w, a, out)
	stored := 0
	for _, ev := range all.Events {
		if ev.Kind == agent.BlocksStored {
			stored += len(ev.BlockHashes)
		}
	}
	if stored != 3 || len(w.cached) != 3 || w.used != 3 {
		t.Fatalf("stored %d blocks, cached %d, used %d; want 3 each", stored, len(w.cached), w.used)
	}
}

func TestOversizedRequestIsRejected(t *testing.T) {
	w := newWorker(t, 2, 1)
	if out := w.Admit(0, request(1, 0, seqTokens(0, 3*bs), nil)); len(out.Started) != 0 || w.Rejected != 1 {
		t.Fatalf("out %+v rejected %d", out, w.Rejected)
	}
}

// The agent, fed only the worker's engine events, ends up with exactly the
// worker's cache: canonicalization through engine hashes and parents works.
func TestAgentResidentSetTracksTheWorkerCache(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 5))
	w := newWorker(t, 40, 3)
	a := newAgent()
	prompts := [][]uint32{seqTokens(0, 9), seqTokens(0, 17), seqTokens(50, 13), seqTokens(0, 30)}
	var out Output
	at := sm.Time(0)
	for i := range 200 {
		at = at.Add(time.Duration(r.IntN(3000)) * time.Microsecond)
		for {
			next, ok := w.NextTick()
			if !ok || next > at {
				break
			}
			o := w.Advance(next)
			for _, ev := range o.Events {
				a.OnEngineEvent(next, ev)
			}
		}
		p := prompts[r.IntN(len(prompts))]
		o := w.Admit(at, request(uint64(i), at, p, seqTokens(1000+i*10, r.IntN(9))))
		for _, ev := range o.Events {
			a.OnEngineEvent(at, ev)
		}
		out.merge(o)
		if err := w.Check(); err != nil {
			t.Fatal(err)
		}
	}
	run(t, w, a, Output{})
	got := map[keys.BlockKey]bool{}
	for k := range a.Resident() {
		got[k] = true
	}
	if !maps.Equal(got, w.CachedKeys()) {
		t.Fatalf("agent resident set has %d keys, worker cache %d", len(got), len(w.CachedKeys()))
	}
	if s := a.Stats(); s.UnknownParent != 0 || s.UnknownBlock != 0 || s.InvalidEvents != 0 {
		t.Fatalf("agent could not follow the worker's events: %+v", s)
	}
}

func TestEngineHashIsNotTheCanonicalKey(t *testing.T) {
	k := keys.DeriveChain(testNS.ID(), bs, seqTokens(0, bs))[0]
	if h := EngineHash(k); h == 0 || h == uint64(k[0]) || EngineHash(k) != h {
		t.Fatalf("engine hash %x", h)
	}
}

func TestEventsAreNumberedInOrder(t *testing.T) {
	w := newWorker(t, 100, 2)
	all := run(t, w, newAgent(), w.Admit(0, request(1, 0, seqTokens(0, 3*bs+1), seqTokens(500, bs))))
	for i, ev := range all.Events {
		if ev.Seq != uint64(i+1) {
			t.Fatalf("event %d has sequence number %d", i, ev.Seq)
		}
	}
	if len(all.Events) < 2 {
		t.Fatalf("only %d events", len(all.Events))
	}
}

func TestClearCacheKeepsOnlyBlocksInUse(t *testing.T) {
	w := newWorker(t, 100, 2)
	a := newAgent()
	all := run(t, w, a, w.Admit(0, request(1, 0, seqTokens(0, 3*bs+1), nil)))
	// Request 2 starts and holds its blocks; request 1's are idle.
	w.Admit(sm.Time(time.Second), request(2, sm.Time(time.Second), seqTokens(100, 2*bs+1), seqTokens(900, 4*bs)))
	out := w.ClearCache()
	if len(out.Events) != 1 || out.Events[0].Kind != agent.AllCleared || out.Events[0].Seq != all.Events[len(all.Events)-1].Seq+1 {
		t.Fatalf("clear reported %+v after %d events", out.Events, len(all.Events))
	}
	if k := keys.DeriveChain(testNS.ID(), bs, seqTokens(0, 3*bs+1)); w.Cached(k[0]) {
		t.Fatal("an idle block survived the clear")
	}
	if err := w.Check(); err != nil {
		t.Fatal(err)
	}
}
