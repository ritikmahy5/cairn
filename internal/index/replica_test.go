package index

import (
	"slices"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

func testConfig() Config {
	return Config{Shard: 0, MapEpoch: 1, ReorderWindow: 4, ReplayRetry: 10 * time.Millisecond, TombstoneGrace: time.Second}
}

func key(i byte) keys.BlockKey { return keys.BlockKey{i} }

func put(k keys.BlockKey, version uint64) sm.Mutation {
	return sm.Mutation{Key: k, OpVersion: version, Op: sm.OpPut}
}

func del(k keys.BlockKey, version uint64) sm.Mutation {
	return sm.Mutation{Key: k, OpVersion: version, Op: sm.OpDel}
}

func streamOf(w sm.WorkerID, epoch uint32) sm.StreamID {
	return sm.StreamID{Worker: w, WorkerEpoch: epoch, Shard: 0, MapEpoch: 1}
}

func batch(id sm.StreamID, first uint64, ms ...sm.Mutation) *sm.MutationBatch {
	return &sm.MutationBatch{Stream: id, FirstSeq: first, Mutations: ms}
}

func ackOf(t *testing.T, out []sm.Envelope) *sm.Ack {
	t.Helper()
	if len(out) != 1 {
		t.Fatalf("got %d envelopes, want one ack", len(out))
	}
	a, ok := out[0].Msg.(*sm.Ack)
	if !ok || out[0].To != "agent" {
		t.Fatalf("got %+v, want an ack to the agent", out[0])
	}
	return a
}

func permutations(n int) [][]int {
	if n == 1 {
		return [][]int{{0}}
	}
	var out [][]int
	for _, p := range permutations(n - 1) {
		for i := 0; i <= len(p); i++ {
			q := append(append(append([]int{}, p[:i]...), n-1), p[i:]...)
			out = append(out, q)
		}
	}
	return out
}

// The apply rule must give the same result for every order in which the
// facts about one entry arrive.
func TestApplyRuleIsOrderIndependent(t *testing.T) {
	type fact struct {
		epoch uint32
		m     sm.Mutation
	}
	k := key(1)
	for name, tc := range map[string]struct {
		facts     []fact
		wantLive  bool
		wantEpoch uint32
		wantVer   uint64
	}{
		"put then delete": {
			facts:    []fact{{1, put(k, 1)}, {1, del(k, 2)}},
			wantLive: false, wantEpoch: 1, wantVer: 2,
		},
		"put, delete, put again": {
			facts:    []fact{{1, put(k, 1)}, {1, del(k, 2)}, {1, put(k, 3)}},
			wantLive: true, wantEpoch: 1, wantVer: 3,
		},
		"newer epoch beats a higher op version": {
			facts:    []fact{{1, put(k, 5)}, {1, del(k, 6)}, {2, put(k, 1)}},
			wantLive: true, wantEpoch: 2, wantVer: 1,
		},
		"delete in the newer epoch wins": {
			facts:    []fact{{1, put(k, 9)}, {2, put(k, 1)}, {2, del(k, 2)}},
			wantLive: false, wantEpoch: 2, wantVer: 2,
		},
	} {
		for _, order := range permutations(len(tc.facts)) {
			r := NewReplica(testConfig())
			for _, i := range order {
				f := tc.facts[i]
				if slot := r.slotOf(7); f.epoch > r.epochs[slot] {
					r.epochs[slot] = f.epoch
				}
				r.apply(0, 7, f.epoch, &f.m)
			}
			exists, _, epoch, ver := r.Entry(k, 7)
			live := len(r.LongestPrefix([]keys.BlockKey{k})) == 1
			if !exists || live != tc.wantLive || epoch != tc.wantEpoch || ver != tc.wantVer {
				t.Errorf("%s, order %v: exists %v live %v epoch %d version %d; want live %v epoch %d version %d",
					name, order, exists, live, epoch, ver, tc.wantLive, tc.wantEpoch, tc.wantVer)
			}
		}
	}
}

func TestStreamIsAppliedInOrderDespiteGapsDuplicatesAndOverlaps(t *testing.T) {
	r := NewReplica(testConfig())
	id := streamOf(1, 1)
	puts := func(from, to int) []sm.Mutation {
		var ms []sm.Mutation
		for i := from; i <= to; i++ {
			ms = append(ms, put(key(byte(i)), uint64(i)))
		}
		return ms
	}

	if a := ackOf(t, r.Handle(0, "agent", batch(id, 1, puts(1, 3)...))); a.Watermark != 3 || a.NeedsReplay {
		t.Fatalf("after 1-3: %+v", a)
	}
	// 7-9 arrives early: held, and the agent is asked to resend from 4.
	a := ackOf(t, r.Handle(1, "agent", batch(id, 7, puts(7, 9)...)))
	if a.Watermark != 3 || !a.NeedsReplay || a.ReplayFrom != 4 {
		t.Fatalf("after early 7-9: %+v", a)
	}
	if exists, _, _, _ := r.Entry(key(7), 1); exists {
		t.Fatal("an early batch was applied before the gap was filled")
	}
	// 4-6 fills the gap; the held batch is applied after it.
	if a := ackOf(t, r.Handle(2, "agent", batch(id, 4, puts(4, 6)...))); a.Watermark != 9 || a.NeedsReplay {
		t.Fatalf("after 4-6: %+v", a)
	}
	// A duplicate changes nothing; an overlapping batch applies only its new part.
	if a := ackOf(t, r.Handle(3, "agent", batch(id, 1, puts(1, 3)...))); a.Watermark != 9 {
		t.Fatalf("after duplicate: %+v", a)
	}
	if a := ackOf(t, r.Handle(4, "agent", batch(id, 8, puts(8, 12)...))); a.Watermark != 12 {
		t.Fatalf("after overlap 8-12: %+v", a)
	}
	st, _ := r.Stream(id)
	stats := r.Stats()
	if st.Applied != 12 || st.Watermark != 12 || st.Held != 0 || stats.OutOfOrder != 0 || stats.Duplicates != 1 {
		t.Fatalf("stream %+v stats %+v", st, stats)
	}
	if got := len(r.LiveKeys(1)); got != 12 {
		t.Fatalf("%d live keys, want 12", got)
	}
}

func TestReorderWindowIsBounded(t *testing.T) {
	r := NewReplica(testConfig()) // window of 4
	id := streamOf(1, 1)
	for first := uint64(2); first <= 7; first++ {
		r.Handle(0, "agent", batch(id, first, put(key(byte(first)), first)))
	}
	if st, _ := r.Stream(id); st.Held != 4 || r.Stats().EarlyDropped != 2 {
		t.Fatalf("held %d dropped %d, want 4 and 2", st.Held, r.Stats().EarlyDropped)
	}
}

func TestReplayRequestsAreRateLimitedAndRepeatedByTick(t *testing.T) {
	r := NewReplica(testConfig()) // replay retry 10 ms
	id := streamOf(1, 1)
	ms := sm.Time(time.Millisecond)
	if a := ackOf(t, r.Handle(0, "agent", batch(id, 5, put(key(5), 5)))); !a.NeedsReplay {
		t.Fatal("first early batch did not ask for a replay")
	}
	if a := ackOf(t, r.Handle(2*ms, "agent", batch(id, 6, put(key(6), 6)))); a.NeedsReplay {
		t.Fatal("asked again within the retry interval")
	}
	next, ok := r.NextTick()
	if !ok || next != 10*ms {
		t.Fatalf("NextTick = %v, %v; want 10ms", next, ok)
	}
	out := r.Tick(10 * ms)
	if a := ackOf(t, out); !a.NeedsReplay || a.ReplayFrom != 1 {
		t.Fatalf("Tick did not repeat the replay request: %+v", a)
	}
}

func TestEpochsFenceOffOldIncarnations(t *testing.T) {
	r := NewReplica(testConfig())
	old, cur := streamOf(1, 1), streamOf(1, 2)
	r.Handle(0, "agent", batch(old, 1, put(key(1), 1), put(key(2), 2)))
	if len(r.LongestPrefix([]keys.BlockKey{key(1), key(2)})) != 1 {
		t.Fatal("epoch-1 entries not visible")
	}
	// The worker restarts: a batch of the new incarnation hides the old entries.
	r.Handle(1, "agent", batch(cur, 1, put(key(3), 1)))
	if m := r.LongestPrefix([]keys.BlockKey{key(1)}); len(m) != 0 {
		t.Fatalf("entries of a replaced incarnation still match: %+v", m)
	}
	if m := r.LongestPrefix([]keys.BlockKey{key(3)}); len(m) != 1 || m[0].WorkerEpoch != 2 {
		t.Fatalf("new incarnation's entry: %+v", m)
	}
	// A late batch of the old incarnation is ignored.
	if out := r.Handle(2, "agent", batch(old, 3, put(key(4), 3))); out != nil || r.Stats().StaleEpochBatches != 1 {
		t.Fatalf("stale batch: out %v stats %+v", out, r.Stats())
	}
	// Touching a key removes its dead entries.
	r.Handle(3, "agent", batch(cur, 2, put(key(1), 2)))
	if _, n := r.Size(); n != 3 {
		t.Fatalf("%d entries after cleanup, want 3 (keys 1, 3 of epoch 2 and key 2 of epoch 1)", n)
	}
}

func TestBatchesForAnotherShardOrMapEpochAreRejected(t *testing.T) {
	r := NewReplica(testConfig())
	for _, id := range []sm.StreamID{{Worker: 1, WorkerEpoch: 1, Shard: 1, MapEpoch: 1}, {Worker: 1, WorkerEpoch: 1, Shard: 0, MapEpoch: 2}} {
		if out := r.Handle(0, "agent", batch(id, 1, put(key(1), 1))); out != nil {
			t.Fatalf("batch for %+v was answered", id)
		}
	}
	if r.Stats().WrongShardOrEpoch != 2 || len(r.LiveKeys(1)) != 0 {
		t.Fatalf("stats %+v", r.Stats())
	}
}

func TestTombstonesAreCollectedAfterTheGracePeriod(t *testing.T) {
	r := NewReplica(testConfig()) // grace 1 s
	id := streamOf(1, 1)
	r.Handle(0, "agent", batch(id, 1, put(key(1), 1), del(key(1), 2), del(key(2), 3)))
	if _, n := r.Size(); n != 2 {
		t.Fatalf("%d entries, want 2 tombstones", n)
	}
	next, ok := r.NextTick()
	if !ok || next != sm.Time(time.Second) {
		t.Fatalf("NextTick %v %v", next, ok)
	}
	r.Tick(sm.Time(time.Second) - 1)
	if _, n := r.Size(); n != 2 {
		t.Fatal("tombstones collected before the grace period")
	}
	r.Tick(sm.Time(time.Second))
	if k, n := r.Size(); k != 0 || n != 0 || r.Stats().TombstonesCollected != 2 {
		t.Fatalf("after grace: %d keys %d entries, stats %+v", k, n, r.Stats())
	}
	if _, ok := r.NextTick(); ok {
		t.Fatal("NextTick still reports work")
	}
}

// A put that revives a key after its delete must survive the delete's
// tombstone being collected.
func TestCollectionOnlyRemovesTheTombstoneItWasScheduledFor(t *testing.T) {
	r := NewReplica(testConfig())
	id := streamOf(1, 1)
	r.Handle(0, "agent", batch(id, 1, put(key(1), 1), del(key(1), 2), put(key(1), 3)))
	r.Tick(sm.Time(2 * time.Second))
	if m := r.LongestPrefix([]keys.BlockKey{key(1)}); len(m) != 1 {
		t.Fatal("collecting a stale tombstone removed a live entry")
	}
}

func TestLongestPrefixCountsLeadingLiveKeysPerWorker(t *testing.T) {
	r := NewReplica(testConfig())
	chain := []keys.BlockKey{key(1), key(2), key(3), key(4)}
	r.Handle(0, "agent", batch(streamOf(1, 1), 1, put(chain[0], 1), put(chain[1], 2), put(chain[2], 3), put(chain[3], 4)))
	r.Handle(0, "agent", batch(streamOf(2, 1), 1, put(chain[0], 1), put(chain[1], 2), put(chain[3], 3)))
	r.Handle(0, "agent", batch(streamOf(3, 1), 1, put(chain[1], 1), put(chain[2], 2)))
	r.Handle(0, "agent", batch(streamOf(4, 1), 1, put(chain[0], 1), del(chain[0], 2)))
	got := r.LongestPrefix(chain)
	want := []sm.WorkerMatch{{Worker: 1, WorkerEpoch: 1, Matched: 4}, {Worker: 2, WorkerEpoch: 1, Matched: 2}}
	if !slices.Equal(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	out := r.Handle(5, "router", &sm.LookupRequest{ID: 99, Keys: chain, MapEpoch: 1})
	resp, ok := out[0].Msg.(*sm.LookupResponse)
	if len(out) != 1 || out[0].To != "router" || !ok || resp.ID != 99 || resp.ServedMapEpoch != 1 || !slices.Equal(resp.Matches, want) {
		t.Fatalf("lookup response %+v", out)
	}
}

func TestInvalidOpsAreCountedNotApplied(t *testing.T) {
	r := NewReplica(testConfig())
	r.Handle(0, "agent", batch(streamOf(1, 1), 1, sm.Mutation{Key: key(1), OpVersion: 1}))
	if r.Stats().InvalidMutations != 1 || len(r.LiveKeys(1)) != 0 {
		t.Fatalf("stats %+v", r.Stats())
	}
}

func TestLookupsUnderAnotherShardMapGetNoMatches(t *testing.T) {
	r := NewReplica(testConfig())
	r.Handle(0, "agent", batch(streamOf(1, 1), 1, put(key(1), 1)))
	resp := r.Handle(1, "router", &sm.LookupRequest{ID: 1, Keys: []keys.BlockKey{key(1)}, MapEpoch: 2})[0].Msg.(*sm.LookupResponse)
	if len(resp.Matches) != 0 || resp.ServedMapEpoch != 1 {
		t.Fatalf("response %+v", resp)
	}
}

// A gap nobody answers is asked about less and less often: each replay
// request that moved nothing doubles the wait (from ReplayRetry, 10 ms
// here), and progress starts it over.
func TestUnansweredReplayRequestsBackOff(t *testing.T) {
	r := NewReplica(testConfig())
	ms := sm.Time(time.Millisecond)
	b := func(seq uint64, k byte) *sm.MutationBatch {
		return &sm.MutationBatch{Stream: streamOf(1, 1), FirstSeq: seq, Mutations: []sm.Mutation{put(key(k), seq)}}
	}
	var asks []sm.Time
	ask := func(now sm.Time, out []sm.Envelope) {
		for _, e := range out {
			if a, ok := e.Msg.(*sm.Ack); ok && a.NeedsReplay {
				asks = append(asks, now)
			}
		}
	}
	ask(0, r.Handle(0, "agent-1", b(2, 2))) // seq 1 missing
	for now := sm.Time(0); now <= 400*ms; now += ms {
		ask(now, r.Tick(now))
	}
	if want := []sm.Time{0, 10 * ms, 30 * ms, 70 * ms, 150 * ms, 310 * ms}; !slices.Equal(asks, want) {
		t.Fatalf("replay requests at %v, want %v", asks, want)
	}
	// The gap is filled; a new one is asked about at the base rate again.
	r.Handle(401*ms, "agent-1", b(1, 1))
	asks = nil
	ask(402*ms, r.Handle(402*ms, "agent-1", b(4, 4)))
	for now := 403 * ms; now <= 430*ms; now += ms {
		ask(now, r.Tick(now))
	}
	if want := []sm.Time{402 * ms, 412 * ms}; !slices.Equal(asks, want) {
		t.Fatalf("after progress: replay requests at %v, want %v", asks, want)
	}
}
