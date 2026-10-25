package agent

import (
	"slices"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/digest"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

var ns = keys.Namespace{ModelID: "sim-8b", ModelRevision: "v0", KVLayout: "bf16", BlockSize: 4}

func testConfig() Config {
	return Config{
		Worker: 7, WorkerEpoch: 1, Namespace: ns, SegmentLen: 2,
		Map:      shardmap.Single(1, "r0", "r1"),
		Routers:  []sm.NodeID{"router"},
		MaxBatch: 3, BatchDelay: 5 * time.Millisecond, ReplayBuffer: 8, RetransmitAfter: 20 * time.Millisecond,
	}
}

const ms = sm.Time(time.Millisecond)

func tokens(start, n int) []uint32 {
	t := make([]uint32, n)
	for i := range t {
		t[i] = uint32(start + i)
	}
	return t
}

func stored(hashes []uint64, parent uint64, hasParent bool, toks []uint32) EngineEvent {
	return EngineEvent{Kind: BlocksStored, BlockHashes: hashes, ParentHash: parent, HasParent: hasParent, TokenIDs: toks, BlockSize: 4}
}

// batches returns the batches in out, failing unless each was sent to every
// replica.
func batches(t *testing.T, out []sm.Envelope) []*sm.MutationBatch {
	t.Helper()
	var bs []*sm.MutationBatch
	for i := 0; i < len(out); i += 2 {
		if i+1 >= len(out) || out[i].To != "r0" || out[i+1].To != "r1" || out[i].Msg != out[i+1].Msg {
			t.Fatalf("batch not sent to both replicas: %+v", out)
		}
		bs = append(bs, out[i].Msg.(*sm.MutationBatch))
	}
	return bs
}

func TestCanonicalKeysAreDerivedFromTokensAcrossEvents(t *testing.T) {
	cfg := testConfig()
	cfg.BatchDelay = 0 // every mutation flushes, which makes the stream easy to read
	a := New(cfg)
	toks := tokens(100, 16) // four blocks
	want := keys.DeriveChain(ns.ID(), 4, toks)

	// The engine reports the first two blocks, then the next two with the
	// second block's engine hash as parent. Engine hashes are arbitrary.
	out := a.OnEngineEvent(0, stored([]uint64{901, 902}, 0, false, toks[:8]))
	out = append(out, a.OnEngineEvent(1, stored([]uint64{903, 904}, 902, true, toks[8:]))...)
	var got []keys.BlockKey
	var depths []uint32
	for _, b := range batches(t, out) {
		for _, m := range b.Mutations {
			if m.Op != sm.OpPut || m.Namespace != ns.ID() {
				t.Fatalf("mutation %+v", m)
			}
			got, depths = append(got, m.Key), append(depths, m.Depth)
		}
	}
	if !slices.Equal(got, want) || !slices.Equal(depths, []uint32{0, 1, 2, 3}) {
		t.Fatalf("keys %v depths %v, want %v and 0..3", got, depths, want)
	}
	// Segments of two blocks: blocks 0-1 start at key 0, blocks 2-3 at key 2.
	for h, head := range map[uint64]keys.BlockKey{901: want[0], 902: want[0], 903: want[2], 904: want[2]} {
		if a.blocks[h].head != head {
			t.Errorf("block %d has segment head %s, want %s", h, a.blocks[h].head, head)
		}
	}
	if len(a.Resident()) != 4 {
		t.Fatalf("resident %d, want 4", len(a.Resident()))
	}
}

func TestEventsThatCannotBeCanonicalizedAreCounted(t *testing.T) {
	a := New(testConfig())
	if out := a.OnEngineEvent(0, stored([]uint64{1}, 555, true, tokens(0, 4))); out != nil || a.Stats().UnknownParent != 1 {
		t.Fatalf("unknown parent: out %v stats %+v", out, a.Stats())
	}
	if out := a.OnEngineEvent(0, stored([]uint64{1, 2}, 0, false, tokens(0, 4))); out != nil || a.Stats().InvalidEvents != 1 {
		t.Fatalf("short tokens: out %v stats %+v", out, a.Stats())
	}
	a.OnEngineEvent(0, EngineEvent{Kind: BlocksRemoved, BlockHashes: []uint64{42}})
	if a.Stats().UnknownBlock != 1 || len(a.Resident()) != 0 {
		t.Fatalf("unknown removal: stats %+v", a.Stats())
	}
}

// announced returns a new agent whose first tick, which announces its
// incarnation to the replicas, has run.
func announced(cfg Config) *Agent {
	a := New(cfg)
	a.Tick(0)
	return a
}

func TestMutationsAreBatchedBySizeAndDelay(t *testing.T) {
	a := announced(testConfig()) // max 3, delay 5 ms
	if out := a.OnEngineEvent(0, stored([]uint64{1, 2}, 0, false, tokens(0, 8))); out != nil {
		t.Fatalf("flushed early: %+v", out)
	}
	if next, ok := a.NextTick(); !ok || next != 5*ms {
		t.Fatalf("NextTick %v %v, want 5ms", next, ok)
	}
	b := batches(t, a.Tick(5*ms))
	if len(b) != 1 || b[0].FirstSeq != 1 || len(b[0].Mutations) != 2 {
		t.Fatalf("delay flush %+v", b)
	}
	// Three more mutations fill a batch at once.
	b = batches(t, a.OnEngineEvent(6*ms, stored([]uint64{3, 4, 5}, 2, true, tokens(8, 12))))
	if len(b) != 1 || b[0].FirstSeq != 3 || len(b[0].Mutations) != 3 {
		t.Fatalf("size flush %+v", b)
	}
	versions := []uint64{}
	for _, m := range b[0].Mutations {
		versions = append(versions, m.OpVersion)
	}
	if !slices.Equal(versions, []uint64{3, 4, 5}) {
		t.Fatalf("op versions %v", versions)
	}
	// Removing a block produces a delete with the next op version.
	a.OnEngineEvent(7*ms, EngineEvent{Kind: BlocksRemoved, BlockHashes: []uint64{5}})
	b = batches(t, a.Tick(12*ms))
	if m := b[0].Mutations[0]; m.Op != sm.OpDel || m.OpVersion != 6 || b[0].FirstSeq != 6 {
		t.Fatalf("delete %+v in batch %+v", m, b[0])
	}
}

func ack(shard uint32, watermark uint64) *sm.Ack {
	return &sm.Ack{Stream: sm.StreamID{Worker: 7, WorkerEpoch: 1, Shard: shard, MapEpoch: 1}, Watermark: watermark}
}

func TestReplayBufferKeepsBatchesUntilEveryReplicaAcks(t *testing.T) {
	cfg := testConfig()
	cfg.MaxBatch = 1
	a := New(cfg)
	for i := range uint64(3) {
		a.OnEngineEvent(0, stored([]uint64{10 + i}, 0, false, tokens(int(i)*4, 4)))
	}
	st := a.views[0].streams[0]
	a.Handle(1, "r0", ack(0, 3))
	if len(st.buffer) != 3 {
		t.Fatalf("trimmed before r1 acked: %d left", len(st.buffer))
	}
	a.Handle(1, "r1", ack(0, 2))
	if len(st.buffer) != 1 || st.buffer[0].FirstSeq != 3 {
		t.Fatalf("after both acks: %d left", len(st.buffer))
	}
}

func TestGapsAreReplayedAndSilenceIsRetransmitted(t *testing.T) {
	cfg := testConfig()
	cfg.MaxBatch = 1
	a := announced(cfg)
	for i := range uint64(4) {
		a.OnEngineEvent(0, stored([]uint64{10 + i}, 0, false, tokens(int(i)*4, 4)))
	}
	// r0 lost batch 2: it asks for a replay from 2 and gets 2, 3 and 4.
	replay := &sm.Ack{Stream: ack(0, 1).Stream, Watermark: 1, NeedsReplay: true, ReplayFrom: 2}
	out := a.Handle(1*ms, "r0", replay)
	var seqs []uint64
	for _, e := range out {
		if e.To != "r0" {
			t.Fatalf("replay sent to %s", e.To)
		}
		seqs = append(seqs, e.Msg.(*sm.MutationBatch).FirstSeq)
	}
	if !slices.Equal(seqs, []uint64{2, 3, 4}) {
		t.Fatalf("replayed %v, want 2 3 4", seqs)
	}
	// r1 never acknowledged: after RetransmitAfter it is probed with the
	// newest batch, which it would answer with a replay request.
	if next, ok := a.NextTick(); !ok || next != 20*ms {
		t.Fatalf("NextTick %v %v, want 20ms", next, ok)
	}
	out = a.Tick(20 * ms)
	if got := sentTo(out, "r1"); !slices.Equal(got, []uint64{4}) || a.Stats().Retransmits != 1 {
		t.Fatalf("sent %v to r1, want a probe of batch 4; stats %+v", got, a.Stats())
	}
	// Once everyone has acknowledged, nothing is pending.
	a.Handle(21*ms, "r0", ack(0, 4))
	a.Handle(21*ms, "r1", ack(0, 4))
	if _, ok := a.NextTick(); ok || len(a.views[0].streams[0].buffer) != 0 {
		t.Fatal("work remains after full acknowledgement")
	}
}

func TestAcksFromOtherIncarnationsAreIgnored(t *testing.T) {
	a := New(testConfig())
	old := &sm.Ack{Stream: sm.StreamID{Worker: 7, WorkerEpoch: 0, Shard: 0, MapEpoch: 1}, Watermark: 99}
	if out := a.Handle(0, "r0", old); out != nil || a.Stats().StaleAcks != 1 || a.views[0].streams[0].replicas["r0"].acked != 0 {
		t.Fatalf("stale ack applied: stats %+v", a.Stats())
	}
	if out := a.Handle(0, "stranger", ack(0, 1)); out != nil || a.Stats().StaleAcks != 2 {
		t.Fatal("ack from an unknown replica applied")
	}
}

func TestReplayBufferOverflowIsCounted(t *testing.T) {
	cfg := testConfig()
	cfg.MaxBatch, cfg.ReplayBuffer = 1, 2
	a := New(cfg)
	for i := range uint64(3) {
		a.OnEngineEvent(0, stored([]uint64{10 + i}, 0, false, tokens(int(i)*4, 4)))
	}
	if a.Stats().BufferOverflow != 1 || len(a.views[0].streams[0].buffer) != 2 {
		t.Fatalf("stats %+v", a.Stats())
	}
	out := a.Handle(0, "r0", &sm.Ack{Stream: ack(0, 0).Stream, NeedsReplay: true, ReplayFrom: 1})
	if a.Stats().ReplayOutOfRange != 1 || len(out) != 2 {
		t.Fatalf("out-of-range replay: %d resent, stats %+v", len(out), a.Stats())
	}
}

// Clearing the cache starts a new incarnation instead of deleting block
// by block: the new epoch is announced to every replica and the lease is
// renewed under it.
func TestClearingTheCacheStartsANewIncarnation(t *testing.T) {
	cfg := testConfig()
	cfg.BatchDelay, cfg.Registry, cfg.RenewEvery = 0, "registry", time.Second
	a := New(cfg)
	a.Tick(0)
	a.OnEngineEvent(0, stored([]uint64{1, 2}, 0, false, tokens(0, 8)))
	if out := a.OnEngineEvent(1, EngineEvent{Kind: AllCleared}); len(out) != 0 {
		t.Fatalf("clearing sent %d messages, want none until the next tick", len(out))
	}
	if a.WorkerEpoch() != 2 || len(a.Resident()) != 0 || a.Stats().EpochBumps != 1 {
		t.Fatalf("epoch %d, %d resident, stats %+v", a.WorkerEpoch(), len(a.Resident()), a.Stats())
	}
	if next, _ := a.NextTick(); next > 1 {
		t.Fatalf("next tick at %v, want the announcement at once", next)
	}
	var offers, renewals int
	for _, e := range a.Tick(1) {
		switch m := e.Msg.(type) {
		case *sm.DigestOffer:
			offers++
			if m.Stream.WorkerEpoch != 2 || *m.Buckets != (digest.Digest{}) || m.HighSeq != 0 {
				t.Fatalf("announcement %+v", m)
			}
		case *sm.LeaseRenew:
			renewals++
			if m.Incarnation != 2 {
				t.Fatalf("lease renewed for incarnation %d", m.Incarnation)
			}
		}
	}
	if offers != 2 || renewals != 1 {
		t.Fatalf("%d announcements and %d renewals, want one per replica and one", offers, renewals)
	}
	// Acks of the old incarnation no longer count.
	if a.Handle(2, "r0", ack(0, 2)); a.Stats().StaleAcks != 1 {
		t.Fatal("an ack for the old incarnation was taken")
	}
}

// A gap in the engine's event numbers means the resident set can no longer
// be trusted: the agent starts over cold.
func TestMissedEngineEventsStartANewIncarnation(t *testing.T) {
	a := New(testConfig())
	ev := stored([]uint64{1}, 0, false, tokens(0, 4))
	ev.Seq = 1
	a.OnEngineEvent(0, ev)
	ev = stored([]uint64{2}, 1, true, tokens(4, 4))
	ev.Seq = 2
	a.OnEngineEvent(0, ev)
	if a.WorkerEpoch() != 1 || len(a.Resident()) != 2 {
		t.Fatalf("in-order events: epoch %d, %d resident", a.WorkerEpoch(), len(a.Resident()))
	}
	// Event 3 was lost; event 4 continues a chain the agent may not know.
	ev = stored([]uint64{4}, 3, true, tokens(8, 4))
	ev.Seq = 4
	a.OnEngineEvent(0, ev)
	if a.WorkerEpoch() != 2 || len(a.Resident()) != 0 || a.Stats().EventGaps != 1 || a.Stats().UnknownParent != 1 {
		t.Fatalf("after a gap: epoch %d, %d resident, stats %+v", a.WorkerEpoch(), len(a.Resident()), a.Stats())
	}
	// Events without numbers never look like gaps.
	b := New(testConfig())
	b.OnEngineEvent(0, stored([]uint64{1}, 0, false, tokens(0, 4)))
	b.OnEngineEvent(0, stored([]uint64{2}, 0, false, tokens(4, 4)))
	if b.WorkerEpoch() != 1 {
		t.Fatal("unnumbered events bumped the epoch")
	}
}

func TestLoadSamplesGoToEveryRouter(t *testing.T) {
	a := New(testConfig())
	out := a.ReportLoad(3*ms, Load{QueuedTokens: 1200, Running: 2, Queued: 1, Used: 50})
	if len(out) != 1 || out[0].To != "router" {
		t.Fatalf("%+v", out)
	}
	s := out[0].Msg.(*sm.LoadSample)
	if s.Worker != 7 || s.At != 3*ms || s.QueuedTokens != 1200 || s.Running != 2 || s.KVUsedBlocks != 50 {
		t.Fatalf("%+v", s)
	}
}

func TestConfigValidation(t *testing.T) {
	for name, mutate := range map[string]func(*Config){
		"segment": func(c *Config) { c.SegmentLen = 0 },
		"map":     func(c *Config) { c.Map = nil },
		"batch":   func(c *Config) { c.MaxBatch = 0 },
		"ns":      func(c *Config) { c.Namespace.BlockSize = 0 },
	} {
		c := testConfig()
		mutate(&c)
		if c.Validate() == nil {
			t.Errorf("%s: invalid config accepted", name)
		}
	}
}

func TestAgentRenewsItsWorkersLease(t *testing.T) {
	cfg := testConfig()
	cfg.Registry, cfg.RenewEvery = "registry", 10*time.Millisecond
	a := New(cfg)
	if next, ok := a.NextTick(); !ok || next != 0 {
		t.Fatalf("first renewal not due at once: %v %v", next, ok)
	}
	// The first tick renews the lease and announces the incarnation to the
	// two replicas.
	out := a.Tick(0)
	if len(out) != 3 || out[0].To != "registry" {
		t.Fatalf("out %+v", out)
	}
	if r := out[0].Msg.(*sm.LeaseRenew); r.Worker != 7 || r.Incarnation != 1 {
		t.Fatalf("renewal %+v", r)
	}
	if next, _ := a.NextTick(); next != 10*ms {
		t.Fatalf("next renewal at %v, want 10ms", next)
	}
	if out := a.Tick(5 * ms); len(out) != 0 {
		t.Fatal("renewed early")
	}
}

func TestBacklogCountsWhatNoReplicaHasConfirmed(t *testing.T) {
	cfg := testConfig()
	cfg.MaxBatch = 2
	a := New(cfg)
	// Five single-block chains: two batches of two are sent, one mutation waits.
	for i := range uint64(5) {
		a.OnEngineEvent(0, stored([]uint64{10 + i}, 0, false, tokens(int(i)*4, 4)))
	}
	if p, u := a.Backlog(); p != 1 || u != 4 {
		t.Fatalf("backlog %d pending, %d unacked; want 1 and 4", p, u)
	}
	// Only fully acknowledged mutations leave the backlog: r1 lags.
	a.Handle(1, "r0", ack(0, 4))
	a.Handle(1, "r1", ack(0, 2))
	if p, u := a.Backlog(); p != 1 || u != 2 {
		t.Fatalf("after acks: %d pending, %d unacked; want 1 and 2", p, u)
	}
}

// The agent's digest of each shard always equals a digest computed from
// scratch over its resident keys, whatever events it has seen.
func TestDigestsFollowTheResidentSet(t *testing.T) {
	a := New(testConfig())
	a.OnEngineEvent(0, stored([]uint64{1, 2, 3}, 0, false, tokens(0, 12)))
	a.OnEngineEvent(0, stored([]uint64{4}, 3, true, tokens(100, 4)))
	a.OnEngineEvent(0, EngineEvent{Kind: BlocksRemoved, BlockHashes: []uint64{2}})
	tiered := stored([]uint64{4}, 3, true, tokens(100, 4))
	tiered.Tier = 1 // the same block moved to another tier
	a.OnEngineEvent(0, tiered)
	var want digest.Digest
	for k, tier := range a.Resident() {
		want.Add(k, tier)
	}
	if *a.views[0].digests[0] != want {
		t.Fatal("kept digest differs from the resident set")
	}
	a.OnEngineEvent(0, EngineEvent{Kind: AllCleared})
	if *a.views[0].digests[0] != (digest.Digest{}) {
		t.Fatal("digest not empty after the cache was cleared")
	}
}

func TestSnapshotHoldsTheResidentKeysOfTheRequestedBuckets(t *testing.T) {
	a := New(testConfig())
	a.OnEngineEvent(0, stored([]uint64{1, 2, 3, 4, 5, 6}, 0, false, tokens(0, 24)))
	res := a.Resident()
	var some keys.BlockKey
	for k := range res {
		some = k
		break
	}
	b := uint32(digest.Bucket(some))
	out := a.Handle(1, "r0", &sm.SnapshotRequest{Stream: a.streamID(a.views[0].streams[0]), HighSeq: 2, Buckets: []uint32{b}})
	s := out[0].Msg.(*sm.Snapshot)
	want := 0
	for k := range res {
		if uint32(digest.Bucket(k)) == b {
			want++
		}
	}
	if out[0].To != "r0" || len(s.Mutations) != want || s.HighSeq != 2 || s.OpVersion != 6 {
		t.Fatalf("snapshot %+v, want %d keys of bucket %d at op version 6", s, want, b)
	}
	for _, m := range s.Mutations {
		if uint32(digest.Bucket(m.Key)) != b || m.Op != sm.OpPut {
			t.Fatalf("snapshot mutation %+v", m)
		}
	}
	// A request about another incarnation's stream is not answered.
	old := a.streamID(a.views[0].streams[0])
	old.WorkerEpoch--
	if out := a.Handle(1, "r0", &sm.SnapshotRequest{Stream: old, Buckets: []uint32{b}}); out != nil {
		t.Fatalf("answered a stale request: %+v", out)
	}
}

func TestReplayPastTheBufferTriggersADigestOffer(t *testing.T) {
	cfg := testConfig()
	cfg.MaxBatch, cfg.ReplayBuffer, cfg.AntiEntropyEvery = 1, 2, time.Minute
	a := New(cfg)
	for i := range uint64(4) {
		a.OnEngineEvent(0, stored([]uint64{10 + i}, 0, false, tokens(int(i)*4, 4)))
	}
	// Batches 1 and 2 have left the two-batch buffer.
	out := a.Handle(1, "r0", &sm.Ack{Stream: a.streamID(a.views[0].streams[0]), Watermark: 0, NeedsReplay: true, ReplayFrom: 1})
	var offers, resent int
	for _, e := range out {
		switch m := e.Msg.(type) {
		case *sm.DigestOffer:
			offers++
			if e.To != "r0" || m.HighSeq != 4 {
				t.Fatalf("offer %+v to %s", m, e.To)
			}
		case *sm.MutationBatch:
			resent++
		}
	}
	if offers != 1 || resent != 2 || a.Stats().ReplayOutOfRange != 1 {
		t.Fatalf("%d offers, %d batches resent, %d out of range", offers, resent, a.Stats().ReplayOutOfRange)
	}
}

func TestDigestsAreOfferedPeriodicallyToEveryReplica(t *testing.T) {
	cfg := testConfig()
	cfg.AntiEntropyEvery = 30 * time.Second
	a := New(cfg)
	count := func(out []sm.Envelope) int {
		n := 0
		for _, e := range out {
			if _, ok := e.Msg.(*sm.DigestOffer); ok {
				n++
			}
		}
		return n
	}
	if n := count(a.Tick(0)); n != 2 {
		t.Fatalf("first tick offered %d digests, want one per replica (2)", n)
	}
	if n := count(a.Tick(ms * 1000)); n != 0 {
		t.Fatalf("offered again after 1 s: %d", n)
	}
	if next, _ := a.NextTick(); next != sm.Time(30*time.Second) {
		t.Fatalf("next tick at %v, want 30 s", next)
	}
	if n := count(a.Tick(sm.Time(30 * time.Second))); n != 2 {
		t.Fatalf("offered %d after 30 s", n)
	}
}

// An offer's digest must describe exactly the mutations up to its HighSeq:
// one that also counted still-pending mutations would differ from a replica
// that has applied everything sent, which would then ask for a snapshot it
// does not need.
func TestOffersFollowTheMutationsTheyDescribe(t *testing.T) {
	cfg := testConfig()
	cfg.MaxBatch, cfg.BatchDelay, cfg.AntiEntropyEvery = 100, time.Second, 30*time.Second
	a := New(cfg)
	a.Tick(0) // the first periodic offer, with nothing resident
	a.OnEngineEvent(sm.Time(30*time.Second)-ms, stored([]uint64{1, 2, 3}, 0, false, tokens(0, 12)))
	// The batch delay has not passed, but the offer is due.
	out := a.Tick(sm.Time(30 * time.Second))
	var sent digest.Digest
	var high uint64
	offers := 0
	for _, e := range out {
		switch m := e.Msg.(type) {
		case *sm.MutationBatch:
			if offers > 0 {
				t.Fatalf("a batch was sent after the offer that counts it: %+v", out)
			}
			if e.To == "r0" {
				for _, mu := range m.Mutations {
					sent.Add(mu.Key, mu.Tier)
				}
				high = m.FirstSeq + uint64(len(m.Mutations)) - 1
			}
		case *sm.DigestOffer:
			offers++
			if m.HighSeq != high || *m.Buckets != sent {
				t.Fatalf("offer to %s: high %d, want %d; digest matches the sent mutations: %v", e.To, m.HighSeq, high, *m.Buckets == sent)
			}
		}
	}
	if offers != 2 || high != 3 {
		t.Fatalf("%d offers, sent through %d; want 2 offers after a 3-mutation batch", offers, high)
	}
}

func TestFollowingANewMapWritesToBothAndOffersTheResidentSet(t *testing.T) {
	cfg := testConfig()
	cfg.BatchDelay = 0
	a := announced(cfg)
	a.OnEngineEvent(0, stored([]uint64{1, 2, 3, 4, 5, 6, 7, 8}, 0, false, tokens(0, 32)))
	m2, err := shardmap.New(2, []shardmap.Shard{{ID: 0, Replicas: []sm.NodeID{"r0", "r1"}}, {ID: 1, Replicas: []sm.NodeID{"r2"}}}, 16)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Follow(m2); err != nil {
		t.Fatal(err)
	}
	if err := a.Follow(m2); err == nil {
		t.Fatal("followed the same epoch twice")
	}
	// The next tick offers the new map's replicas digests of everything
	// resident: their sum over shards is the digest of the whole set.
	var sum digest.Digest
	offered := map[sm.NodeID]bool{}
	for _, e := range a.Tick(1) {
		if o, ok := e.Msg.(*sm.DigestOffer); ok && o.Stream.MapEpoch == 2 {
			offered[e.To] = true
			if e.To != "r1" { // r0 and r1 hold the same shard
				for b := range o.Buckets {
					sum[b] += o.Buckets[b]
				}
			}
		}
	}
	var whole digest.Digest
	for k, tier := range a.Resident() {
		whole.Add(k, tier)
	}
	if len(offered) != 3 || sum != whole {
		t.Fatalf("offers to %v; their digests cover the resident set: %v", offered, sum == whole)
	}
	// New mutations go to both maps.
	out := a.OnEngineEvent(2, stored([]uint64{9}, 8, true, tokens(32, 4)))
	epochs := map[uint64]bool{}
	for _, e := range out {
		epochs[e.Msg.(*sm.MutationBatch).Stream.MapEpoch] = true
	}
	if !epochs[1] || !epochs[2] {
		t.Fatalf("a new block was sent under epochs %v, want 1 and 2", epochs)
	}
	// A snapshot under the new map holds only what its shard owns there.
	all := make([]uint32, digest.Buckets)
	for i := range all {
		all[i] = uint32(i)
	}
	snap := a.Handle(3, "r2", &sm.SnapshotRequest{Stream: a.streamID(a.view(2).streams[1]), Buckets: all})[0].Msg.(*sm.Snapshot)
	for _, m := range snap.Mutations {
		if b := a.blocksOf(m.Key); m2.Owner(b.head).ID != 1 {
			t.Fatalf("snapshot for shard 1 holds a key shard %d owns", m2.Owner(b.head).ID)
		}
	}
	a.Retire(1)
	if !slices.Equal(a.MapEpochs(), []uint64{2}) {
		t.Fatalf("maps after retiring epoch 1: %v", a.MapEpochs())
	}
	a.Retire(2)
	if !slices.Equal(a.MapEpochs(), []uint64{2}) {
		t.Fatal("retired the only map")
	}
}

// blocksOf returns the block with key k, for tests.
func (a *Agent) blocksOf(k keys.BlockKey) block {
	for _, b := range a.blocks {
		if b.key == k {
			return b
		}
	}
	panic("no such block")
}

// A sequence the engine stored for a tenant (a LoRA adapter, a cache salt)
// gets that tenant's namespace, and so keys no other tenant can match;
// blocks stored later under it inherit the namespace from their parent.
func TestTenantSequencesGetTheirOwnNamespace(t *testing.T) {
	cfg := testConfig()
	cfg.BatchDelay = 0
	a := New(cfg)
	toks := tokens(100, 8)
	tenant := ns
	tenant.LoRAID, tenant.TenantSalt = "sql-adapter", []byte("acme")
	root := stored([]uint64{1}, 0, false, toks[:4])
	root.Tenant = &Tenant{LoRA: "sql-adapter", Salt: []byte("acme")}
	out := a.OnEngineEvent(0, root)
	out = append(out, a.OnEngineEvent(1, stored([]uint64{2}, 1, true, toks[4:]))...)
	// The same tokens without a tenant are another sequence entirely.
	out = append(out, a.OnEngineEvent(2, stored([]uint64{3}, 0, false, toks[:4]))...)
	var got []sm.Mutation
	for _, b := range batches(t, out) {
		got = append(got, b.Mutations...)
	}
	want := keys.DeriveChain(tenant.ID(), 4, toks)
	if len(got) != 3 || got[0].Key != want[0] || got[1].Key != want[1] ||
		got[0].Namespace != tenant.ID() || got[1].Namespace != tenant.ID() {
		t.Fatalf("tenant mutations %+v, want keys %v in namespace %d", got, want, tenant.ID())
	}
	if own := keys.DeriveChain(ns.ID(), 4, toks[:4])[0]; got[2].Key != own || got[2].Namespace != ns.ID() || own == want[0] {
		t.Fatalf("untenanted mutation %+v, want key %s in namespace %d", got[2], own, ns.ID())
	}
	// Tenants whose LoRA and salt concatenate alike still differ.
	if a.namespace(&Tenant{LoRA: "ab", Salt: []byte("c")}) == a.namespace(&Tenant{LoRA: "a", Salt: []byte("bc")}) {
		t.Fatal("tenants (ab, c) and (a, bc) share a namespace")
	}
}
