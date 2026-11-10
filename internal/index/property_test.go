package index_test

import (
	"fmt"
	"maps"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/ritikmahy5/cairn/internal/agent"
	"github.com/ritikmahy5/cairn/internal/des"
	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

const blockSize = 4

var ns = keys.Namespace{ModelID: "prop", BlockSize: blockSize}

// blockTokens gives each engine block h its own token content, so h maps to
// one canonical key.
func blockTokens(h uint64) []uint32 {
	return []uint32{uint32(h), uint32(h >> 32), 7, 9}
}

type op struct {
	worker sm.WorkerID
	store  bool
	block  uint64
}

// world wires agents and one replica through a network whose drops,
// duplicates and delays are chosen by rapid.
type world struct {
	t       *rapid.T
	sched   *des.Scheduler
	replica *index.Replica
	agents  map[sm.WorkerID]*agent.Agent
	// log[w][seq-1] is the mutation the agent of w sent with sequence seq.
	log map[sm.WorkerID][]sm.Mutation
	// wakeAt is each node's pending wake-up; older scheduled ticks are stale.
	wakeAt map[sm.NodeID]sm.Time
	// lossy is false once the network has healed.
	lossy bool
	// antiEntropy is set when replay buffers are too small for the losses,
	// so repairs come from digests and snapshots rather than the stream.
	antiEntropy          bool
	dropP, dupP, maxWait int // drop and duplicate odds in percent; max delay in µs
	// newest[w][k] is the newest op version the replica has held for k of
	// worker w, live or as a tombstone, at any step so far.
	newest map[sm.WorkerID]map[keys.BlockKey]uint64
}

func agentNode(w sm.WorkerID) sm.NodeID { return sm.NodeID(fmt.Sprintf("agent-%d", w)) }

func (w *world) send(from sm.NodeID, envs []sm.Envelope) {
	for _, e := range envs {
		if b, ok := e.Msg.(*sm.MutationBatch); ok {
			w.record(b)
		}
		copies := 1
		if w.lossy {
			if rapid.IntRange(0, 99).Draw(w.t, "drop") < w.dropP {
				continue
			}
			if rapid.IntRange(0, 99).Draw(w.t, "dup") < w.dupP {
				copies = 2
			}
		}
		for range copies {
			delay := time.Duration(rapid.IntRange(0, w.maxWait).Draw(w.t, "delay")) * time.Microsecond
			w.sched.After(delay, "deliver", func(now sm.Time) { w.deliver(now, from, e) })
		}
	}
}

// record keeps the stream's mutations by sequence number, the model the
// replica is checked against.
func (w *world) record(b *sm.MutationBatch) {
	wk := b.Stream.Worker
	for i, m := range b.Mutations {
		seq := int(b.FirstSeq) + i
		if seq == len(w.log[wk])+1 {
			w.log[wk] = append(w.log[wk], m)
		}
	}
}

func (w *world) deliver(now sm.Time, from sm.NodeID, e sm.Envelope) {
	switch m := e.Msg.(type) {
	case *sm.MutationBatch:
		w.send("replica", w.replica.Handle(now, from, m))
		w.checkEveryStep()
		w.wake("replica")
	case *sm.DigestOffer, *sm.Snapshot:
		if !w.antiEntropy {
			// This world checks recovery by the stream alone, so the
			// incarnation announcements agents always send are not
			// delivered; TestAntiEntropyRepairsWhatReplayCannot covers them.
			return
		}
		w.send("replica", w.replica.Handle(now, from, e.Msg))
		w.checkEveryStep()
		w.wake("replica")
	case *sm.Ack:
		a := w.agents[m.Stream.Worker]
		w.send(e.To, a.Handle(now, "replica", m))
		w.wake(e.To)
	case *sm.SnapshotRequest:
		a := w.agents[m.Stream.Worker]
		w.send(e.To, a.Handle(now, "replica", m))
		w.wake(e.To)
	}
}

// wake schedules a Tick for node at its next deadline.
func (w *world) wake(node sm.NodeID) {
	var deadline func() (sm.Time, bool)
	var tick func(sm.Time) []sm.Envelope
	if node == "replica" {
		deadline, tick = w.replica.NextTick, w.replica.Tick
	} else {
		for id, a := range w.agents {
			if agentNode(id) == node {
				deadline, tick = a.NextTick, a.Tick
			}
		}
	}
	next, ok := deadline()
	if !ok {
		return
	}
	next = max(next, w.sched.Now())
	if pending, scheduled := w.wakeAt[node]; scheduled && pending <= next {
		return // an earlier wake-up will re-check
	}
	w.wakeAt[node] = next
	w.sched.At(next, "tick", func(now sm.Time) {
		if w.wakeAt[node] != now {
			return // superseded by an earlier wake-up
		}
		delete(w.wakeAt, node)
		w.send(node, tick(now))
		// A node whose tick leaves its own deadline in the past would be
		// ticked at this instant forever.
		if again, ok := deadline(); ok && again <= now {
			w.t.Fatalf("%s still reports deadline %v after ticking at %v", node, again, now)
		}
		w.wake(node)
	})
}

// checkEveryStep asserts stream order and no resurrection after every
// replica step: for each worker, the replica's entries equal the in-order
// application of exactly the mutations up to its watermark.
func (w *world) checkEveryStep() {
	if n := w.replica.Stats().OutOfOrder; n != 0 {
		w.t.Fatalf("stream order broken: %d mutations applied out of order", n)
	}
	if err := w.replica.CheckDigests(); err != nil {
		w.t.Fatal(err)
	}
	if err := w.replica.CheckSize(); err != nil {
		w.t.Fatal(err)
	}
	if err := w.replica.CheckGaps(); err != nil {
		w.t.Fatal(err)
	}
	if err := w.replica.CheckEntries(); err != nil {
		w.t.Fatal(err)
	}
	if w.antiEntropy {
		// Snapshots write state the stream never carried and close gaps by
		// moving the watermark, so the replica is no longer the in-order
		// application of its stream; convergence is checked at the end.
		// What must hold at every step is that no key goes back to an
		// older version: that would be a delete (or newer put) undone.
		w.checkNoKeyGoesBack()
		return
	}
	// In order, a stream never carries a mutation older than one already
	// applied, so nothing may be ignored as behind a forgotten delete.
	if n := w.replica.Stats().BehindForgotten; n != 0 {
		w.t.Fatalf("%d in-order mutations ignored as older than a collected tombstone", n)
	}
	for wk := range w.agents {
		id := sm.StreamID{Worker: wk, WorkerEpoch: 1, Shard: 0, MapEpoch: 1}
		st, ok := w.replica.Stream(id)
		if !ok {
			continue
		}
		if st.Applied != st.Watermark {
			w.t.Fatalf("worker %d: applied %d mutations but watermark is %d", wk, st.Applied, st.Watermark)
		}
		want := map[keys.BlockKey]uint64{} // live key -> op version
		dead := map[keys.BlockKey]bool{}
		for _, m := range w.log[wk][:st.Watermark] {
			if m.Op == sm.OpPut {
				want[m.Key], dead[m.Key] = m.OpVersion, false
			} else {
				delete(want, m.Key)
				dead[m.Key] = true
			}
		}
		for k := range dead {
			if _, live, _, _ := w.replica.Entry(k, wk); live && dead[k] {
				w.t.Fatalf("worker %d: key %s is live although its last applied mutation deleted it", wk, k)
			}
		}
		for k, v := range want {
			if _, live, _, ver := w.replica.Entry(k, wk); !live || ver != v {
				w.t.Fatalf("worker %d: key %s live=%v version %d, want live at version %d", wk, k, live, ver, v)
			}
		}
	}
}

func TestStreamPropertiesUnderAdversarialDelivery(t *testing.T) {
	// Totals over all generated cases, to show that the adversary actually
	// exercised every recovery path.
	var total struct{ cases, ops, mutations, early, dups, replays, retransmits, collected uint64 }
	defer func() {
		t.Logf("over all cases: %+v", total)
		if !t.Failed() && (total.early == 0 || total.dups == 0 || total.replays == 0 || total.retransmits == 0 || total.collected == 0) {
			t.Errorf("some recovery path was never exercised: %+v", total)
		}
	}()
	rapid.Check(t, func(t *rapid.T) {
		w := &world{
			t: t, sched: des.NewScheduler(), agents: map[sm.WorkerID]*agent.Agent{}, wakeAt: map[sm.NodeID]sm.Time{},
			log: map[sm.WorkerID][]sm.Mutation{}, lossy: true,
			dropP:   rapid.IntRange(0, 40).Draw(t, "drop%"),
			dupP:    rapid.IntRange(0, 30).Draw(t, "dup%"),
			maxWait: rapid.IntRange(0, 5000).Draw(t, "maxDelayUs"),
		}
		w.replica = index.NewReplica(index.Config{
			Shard: 0, MapEpoch: 1,
			ReorderWindow:  rapid.IntRange(1, 4).Draw(t, "window"),
			ReplayRetry:    2 * time.Millisecond,
			TombstoneGrace: time.Duration(rapid.IntRange(1, 20).Draw(t, "graceMs")) * time.Millisecond,
		})
		workers := rapid.IntRange(1, 3).Draw(t, "workers")
		for i := range workers {
			id := sm.WorkerID(i + 1)
			w.agents[id] = agent.New(agent.Config{
				Worker: id, WorkerEpoch: 1, Namespace: ns, SegmentLen: 4,
				Map:             shardmap.Single(1, "replica"),
				MaxBatch:        rapid.IntRange(1, 4).Draw(t, "maxBatch"),
				BatchDelay:      time.Duration(rapid.IntRange(0, 2).Draw(t, "batchDelayMs")) * time.Millisecond,
				ReplayBuffer:    1 << 20, // every loss is within the replay window
				RetransmitAfter: 5 * time.Millisecond,
			})
		}

		// A history of stores and removals over a small set of blocks, so
		// keys are stored, deleted and stored again.
		history := rapid.SliceOfN(rapid.Custom(func(t *rapid.T) op {
			return op{
				worker: sm.WorkerID(rapid.IntRange(1, workers).Draw(t, "w")),
				store:  rapid.Bool().Draw(t, "store"),
				block:  uint64(rapid.IntRange(1, 6).Draw(t, "block")),
			}
		}), 20, 150).Draw(t, "history")
		stored := map[sm.WorkerID]map[uint64]bool{}
		for i, o := range history {
			at := sm.Time(time.Duration(i) * 300 * time.Microsecond)
			w.sched.At(at, "op", func(now sm.Time) {
				if stored[o.worker] == nil {
					stored[o.worker] = map[uint64]bool{}
				}
				var ev agent.EngineEvent
				switch {
				case o.store && !stored[o.worker][o.block]:
					ev = agent.EngineEvent{Kind: agent.BlocksStored, BlockHashes: []uint64{o.block},
						TokenIDs: blockTokens(o.block), BlockSize: blockSize}
				case !o.store && stored[o.worker][o.block]:
					ev = agent.EngineEvent{Kind: agent.BlocksRemoved, BlockHashes: []uint64{o.block}}
				default:
					return // the engine only reports real changes
				}
				stored[o.worker][o.block] = o.store
				node := agentNode(o.worker)
				w.send(node, w.agents[o.worker].OnEngineEvent(now, ev))
				w.wake(node)
			})
		}

		// Run the history on the lossy network, then heal it and let
		// retransmission and replay finish.
		healed := sm.Time(time.Duration(len(history)) * 300 * time.Microsecond)
		w.sched.RunUntil(healed)
		w.lossy = false
		w.sched.RunUntil(healed.Add(10 * time.Second))
		if n := w.sched.Pending(); n > 0 {
			t.Fatalf("no quiescence within 10 s of virtual time after the network healed: %d events pending", n)
		}

		rs := w.replica.Stats()
		total.cases++
		total.ops += uint64(len(history))
		for _, l := range w.log {
			total.mutations += uint64(len(l))
		}
		total.early += rs.EarlyHeld
		total.dups += rs.Duplicates
		total.replays += rs.ReplayRequests
		total.collected += rs.TombstonesCollected
		for _, a := range w.agents {
			total.retransmits += a.Stats().Retransmits
		}

		// Convergence: each worker's live entries equal its agent's resident
		// set, and the whole stream has been applied.
		for id, a := range w.agents {
			got, want := w.replica.LiveKeys(id), a.Resident()
			if !maps.Equal(got, want) {
				t.Fatalf("worker %d did not converge: replica has %d live keys, agent %d", id, len(got), len(want))
			}
			if st, _ := w.replica.Stream(sm.StreamID{Worker: id, WorkerEpoch: 1, Shard: 0, MapEpoch: 1}); st.Watermark != uint64(len(w.log[id])) {
				t.Fatalf("worker %d: watermark %d, %d mutations sent", id, st.Watermark, len(w.log[id]))
			}
		}
	})
}

// With replay buffers far too small for the losses, the stream alone cannot
// recover; digests and snapshots must still bring every worker's entries to
// its agent's resident set, with the digests kept exact at every step.
func TestAntiEntropyRepairsWhatReplayCannot(t *testing.T) {
	var total struct{ cases, outOfRange, snapshots, matches uint64 }
	defer func() {
		t.Logf("over all cases: %+v", total)
		if !t.Failed() && (total.outOfRange == 0 || total.snapshots == 0 || total.matches == 0) {
			t.Errorf("anti-entropy was never needed: %+v", total)
		}
	}()
	rapid.Check(t, func(t *rapid.T) {
		w := &world{
			t: t, sched: des.NewScheduler(), agents: map[sm.WorkerID]*agent.Agent{}, wakeAt: map[sm.NodeID]sm.Time{},
			log: map[sm.WorkerID][]sm.Mutation{}, lossy: true, antiEntropy: true,
			dropP:   rapid.IntRange(10, 50).Draw(t, "drop%"),
			dupP:    rapid.IntRange(0, 30).Draw(t, "dup%"),
			maxWait: rapid.IntRange(0, 5000).Draw(t, "maxDelayUs"),
		}
		w.replica = index.NewReplica(index.Config{
			Shard: 0, MapEpoch: 1,
			ReorderWindow:  rapid.IntRange(1, 4).Draw(t, "window"),
			ReplayRetry:    2 * time.Millisecond,
			TombstoneGrace: time.Duration(rapid.IntRange(1, 20).Draw(t, "graceMs")) * time.Millisecond,
		})
		workers := rapid.IntRange(1, 3).Draw(t, "workers")
		for i := range workers {
			id := sm.WorkerID(i + 1)
			w.agents[id] = agent.New(agent.Config{
				Worker: id, WorkerEpoch: 1, Namespace: ns, SegmentLen: 4,
				Map:              shardmap.Single(1, "replica"),
				MaxBatch:         rapid.IntRange(1, 4).Draw(t, "maxBatch"),
				BatchDelay:       time.Duration(rapid.IntRange(0, 2).Draw(t, "batchDelayMs")) * time.Millisecond,
				ReplayBuffer:     rapid.IntRange(1, 3).Draw(t, "replayBuffer"),
				RetransmitAfter:  5 * time.Millisecond,
				AntiEntropyEvery: time.Duration(rapid.IntRange(5, 50).Draw(t, "antiEntropyMs")) * time.Millisecond,
			})
		}
		history := rapid.SliceOfN(rapid.Custom(func(t *rapid.T) op {
			return op{
				worker: sm.WorkerID(rapid.IntRange(1, workers).Draw(t, "w")),
				store:  rapid.Bool().Draw(t, "store"),
				block:  uint64(rapid.IntRange(1, 8).Draw(t, "block")),
			}
		}), 20, 150).Draw(t, "history")
		stored := map[sm.WorkerID]map[uint64]bool{}
		for i, o := range history {
			at := sm.Time(time.Duration(i) * 300 * time.Microsecond)
			w.sched.At(at, "op", func(now sm.Time) {
				if stored[o.worker] == nil {
					stored[o.worker] = map[uint64]bool{}
				}
				var ev agent.EngineEvent
				switch {
				case o.store && !stored[o.worker][o.block]:
					ev = agent.EngineEvent{Kind: agent.BlocksStored, BlockHashes: []uint64{o.block},
						TokenIDs: blockTokens(o.block), BlockSize: blockSize}
				case !o.store && stored[o.worker][o.block]:
					ev = agent.EngineEvent{Kind: agent.BlocksRemoved, BlockHashes: []uint64{o.block}}
				default:
					return
				}
				stored[o.worker][o.block] = o.store
				node := agentNode(o.worker)
				w.send(node, w.agents[o.worker].OnEngineEvent(now, ev))
				w.wake(node)
			})
		}
		for id := range w.agents {
			w.wake(agentNode(id)) // first digest offers
		}
		healed := sm.Time(time.Duration(len(history)) * 300 * time.Microsecond)
		w.sched.RunUntil(healed)
		w.lossy = false
		// Agents offer digests forever, so the run is bounded by time: a
		// few anti-entropy periods after the network heals.
		w.sched.RunUntil(healed.Add(time.Second))

		total.cases++
		for _, a := range w.agents {
			total.outOfRange += a.Stats().ReplayOutOfRange
		}
		rs := w.replica.Stats()
		total.snapshots += rs.Snapshots
		total.matches += rs.DigestMatches
		for id, a := range w.agents {
			if got, want := w.replica.LiveKeys(id), a.Resident(); !maps.Equal(got, want) {
				t.Fatalf("worker %d did not converge: replica has %d live keys, agent %d", id, len(got), len(want))
			}
			if !a.Quiescent() {
				t.Fatalf("worker %d: batches still unacknowledged a second after the network healed", id)
			}
		}
	})
}

// checkNoKeyGoesBack asserts that the op version the replica holds for each
// key of each worker never decreases, even after its tombstone is
// collected; only a collected tombstone may leave the key absent.
func (w *world) checkNoKeyGoesBack() {
	if w.newest == nil {
		w.newest = map[sm.WorkerID]map[keys.BlockKey]uint64{}
	}
	for wk, log := range w.log {
		if w.newest[wk] == nil {
			w.newest[wk] = map[keys.BlockKey]uint64{}
		}
		for _, m := range log {
			exists, live, _, ver := w.replica.Entry(m.Key, wk)
			if !exists {
				continue
			}
			if prev := w.newest[wk][m.Key]; ver < prev {
				w.t.Fatalf("worker %d: key %s went back from version %d to %d (live %v)", wk, m.Key, prev, ver, live)
			}
			w.newest[wk][m.Key] = ver
		}
	}
}
