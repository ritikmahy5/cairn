package des

import (
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/agent"
	"github.com/ritikmahy5/cairn/internal/detrand"
	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/results"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

func invariantsHold(t *testing.T, seed uint64, label string, inv []results.Invariant) {
	t.Helper()
	for _, i := range inv {
		if !i.Passed {
			t.Fatalf("seed %d %s: invariant %s failed: %s; reproduce with CAIRN_SIM_SEED=%d", seed, label, i.Name, i.Detail, seed)
		}
	}
}

// Workers crash at random times. Routers must stop choosing a dead worker
// within the grace period after its lease expires, every stream stays in
// order, and the index converges for the workers still alive.
func TestSimRandomWorkerCrashes(t *testing.T) {
	var deadChosen, retries int
	for _, seed := range simSeeds(t) {
		for _, policy := range []string{"cairn", "full_replica"} {
			cfg := smallConfig(t, policy)
			cfg.Seed = seed
			cfg.Index.Shards, cfg.Index.Replicas = 3, 2
			r := rand.New(rand.NewPCG(seed, 99))
			var crashes []crash
			for range 2 {
				crashes = append(crashes, crash{worker: 1 + r.IntN(cfg.Fleet.Workers), at: sm.Time(time.Duration(5+r.IntN(15)) * time.Second)})
			}
			c := &collect{}
			out, err := runWith(cfg, nil, nil, c, crashes...)
			if err != nil {
				t.Fatalf("seed %d %s: %v; reproduce with CAIRN_SIM_SEED=%d", seed, policy, err, seed)
			}
			invariantsHold(t, seed, policy, out.Invariants)
			retries += out.Retries
			for _, rec := range c.recs {
				if rec.DeadWorkerChosen {
					deadChosen++
				}
			}
		}
	}
	// The scenario is only meaningful if crashes actually hit requests.
	if retries == 0 {
		t.Fatal("no request was ever retried: the crashes never mattered")
	}
	t.Logf("retries %d, decisions that chose a dead worker within its lease %d", retries, deadChosen)
}

// With losses, duplicates and reordering whose recovery stays within the
// agents' replay buffers, every replica converges to its workers' caches.
func TestSimConvergenceUnderLossWithinTheReplayWindow(t *testing.T) {
	for _, seed := range simSeeds(t) {
		for _, policy := range []string{"cairn", "full_replica"} {
			cfg := smallConfig(t, policy)
			cfg.Seed = seed
			cfg.Index.Shards, cfg.Index.Replicas = 2, 2
			cfg.Network.Loss, cfg.Network.Duplicate, cfg.Network.Reorder = 0.05, 0.02, 0.05
			out, err := runWith(cfg, nil, nil, &collect{})
			if err != nil {
				t.Fatalf("seed %d %s: %v; reproduce with CAIRN_SIM_SEED=%d", seed, policy, err, seed)
			}
			invariantsHold(t, seed, policy, out.Invariants)
			if out.Network.Dropped == 0 {
				t.Fatalf("seed %d: the network dropped nothing", seed)
			}
		}
	}
}

// Losses the agents' replay buffers cannot cover leave streams with gaps
// that only anti-entropy closes: with it, every replica still converges.
func TestSimConvergenceAfterLossBeyondTheReplayWindow(t *testing.T) {
	for _, seed := range simSeeds(t) {
		for _, policy := range []string{"cairn", "full_replica"} {
			cfg := smallConfig(t, policy)
			cfg.Seed = seed
			cfg.Index.Shards, cfg.Index.Replicas = 2, 2
			cfg.Index.Batch.MaxMutations, cfg.Index.ReplayBufferBatches = 4, 2
			cfg.Index.AntiEntropyIntervalS = 1
			cfg.Network.Loss, cfg.Network.Reorder = 0.2, 0.05
			out, err := runWith(cfg, nil, nil, &collect{})
			if err != nil {
				t.Fatalf("seed %d %s: %v; reproduce with CAIRN_SIM_SEED=%d", seed, policy, err, seed)
			}
			invariantsHold(t, seed, policy, out.Invariants)
			if out.AgentStats.ReplayOutOfRange == 0 || out.ReplicaStats.Snapshots == 0 {
				t.Fatalf("seed %d %s: %d replays out of range, %d snapshots: the scenario never needed anti-entropy",
					seed, policy, out.AgentStats.ReplayOutOfRange, out.ReplicaStats.Snapshots)
			}
		}
	}
}

// The same losses without anti-entropy are beyond repair: the run cannot
// settle, which is what makes the test above meaningful.
func TestLossBeyondTheReplayWindowCannotBeRepairedByReplayAlone(t *testing.T) {
	cfg := smallConfig(t, "cairn")
	cfg.Index.Shards, cfg.Index.Replicas = 2, 2
	cfg.Index.Batch.MaxMutations, cfg.Index.ReplayBufferBatches = 4, 2
	cfg.Index.AntiEntropyIntervalS = 0
	cfg.Network.Loss, cfg.Network.Reorder = 0.2, 0.05
	out, err := runWith(cfg, nil, nil, &collect{})
	if err != nil {
		t.Fatal(err)
	}
	for _, inv := range out.Invariants {
		if inv.Name == "settled" {
			if inv.Passed || !strings.Contains(inv.Detail, "did not settle") {
				t.Fatalf("without anti-entropy the index settled: %+v", inv)
			}
			return
		}
	}
	t.Fatal("no settled invariant reported")
}

// A replica serves and applies only its own shard-map epoch: batches and
// lookups under an older or a newer map are refused, over a real
// (simulated) network.
func TestEpochFencingOverTheNetwork(t *testing.T) {
	s := NewScheduler()
	net, _ := NewNetwork(s, detrand.NewStreams(1).Stream(detrand.StreamNetwork), NetworkParams{Median: 100 * time.Microsecond, P99: time.Millisecond})
	rep := index.NewReplica(index.Config{Shard: 0, MapEpoch: 2, ReorderWindow: 4, ReplayRetry: time.Millisecond, TombstoneGrace: time.Second})
	ns := keys.Namespace{ModelID: "fence", BlockSize: 4}
	toks := []uint32{1, 2, 3, 4, 5, 6, 7, 8}
	chain := keys.DeriveChain(ns.ID(), 4, toks)
	var lookups []*sm.LookupResponse

	deliver := func(from sm.NodeID, envs []sm.Envelope) {
		for _, e := range envs {
			msg := e.Msg
			net.Send(from, e.To, false, "m", func(now sm.Time) {
				switch e.To {
				case "replica":
					for _, out := range rep.Handle(now, from, msg) {
						if l, ok := out.Msg.(*sm.LookupResponse); ok {
							lookups = append(lookups, l)
						}
					}
				}
			})
		}
	}
	for w, epoch := range map[sm.WorkerID]uint64{1: 1, 2: 2, 3: 3} {
		a := agent.New(agent.Config{Worker: w, WorkerEpoch: 1, Namespace: ns, SegmentLen: 8,
			Map: shardmap.Single(epoch, "replica"), MaxBatch: 1, ReplayBuffer: 16, RetransmitAfter: time.Second})
		ev := agent.EngineEvent{Kind: agent.BlocksStored, BlockHashes: []uint64{11, 12}, TokenIDs: toks, BlockSize: 4}
		deliver(agentNode(int(w)), a.OnEngineEvent(0, ev))
	}
	// Look up once the batches have certainly arrived.
	s.At(sm.Time(10*time.Millisecond), "lookups", func(sm.Time) {
		for i, epoch := range []uint64{1, 2, 3} {
			deliver("router", []sm.Envelope{{To: "replica", Msg: &sm.LookupRequest{ID: uint64(i + 1), Keys: chain, MapEpoch: epoch}}})
		}
	})
	for s.Step() {
	}
	if live := rep.LiveKeys(2); len(live) != 2 || len(rep.LiveKeys(1)) != 0 || len(rep.LiveKeys(3)) != 0 {
		t.Fatalf("applied under other epochs: worker1 %d, worker2 %d, worker3 %d", len(rep.LiveKeys(1)), len(live), len(rep.LiveKeys(3)))
	}
	for _, l := range lookups {
		if (l.ID == 2) != (len(l.Matches) == 1) || l.ServedMapEpoch != 2 {
			t.Fatalf("lookup %d under epoch %d answered %+v", l.ID, l.ID, l)
		}
	}
	// Refused: two batches from each of the two agents on another map, and
	// the two lookups under another map.
	if len(lookups) != 3 || rep.Stats().WrongShardOrEpoch != 6 {
		t.Fatalf("%d lookups answered, %d refusals; want 3 and 6", len(lookups), rep.Stats().WrongShardOrEpoch)
	}
}
