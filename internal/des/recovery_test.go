package des

import (
	"testing"

	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/results"
)

// Each test injects one kind of fault into a small fleet with a sharded,
// replicated index and checks that every invariant holds once the run has
// settled, plus evidence that the fault really happened. They run over the
// simulation seeds like every other simulation test.

// faultConfig is smallConfig with two shards of two replicas, fast
// anti-entropy, and the given faults.
func faultConfig(t *testing.T, seed uint64, faults ...config.Fault) *config.Config {
	t.Helper()
	cfg := smallConfig(t, "cairn")
	cfg.Seed = seed
	cfg.Index.Shards, cfg.Index.Replicas = 2, 2
	cfg.Index.AntiEntropyIntervalS = 1
	cfg.Faults = faults
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	return cfg
}

func runFaulty(t *testing.T, cfg *config.Config) (*RunOutput, []results.RequestRecord) {
	t.Helper()
	c := &collect{}
	out, err := runWith(cfg, nil, nil, c)
	if err != nil {
		t.Fatalf("seed %d: %v; reproduce with CAIRN_SIM_SEED=%d", cfg.Seed, err, cfg.Seed)
	}
	invariantsHold(t, cfg.Seed, cfg.Router.Policy, out.Invariants)
	return out, c.recs
}

// Batches lost on the way to replicas are repaired by replay or, past the
// replay buffer, by anti-entropy.
func TestSimRecovery_LostBatchesAreRepaired(t *testing.T) {
	for _, seed := range simSeeds(t) {
		out, _ := runFaulty(t, faultConfig(t, seed,
			config.Fault{Kind: "link_loss", AtS: 5, UntilS: 15, From: "agents", To: "replicas", Probability: 0.5}))
		if out.Faults.MessagesDropped == 0 {
			t.Fatalf("seed %d: no message was dropped", seed)
		}
	}
}

// Engine events lost on the way to the agent are noticed from the gap in
// their numbers; the agent starts a cold incarnation, so the index never
// claims blocks the worker evicted unseen. Every gap the loss left is seen.
func TestSimRecovery_LostEngineEventsStartAColdIncarnation(t *testing.T) {
	for _, seed := range simSeeds(t) {
		out, _ := runFaulty(t, faultConfig(t, seed,
			config.Fault{Kind: "engine_event_loss", AtS: 5, UntilS: 15, Workers: []int{1, 2}, Probability: 0.3}))
		f, a := out.Faults, out.AgentStats
		if f.EngineEventsLost == 0 || a.EventGaps != f.EngineEventGaps || a.EpochBumps != a.EventGaps {
			t.Fatalf("seed %d: %d events lost leaving %d gaps; agents saw %d gaps and started %d new incarnations",
				seed, f.EngineEventsLost, f.EngineEventGaps, a.EventGaps, a.EpochBumps)
		}
	}
}

// A replica that restarts empty is rebuilt from the agents' digest offers;
// until then it answers as cold and routers ask its warm peer.
func TestSimRecovery_ReplicaRestartRebuildsFromAgents(t *testing.T) {
	for _, seed := range simSeeds(t) {
		out, _ := runFaulty(t, faultConfig(t, seed,
			config.Fault{Kind: "replica_restart", AtS: 10, UntilS: 11, Node: "replica-0-0"}))
		if out.Faults.ReplicaRestarts != 1 || out.ReplicaSnapshots["replica-0-0"] == 0 {
			t.Fatalf("seed %d: %d restarts, %d snapshots applied by the restarted replica", seed,
				out.Faults.ReplicaRestarts, out.ReplicaSnapshots["replica-0-0"])
		}
	}
}

// A worker that restarts comes back empty as a new incarnation; the old
// incarnation's entries die and its requests are sent again.
func TestSimRecovery_WorkerRestartStartsANewIncarnation(t *testing.T) {
	for _, seed := range simSeeds(t) {
		out, _ := runFaulty(t, faultConfig(t, seed,
			config.Fault{Kind: "worker_restart", AtS: 10, UntilS: 12, Workers: []int{2, 5}}))
		if out.Faults.WorkerRestarts != 2 {
			t.Fatalf("seed %d: %d workers restarted, want 2", seed, out.Faults.WorkerRestarts)
		}
	}
}

// A cleared cache starts a new incarnation instead of a delete per block.
func TestSimRecovery_CacheClearDropsTheOldIncarnation(t *testing.T) {
	for _, seed := range simSeeds(t) {
		out, _ := runFaulty(t, faultConfig(t, seed, config.Fault{Kind: "cache_clear", AtS: 10, Count: 3}))
		if out.Faults.CacheClears != 3 || out.AgentStats.EpochBumps < 3 {
			t.Fatalf("seed %d: %d clears, %d new incarnations", seed, out.Faults.CacheClears, out.AgentStats.EpochBumps)
		}
	}
}

// An agent that stops while its worker keeps serving lets the lease run
// out (the worker becomes unroutable) and comes back knowing nothing:
// cold, so lost reuse but no false matches.
func TestSimRecovery_AgentRestartLeavesTheWorkerCold(t *testing.T) {
	for _, seed := range simSeeds(t) {
		out, _ := runFaulty(t, faultConfig(t, seed,
			config.Fault{Kind: "agent_restart", AtS: 10, UntilS: 14, Workers: []int{3}}))
		if out.Faults.AgentRestarts != 1 {
			t.Fatalf("seed %d: %d agent restarts", seed, out.Faults.AgentRestarts)
		}
	}
}

// Agents cut off from a shard's replicas for longer than their replay
// buffers last resynchronise once the partition heals.
func TestSimRecovery_PartitionedAgentsResyncAfterHeal(t *testing.T) {
	for _, seed := range simSeeds(t) {
		cfg := faultConfig(t, seed,
			config.Fault{Kind: "partition", AtS: 5, UntilS: 15, From: "agents", To: "replica-0-*"})
		cfg.Index.ReplayBufferBatches = 4
		out, _ := runFaulty(t, cfg)
		if out.Faults.MessagesDropped == 0 {
			t.Fatalf("seed %d: the partition dropped nothing", seed)
		}
	}
}

// Routers cut off from every replica of a shard count that shard's
// segments as unmatched and keep routing.
func TestSimRecovery_PartitionedShardCountsAsUnmatched(t *testing.T) {
	for _, seed := range simSeeds(t) {
		_, recs := runFaulty(t, faultConfig(t, seed,
			config.Fault{Kind: "partition", AtS: 5, UntilS: 15, From: "routers", To: "replica-1-*"}))
		failed := 0
		for _, r := range recs {
			failed += r.SegmentsFailed
		}
		if failed == 0 {
			t.Fatalf("seed %d: no segment failed while a shard was cut off", seed)
		}
	}
}

// While the lease registry is unreachable no lease can be renewed, but no
// worker is declared dead either: routers keep their last view. Past the
// maximum freeze they stop trusting cache knowledge and route by load.
func TestSimRecovery_RegistryOutageFreezesLiveness(t *testing.T) {
	for _, seed := range simSeeds(t) {
		short := faultConfig(t, seed, config.Fault{Kind: "registry_down", AtS: 5, UntilS: 15})
		out, _ := runFaulty(t, short)
		if out.FrozenDecisions != 0 {
			t.Fatalf("seed %d: %d decisions by load alone within the maximum freeze", seed, out.FrozenDecisions)
		}
		long := faultConfig(t, seed, config.Fault{Kind: "registry_down", AtS: 5, UntilS: 15})
		long.Membership.MaxFreezeMs = 2000
		out, _ = runFaulty(t, long)
		if out.FrozenDecisions == 0 {
			t.Fatalf("seed %d: no decision fell back to load alone past a 2 s freeze", seed)
		}
	}
}

// A slow replica (a gray failure) gets fewer lookups than its healthy peer:
// routers prefer the faster replica and hedge slow lookups.
func TestSimRecovery_SlowReplicaIsAvoided(t *testing.T) {
	for _, seed := range simSeeds(t) {
		out, _ := runFaulty(t, faultConfig(t, seed,
			config.Fault{Kind: "link_delay", AtS: 0, UntilS: 30, From: "routers", To: "replica-0-0", DelayMs: 20}))
		slow, fast := out.ReplicaLookups["replica-0-0"], out.ReplicaLookups["replica-0-1"]
		if slow >= fast {
			t.Fatalf("seed %d: slow replica answered %d lookups, its healthy peer %d", seed, slow, fast)
		}
	}
}

// Re-sharding from 2 to 3 shards under load: agents write to both maps and
// send the new owners their keys; routers switch once every new shard is
// warm; the old map is dropped after the grace period; every replica of
// the new map ends up holding exactly the keys its shard owns.
func TestSimRecovery_ReshardingMovesKeysToTheirNewOwners(t *testing.T) {
	for _, seed := range simSeeds(t) {
		cfg := faultConfig(t, seed, config.Fault{Kind: "reshard", AtS: 10, Shards: 3})
		cfg.Index.ReshardGraceS = 5
		out, _ := runFaulty(t, cfg)
		if out.Faults.Reshards != 1 || out.MapSwitches != uint64(cfg.Router.Replicas) || out.ForcedSwitches != 0 {
			t.Fatalf("seed %d: %d reshards, %d router switches (want one per router), %d before the new shards were warm",
				seed, out.Faults.Reshards, out.MapSwitches, out.ForcedSwitches)
		}
	}
}

// Routers that learn of the new map only after the old one was dropped get
// their lookups answered under the new epoch: those segments count as
// unmatched (never a false match), and the answer makes them switch.
func TestSimRecovery_StaleShardMapIsFencedThenRefreshed(t *testing.T) {
	for _, seed := range simSeeds(t) {
		cfg := faultConfig(t, seed, config.Fault{Kind: "reshard", AtS: 10, Shards: 3, DelayMs: 8000})
		cfg.Index.ReshardGraceS = 3
		out, recs := runFaulty(t, cfg)
		failed := 0
		for _, r := range recs {
			failed += r.SegmentsFailed
		}
		if failed == 0 || out.MapSwitches != uint64(cfg.Router.Replicas) {
			t.Fatalf("seed %d: %d failed segments while routers were stale, %d switches", seed, failed, out.MapSwitches)
		}
	}
}

// Re-sharding to fewer shards retires whole index nodes. Routers that learn
// of the new map only after the old one was dropped still ask them, and are
// refused with the new epoch like any stale router.
func TestSimRecovery_ShrinkingShardMapRetiresNodes(t *testing.T) {
	for _, seed := range simSeeds(t) {
		cfg := faultConfig(t, seed, config.Fault{Kind: "reshard", AtS: 10, Shards: 1, DelayMs: 8000})
		cfg.Index.ReshardGraceS = 3
		out, _ := runFaulty(t, cfg)
		if out.Faults.Reshards != 1 || out.MapSwitches != uint64(cfg.Router.Replicas) {
			t.Fatalf("seed %d: %d reshards, %d router switches (want one per router)", seed, out.Faults.Reshards, out.MapSwitches)
		}
	}
}

// Routers that learn of the new map after its replicas have already warmed
// up switch as soon as they do: the warm notices that came first are kept.
func TestSimRecovery_LateRoutersSwitchOnEarlierWarmNotices(t *testing.T) {
	for _, seed := range simSeeds(t) {
		cfg := faultConfig(t, seed, config.Fault{Kind: "reshard", AtS: 10, Shards: 3, DelayMs: 4000})
		cfg.Index.ReshardGraceS = 10
		out, _ := runFaulty(t, cfg)
		if out.MapSwitches != uint64(cfg.Router.Replicas) || out.ForcedSwitches != 0 {
			t.Fatalf("seed %d: %d router switches (want one per router), %d forced by an answer under the new map",
				seed, out.MapSwitches, out.ForcedSwitches)
		}
	}
}

// A node that re-sharding retired can still crash and restart; it comes
// back serving nothing.
func TestSimRecovery_RetiredReplicaRestartsServingNothing(t *testing.T) {
	for _, seed := range simSeeds(t) {
		cfg := faultConfig(t, seed,
			config.Fault{Kind: "reshard", AtS: 5, Shards: 1},
			config.Fault{Kind: "replica_restart", AtS: 12, UntilS: 13, Node: "replica-1-0"})
		cfg.Index.ReshardGraceS = 3
		out, _ := runFaulty(t, cfg)
		if out.Faults.ReplicaRestarts != 1 {
			t.Fatalf("seed %d: %d restarts", seed, out.Faults.ReplicaRestarts)
		}
	}
}
