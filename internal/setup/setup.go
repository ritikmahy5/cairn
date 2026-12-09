// Package setup turns a run configuration into the configurations of the
// state machines it describes, so the simulator and the deployed services
// build index replicas, agents and routers from the same settings in the
// same way.
package setup

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/ritikmahy5/cairn/internal/agent"
	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/route"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// Namespace returns the configured cache namespace.
func Namespace(c *config.Config) keys.Namespace {
	n := c.Namespace
	return keys.Namespace{
		ModelID: n.ModelID, ModelRevision: n.ModelRevision, KVLayout: n.KVLayout,
		BlockSize: n.BlockSize, LoRAID: n.LoRAID, TenantSalt: []byte(n.TenantSalt),
	}
}

// Workers returns the IDs of the configured workers: 1 to fleet.workers.
func Workers(c *config.Config) []sm.WorkerID {
	ids := make([]sm.WorkerID, c.Fleet.Workers)
	for i := range ids {
		ids[i] = sm.WorkerID(i + 1)
	}
	return ids
}

// Replica returns the configuration of a replica of shard under the shard
// map with epoch mapEpoch.
func Replica(c *config.Config, shard uint32, mapEpoch uint64) index.Config {
	return index.Config{
		Shard: shard, MapEpoch: mapEpoch, ReorderWindow: c.Index.ReorderWindow,
		ReplayRetry: Ms(c.Index.ReplayRetryMs), TombstoneGrace: S(c.Index.TombstoneGraceS),
	}
}

// Agent returns the configuration of worker w's agent. It sends mutations
// to the replicas in m, load samples to routers and lease renewals to
// registry.
func Agent(c *config.Config, w sm.WorkerID, epoch uint32, m *shardmap.Map, routers []sm.NodeID, registry sm.NodeID) agent.Config {
	return agent.Config{
		Worker: w, WorkerEpoch: epoch, Namespace: Namespace(c), SegmentLen: c.Index.SegmentLen,
		Map: m, Routers: routers, MaxBatch: c.Index.Batch.MaxMutations,
		BatchDelay: Ms(c.Index.Batch.MaxDelayMs), ReplayBuffer: c.Index.ReplayBufferBatches,
		RetransmitAfter: Ms(c.Index.RetransmitMs), RetransmitMax: Ms(c.Index.RetransmitMaxMs), AntiEntropyEvery: S(c.Index.AntiEntropyIntervalS),
		Registry: registry, RenewEvery: Ms(c.Membership.RenewMs),
	}
}

// Policy maps the configured policy name to a knowledge source and a
// scoring policy. rng is used only by the random policy.
func Policy(c *config.Config, rng *rand.Rand) (route.Source, route.Policy, error) {
	score := route.Score{Alpha: c.Router.Score.Alpha, Beta: c.Router.Score.Beta, Epsilon: c.Router.Score.Epsilon}
	switch c.Router.Policy {
	case "random":
		return route.SourceNone, route.Random{R: rng}, nil
	case "least_loaded":
		return route.SourceNone, route.LeastLoaded{}, nil
	case "approximate":
		return route.SourceApproximate, score, nil
	case "full_replica", "cells":
		return route.SourceFullReplica, score, nil
	case "cairn", "shared_store":
		// The shared store answers the same lookups as the index; only
		// where the entries live differs.
		return route.SourceIndex, score, nil
	case "oracle":
		return route.SourceOracle, score, nil
	}
	return "", nil, fmt.Errorf("setup: router.policy %q has no router implementation", c.Router.Policy)
}

// Router returns the configuration of router node for the given workers,
// knowledge source, policy and shard map. The oracle's TrueMatch and
// TrueLoad are left for the caller, which alone can see the workers.
func Router(c *config.Config, node sm.NodeID, workers []sm.WorkerID, source route.Source, policy route.Policy, m *shardmap.Map) route.Config {
	// Each router draws replicas from its own stream, seeded by the run's
	// seed and its name, so routers do not all draw the same replicas.
	h := sha256.Sum256([]byte("cairn/router/replica-choice/" + strconv.FormatUint(c.Seed, 10) + "/" + string(node)))
	return route.Config{
		Namespace: Namespace(c), Workers: workers, Source: source, Policy: policy,
		SegmentLen: c.Index.SegmentLen, Parallelism: c.Router.Lookup.Parallelism,
		Timeout: Ms(c.Router.Lookup.TimeoutMs), Map: m,
		ReplicaChoice: route.ReplicaChoice(c.Router.Lookup.ReplicaChoice), ChoiceSeed: binary.LittleEndian.Uint64(h[:8]),
		CacheTTL: Ms(c.Router.Lookup.CacheTTLMs), CacheEntries: c.Router.Lookup.CacheEntries,
		BatchByShard:  c.Router.Lookup.BatchByShard,
		HedgeQuantile: c.Router.Lookup.HedgeAfterQuantile, MaxFreeze: Ms(c.Membership.MaxFreezeMs),
		ApproxCapacity: c.Fleet.CapacityBlocks, Replica: Replica(c, 0, 1),
	}
}

// IndexMap returns the shard map a live deployment of c publishes at
// epoch: index.shards shards of replica nodes, or, for policy
// "full_replica", one shard whose replicas are the routers, since every
// router holds the whole index and every agent feeds every router.
func IndexMap(c *config.Config, epoch uint64) (*shardmap.Map, error) {
	if c.Router.Policy == "full_replica" {
		routers := make([]sm.NodeID, c.Router.Replicas)
		for i := range routers {
			routers[i] = RouterNode(i + 1)
		}
		return shardmap.Single(epoch, routers...), nil
	}
	return shardmap.PerShard(epoch, ReplicaCounts(c, c.Index.Shards), c.Index.VnodesPerNode, ReplicaNode)
}

// ReplicaCounts returns the number of replicas of each of n shards.
func ReplicaCounts(c *config.Config, n int) []int {
	counts := make([]int, n)
	for s := range counts {
		counts[s] = c.Index.ReplicasOf(s)
	}
	return counts
}

// Ms converts configured milliseconds to a duration.
func Ms(ms float64) time.Duration { return time.Duration(ms * float64(time.Millisecond)) }

// S converts configured seconds to a duration.
func S(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

// Us converts configured microseconds to a duration.
func Us(us float64) time.Duration { return time.Duration(us * float64(time.Microsecond)) }

// Node names, shared by the simulator and the deployment so that shard
// maps, logs and results name components the same way in both.

// ReplicaNode names replica r of shard s.
func ReplicaNode(s, r int) sm.NodeID {
	return sm.NodeID("replica-" + strconv.Itoa(s) + "-" + strconv.Itoa(r))
}

// RouterNode names router i, counted from 1.
func RouterNode(i int) sm.NodeID { return sm.NodeID("router-" + strconv.Itoa(i)) }

// AgentNode names worker w's agent.
func AgentNode(w sm.WorkerID) sm.NodeID {
	return sm.NodeID("agent-" + strconv.FormatUint(uint64(w), 10))
}

// Cells splits the configured workers into the groups that routers serve:
// one group of every worker, except for policy "cells", which splits them
// into router.cells contiguous groups of sizes differing by at most one.
func Cells(c *config.Config) [][]sm.WorkerID {
	ws := Workers(c)
	if c.Router.Policy != "cells" {
		return [][]sm.WorkerID{ws}
	}
	n := c.Router.Cells
	out := make([][]sm.WorkerID, n)
	for i := range n {
		out[i] = ws[i*len(ws)/n : (i+1)*len(ws)/n]
	}
	return out
}

// CellOf returns the cell, of n, that a request whose first block key is
// head goes to: a front door can compute it from the prompt alone, and
// every request sharing that first block lands in the same cell.
func CellOf(head keys.BlockKey, n int) int {
	return int(binary.LittleEndian.Uint64(head[8:]) % uint64(n))
}
