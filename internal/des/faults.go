package des

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/ritikmahy5/cairn/internal/agent"
	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/detrand"
	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/setup"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sim"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// clientRetry is how long a client waits before sending a request again
// when it never reached its worker.
const clientRetry = 100 * time.Millisecond

// FaultStats counts what the injected faults did.
type FaultStats struct {
	MessagesDropped, MessagesDelayed, EngineEventsLost uint64
	// EngineEventGaps counts losses an agent could notice: events lost
	// between two that reached the same agent. Events lost before an
	// agent's first one leave no gap; they can only be stores it never
	// learns of, which costs reuse but never claims a block.
	EngineEventGaps                                uint64
	WorkerRestarts, AgentRestarts, ReplicaRestarts int
	CacheClears, Reshards                          int
}

// injector applies a run's configured faults. A nil injector injects
// nothing, so the runner can call it unconditionally.
type injector struct {
	r   *runner
	rng *rand.Rand
	// links are the link rules; active ones apply to every message.
	links []*linkRule
	// lossy maps a worker to the probability that its engine events are
	// lost, while engine_event_loss is active for it.
	lossy map[int]float64
	// heard marks workers whose current agent has received an event, and
	// gap those that have lost one since.
	heard, gap map[int]bool
	// down marks workers whose agents are stopped.
	down map[int]bool
	// cold marks workers whose agents may know less than the workers hold
	// (a cleared cache, lost events, a restarted agent): the audit then
	// checks the agent's view is a subset of the worker's cache.
	cold  map[int]bool
	stats FaultStats
}

type linkRule struct {
	kind     string
	from, to string
	p        float64
	delay    time.Duration
	active   bool
}

func newInjector(r *runner, streams *detrand.Streams) (*injector, error) {
	if len(r.cfg.Faults) == 0 {
		return nil, nil
	}
	in := &injector{r: r, rng: streams.Stream(detrand.StreamFaults), lossy: map[int]float64{}, down: map[int]bool{}, cold: map[int]bool{},
		heard: map[int]bool{}, gap: map[int]bool{}}
	for i, f := range r.cfg.Faults {
		if f.Kind == "replica_restart" && in.replicaIndex(f.Node) == nil {
			return nil, fmt.Errorf("des: faults[%d]: no index replica named %q in this run", i, f.Node)
		}
	}
	return in, nil
}

// schedule puts every fault's start and end on the scheduler.
func (in *injector) schedule() {
	if in == nil {
		return
	}
	r := in.r
	for i := range r.cfg.Faults {
		f := r.cfg.Faults[i]
		at, until := sm.Time(0).Add(setup.S(f.AtS)), sm.Time(0).Add(setup.S(f.UntilS))
		label := fmt.Sprintf("fault %d %s", i, f.Kind)
		switch f.Kind {
		case "link_loss", "partition", "link_delay":
			rule := &linkRule{kind: f.Kind, from: f.From, to: f.To, p: f.Probability, delay: setup.Ms(f.DelayMs)}
			in.links = append(in.links, rule)
			r.sched.At(at, label, func(sm.Time) { rule.active = true })
			r.sched.At(until, label+" heals", func(sm.Time) { rule.active = false })
		case "worker_crash":
			r.sched.At(at, label, func(now sm.Time) {
				for _, w := range in.pick(f) {
					r.crash(now, w)
				}
			})
		case "worker_restart":
			var ws []int
			r.sched.At(at, label, func(now sm.Time) {
				ws = in.pick(f)
				for _, w := range ws {
					r.crash(now, w)
				}
			})
			r.sched.At(until, label+" restarts", func(sm.Time) {
				for _, w := range ws {
					in.restartWorker(w)
				}
			})
		case "cache_clear":
			r.sched.At(at, label, func(sm.Time) {
				for _, w := range in.pick(f) {
					if _, dead := r.crashed[w]; dead {
						continue
					}
					in.stats.CacheClears++
					in.cold[w] = true
					r.workerOutput(w, r.workers[w-1].ClearCache())
				}
			})
		case "agent_restart":
			var ws []int
			r.sched.At(at, label, func(sm.Time) {
				ws = in.pick(f)
				for _, w := range ws {
					in.down[w] = true
					r.nodes[agentNode(w)].dead = true
				}
			})
			r.sched.At(until, label+" restarts", func(sm.Time) {
				for _, w := range ws {
					in.restartAgent(w)
				}
			})
		case "engine_event_loss":
			var ws []int
			r.sched.At(at, label, func(sm.Time) {
				ws = in.pick(f)
				for _, w := range ws {
					in.lossy[w] = f.Probability
				}
			})
			r.sched.At(until, label+" heals", func(sm.Time) {
				for _, w := range ws {
					delete(in.lossy, w)
				}
			})
		case "replica_restart":
			r.sched.At(at, label, func(sm.Time) { r.nodes[sm.NodeID(f.Node)].dead = true })
			r.sched.At(until, label+" restarts", func(now sm.Time) { in.restartReplica(now, f.Node) })
		case "reshard":
			r.sched.At(at, label, func(now sm.Time) { in.reshard(now, f) })
		case "registry_down":
			r.sched.At(at, label, func(sm.Time) { r.nodes[registryNode].dead = true })
			r.sched.At(until, label+" heals", func(now sm.Time) {
				r.nodes[registryNode].dead = false
				r.registry.Resume(now)
				r.wake(r.nodes[registryNode])
			})
		}
	}
}

// pick returns the workers a fault affects: those it names, or Count
// drawn from the fault stream, or every worker.
func (in *injector) pick(f config.Fault) []int {
	if len(f.Workers) > 0 {
		return slices.Clone(f.Workers)
	}
	n := len(in.r.workers)
	if f.Count == 0 {
		ws := make([]int, n)
		for i := range ws {
			ws[i] = i + 1
		}
		return ws
	}
	perm := in.rng.Perm(n)[:f.Count]
	ws := make([]int, len(perm))
	for i, p := range perm {
		ws[i] = p + 1
	}
	slices.Sort(ws)
	return ws
}

// matches reports whether node belongs to pattern: a group, a node name,
// or a name prefix ending in *.
func matches(pattern string, node sm.NodeID) bool {
	n := string(node)
	switch pattern {
	case "agents":
		return strings.HasPrefix(n, "agent-")
	case "replicas":
		return strings.HasPrefix(n, "replica-")
	case "routers":
		return strings.HasPrefix(n, "router-")
	case "workers":
		return strings.HasPrefix(n, "worker-")
	case "registry":
		return node == registryNode
	}
	if prefix, ok := strings.CutSuffix(pattern, "*"); ok {
		return strings.HasPrefix(n, prefix)
	}
	return n == pattern
}

// link decides the fate of one message: dropped, or delayed by how much.
func (in *injector) link(from, to sm.NodeID) (drop bool, delay time.Duration) {
	if in == nil {
		return false, 0
	}
	for _, l := range in.links {
		if !l.active {
			continue
		}
		forward := matches(l.from, from) && matches(l.to, to)
		switch l.kind {
		case "partition":
			if forward || matches(l.from, to) && matches(l.to, from) {
				in.stats.MessagesDropped++
				return true, 0
			}
		case "link_loss":
			if forward && in.rng.Float64() < l.p {
				in.stats.MessagesDropped++
				return true, 0
			}
		case "link_delay":
			if forward {
				delay += l.delay
			}
		}
	}
	if delay > 0 {
		in.stats.MessagesDelayed++
	}
	return false, delay
}

func (in *injector) agentDown(w int) bool { return in != nil && in.down[w] }

// loseEvent decides whether one of worker w's engine events is lost.
func (in *injector) loseEvent(w int) bool {
	if in == nil {
		return false
	}
	p, ok := in.lossy[w]
	if !ok || in.rng.Float64() >= p {
		return false
	}
	in.stats.EngineEventsLost++
	in.cold[w] = true
	in.gap[w] = in.heard[w]
	return true
}

// delivered records that one of worker w's engine events reached its agent.
func (in *injector) delivered(w int) {
	if in == nil {
		return
	}
	if in.gap[w] {
		in.stats.EngineEventGaps++
	}
	in.heard[w], in.gap[w] = true, false
}

func (in *injector) isCold(w int) bool { return in != nil && in.cold[w] }

// restartWorker brings a crashed worker back with an empty cache, and its
// agent with it as the worker's next incarnation.
func (in *injector) restartWorker(w int) {
	r := in.r
	if _, dead := r.crashed[w]; !dead {
		return
	}
	delete(r.crashed, w)
	in.stats.WorkerRestarts++
	r.workers[w-1] = sim.NewWorker(r.workerCfgs[w-1])
	in.newAgent(w)
	r.nodes[workerNode(w)].dead = false
	r.wake(r.nodes[workerNode(w)])
}

// restartAgent brings a stopped agent back as the worker's next
// incarnation. It knows nothing of what the worker already holds.
func (in *injector) restartAgent(w int) {
	if !in.down[w] {
		return
	}
	delete(in.down, w)
	in.stats.AgentRestarts++
	in.cold[w] = true
	in.newAgent(w)
}

func (in *injector) newAgent(w int) {
	r := in.r
	cfg := r.agentCfgs[w-1]
	cfg.WorkerEpoch = r.agents[w-1].WorkerEpoch() + 1
	r.agentCfgs[w-1] = cfg
	r.agents[w-1] = agent.New(cfg)
	in.heard[w], in.gap[w] = false, false
	n := r.nodes[agentNode(w)]
	n.dead = false
	r.wake(n)
}

// replicaIndex returns the shard and replica position of the named index
// replica, or nil.
func (in *injector) replicaIndex(node string) *[2]int {
	for s, reps := range in.r.replicas {
		for i := range reps {
			if string(replicaNode(s, i)) == node {
				return &[2]int{s, i}
			}
		}
	}
	return nil
}

// restartReplica replaces a stopped replica with an empty one, which the
// agents' digest offers then rebuild. It is cold until one digest period
// has passed and it has caught up with every worker it has heard from, so
// routers prefer its warm peers meanwhile. A node that re-sharding has
// retired comes back serving nothing.
func (in *injector) restartReplica(now sm.Time, node string) {
	r := in.r
	in.stats.ReplicaRestarts++
	h := r.hosts[sm.NodeID(node)]
	if at := in.replicaIndex(node); at != nil {
		rc := setup.Replica(r.cfg, uint32(at[0]), r.mapNow.Epoch())
		rc.Cold, rc.WarmFrom, rc.Notify = true, now.Add(setup.S(r.cfg.Index.AntiEntropyIntervalS)), r.routerIDs
		rep := index.NewReplica(rc)
		r.replicas[at[0]][at[1]] = rep
		h = index.NewHost(rep) // a restart loses every epoch it served
		r.hosts[sm.NodeID(node)] = h
	}
	for _, e := range h.Epochs() {
		if e != r.mapNow.Epoch() {
			h.Drop(e, r.mapNow.Epoch())
		}
	}
	n := r.nodes[sm.NodeID(node)]
	n.dead = false
	r.wake(n)
}

// reshard publishes a shard map of f.Shards shards. Every index node of it
// gets an empty, cold replica for the new epoch (nodes for new shards are
// created), agents follow the new map at once and routers f.DelayMs later;
// after index.reshard_grace_s the old epoch is dropped everywhere.
func (in *injector) reshard(now sm.Time, f config.Fault) {
	r := in.r
	c := r.cfg
	old := r.mapNow
	// Hot shards keep their extra replicas under the new map's shard ids.
	counts := setup.ReplicaCounts(c, f.Shards)
	m, err := shardmap.PerShard(old.Epoch()+1, counts, c.Index.VnodesPerNode, replicaNode)
	if err != nil {
		r.fail(err)
		return
	}
	in.stats.Reshards++
	grid := make([][]*index.Replica, f.Shards)
	for s := range f.Shards {
		for i := range counts[s] {
			rc := setup.Replica(c, uint32(s), m.Epoch())
			// Warm no earlier than one digest period from now, when every
			// agent has offered the new owners its keys.
			rc.Cold, rc.WarmFrom, rc.Notify = true, now.Add(setup.S(c.Index.AntiEntropyIntervalS)), r.routerIDs
			rep := index.NewReplica(rc)
			grid[s] = append(grid[s], rep)
			if err := r.addHost(replicaNode(s, i), rep); err != nil {
				r.fail(err)
				return
			}
			r.wake(r.nodes[replicaNode(s, i)])
		}
	}
	r.replicas, r.mapNow = grid, m
	for i := range r.agents {
		if err := r.agents[i].Follow(m); err != nil {
			r.fail(err)
			return
		}
		r.agentCfgs[i].Map = m // a restarted agent follows only the new map
		r.wake(r.nodes[agentNode(i+1)])
	}
	r.sched.After(setup.Ms(f.DelayMs), "routers learn the new map", func(sm.Time) {
		for i, rt := range r.routers {
			if err := rt.Prepare(m); err != nil {
				r.fail(err)
				return
			}
			r.wake(r.nodes[routerNode(i+1)])
		}
	})
	r.sched.After(setup.S(c.Index.ReshardGraceS), "old map dropped", func(sm.Time) {
		for _, h := range r.hosts {
			h.Drop(old.Epoch(), m.Epoch())
		}
		for i := range r.agents {
			r.agents[i].Retire(old.Epoch())
		}
	})
}

// Stats returns what the faults did.
func (in *injector) Stats() FaultStats {
	if in == nil {
		return FaultStats{}
	}
	return in.stats
}
