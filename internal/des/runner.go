package des

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/ritikmahy5/cairn/internal/agent"
	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/detrand"
	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/membership"
	"github.com/ritikmahy5/cairn/internal/results"
	"github.com/ritikmahy5/cairn/internal/route"
	"github.com/ritikmahy5/cairn/internal/setup"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sim"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// nowhere receives the mutations of baselines that have no index.
const nowhere sm.NodeID = "nowhere"

// registryNode holds the worker leases.
const registryNode sm.NodeID = "registry"

// drainLimit is how long, in virtual time after the last request
// completes, the index may take to settle before the run is declared stuck.
const drainLimit = time.Minute

// RunOutput is what a simulation run produced besides its request records.
type RunOutput struct {
	Requests       int
	Events         uint64
	EventLogSHA256 string
	Invariants     []results.Invariant
	Network        NetworkStats
	Rejected       int
	// Mooncake is set when the workload was a trace.
	Mooncake *sim.MooncakeStats
	// Shards describes the load on each index replica.
	Shards []ShardStats
	// Retries counts requests sent again because their worker had died.
	Retries int
	// Hedges counts second lookups the routers sent to slow segments.
	Hedges uint64
	// LookupsSent counts the lookup calls routers sent, hedges and retries
	// included, and SegmentsSent the segments those calls carried: equal
	// unless lookups are batched by shard.
	LookupsSent, SegmentsSent uint64
	// Faults counts what injected faults did.
	Faults FaultStats
	// MapSwitches counts routers' moves to a new shard map, and
	// ForcedSwitches those made before every new shard was known warm.
	MapSwitches, ForcedSwitches uint64
	// ColdAnswers counts lookup answers from replicas still being rebuilt.
	ColdAnswers uint64
	// CacheHits and CacheMisses count segments the routers answered from
	// their segment caches and those they looked up with the cache on.
	CacheHits, CacheMisses uint64
	// FrozenDecisions were made by load alone while routers had heard no
	// membership heartbeat for longer than their maximum freeze.
	FrozenDecisions uint64
	// ReplicaLookups counts the lookups each index replica answered, and
	// ReplicaSnapshots the snapshots each applied.
	ReplicaLookups, ReplicaSnapshots map[sm.NodeID]uint64
	// AgentStats and ReplicaStats are the counters of every agent and of
	// every replica (routers' full replicas included), summed.
	AgentStats   agent.Stats
	ReplicaStats index.Stats
}

// Imbalance returns, for each of applied mutations, entries and lookups,
// the busiest shard's share relative to the mean shard (max/mean; 1 is
// perfectly even), using each shard's first replica. It is nil without an
// index.
func Imbalance(stats []ShardStats) map[string]float64 {
	type acc struct{ max, sum float64 }
	var applied, entries, lookups acc
	n := 0
	for _, s := range stats {
		if s.Replica != 0 {
			continue
		}
		n++
		for _, x := range []struct {
			a *acc
			v float64
		}{{&applied, float64(s.Applied)}, {&entries, float64(s.Entries)}, {&lookups, float64(s.Lookups)}} {
			x.a.sum += x.v
			x.a.max = max(x.a.max, x.v)
		}
	}
	if n == 0 {
		return nil
	}
	ratio := func(a acc) float64 {
		if a.sum == 0 {
			return 1
		}
		return a.max / (a.sum / float64(n))
	}
	return map[string]float64{"applied": ratio(applied), "entries": ratio(entries), "lookups": ratio(lookups)}
}

// ShardStats is one index replica's share of the work.
type ShardStats struct {
	Shard, Replica   int
	Keys, Entries    int
	Applied, Lookups uint64
}

// crash stops a worker, and its agent, at a time (simulated machine failure).
type crash struct {
	worker int
	at     sm.Time
}

// decisionAt records which worker a decision chose and when.
type decisionAt struct {
	worker sm.WorkerID
	at     sm.Time
}

// node is anything the runner delivers messages to and wakes up.
type node struct {
	id       sm.NodeID
	handle   func(now sm.Time, from sm.NodeID, m sm.Message)
	tick     func(now sm.Time)
	deadline func() (sm.Time, bool)
	wakeAt   sm.Time
	waiting  bool
	dead     bool // a crashed node drops messages and never ticks
}

type inflight struct {
	req    *sim.Request
	record results.RequestRecord
}

type runner struct {
	cfg     *config.Config
	sched   *Scheduler
	net     *Network
	ns      keys.Namespace
	nsID    keys.NamespaceID
	bs      int
	feed    bool // whether workers' cache events reach the index
	workers []*sim.Worker
	agents  []*agent.Agent
	// The configurations they were built from, for restarts.
	workerCfgs []sim.WorkerConfig
	agentCfgs  []agent.Config
	faults     *injector
	unsettled  error              // why the index never settled, if it did not
	replicas   [][]*index.Replica // [shard][replica] under the newest shard map
	// hosts are the index nodes; each serves one replica per shard-map
	// epoch it has not dropped.
	hosts     map[sm.NodeID]*index.Host
	routerIDs []sm.NodeID
	mapNow    *shardmap.Map // the newest shard map
	routers   []*route.Router
	// cells are the groups of workers and the routers serving them: one
	// group of everything, except under the cells baseline.
	cells   []cell
	nodes   map[sm.NodeID]*node
	src     sim.Source
	srcDone bool
	// followUps counts follow-up requests scheduled but not yet arrived.
	followUps int
	pending   map[uint64]*inflight // routed or running requests by id
	sink      results.Sink
	err       error
	out       RunOutput
	arrivals  int
	finished  int
	lastDone  sm.Time

	registry *membership.Registry
	grace    time.Duration
	crashes  []crash
	crashed  map[int]sm.Time         // worker -> crash time
	onWorker map[int]map[uint64]bool // requests delivered to a worker and not finished
	choices  []decisionAt
}

func agentNode(w int) sm.NodeID      { return setup.AgentNode(sm.WorkerID(w)) }
func workerNode(w int) sm.NodeID     { return sm.NodeID("worker-" + strconv.Itoa(w)) }
func routerNode(i int) sm.NodeID     { return setup.RouterNode(i) }
func replicaNode(s, r int) sm.NodeID { return setup.ReplicaNode(s, r) }

// Run executes one simulation run of cfg, which must be valid, in DES mode
// and without a sweep. Requests come from the synthetic generator, or from
// trace when the workload is a Mooncake trace. Every completed request is
// written to sink.
func Run(cfg *config.Config, trace io.Reader, sink results.Sink) (*RunOutput, error) {
	return runWith(cfg, trace, nil, sink)
}

// runWith is Run with an optional request source replacing the configured
// workload (for tests that need exactly known requests).
func runWith(cfg *config.Config, trace io.Reader, src sim.Source, sink results.Sink, crashes ...crash) (*RunOutput, error) {
	if cfg.Mode != config.ModeDES || len(cfg.Sweep) > 0 {
		return nil, errors.New("des: Run needs a single DES configuration (expand sweeps first)")
	}
	streams := detrand.NewStreams(cfg.Seed)
	r := &runner{cfg: cfg, sched: NewScheduler(), nodes: map[sm.NodeID]*node{}, pending: map[uint64]*inflight{}, sink: sink,
		crashes: crashes, crashed: map[int]sm.Time{}, onWorker: map[int]map[uint64]bool{}}
	if err := r.build(streams, trace); err != nil {
		return nil, err
	}
	if src != nil {
		r.src = src
	}
	r.run()
	if r.err != nil {
		return nil, r.err
	}
	r.out.Events = r.sched.Executed()
	sum := r.sched.LogHash()
	r.out.EventLogSHA256 = fmt.Sprintf("%x", sum)
	r.out.Network = r.net.Stats()
	r.out.Invariants = r.audit()
	r.out.Shards = r.shardStats()
	for _, rt := range r.routers {
		r.out.Hedges += rt.Stats().Hedges
		r.out.LookupsSent += rt.Stats().LookupsSent
		r.out.SegmentsSent += rt.Stats().SegmentsSent
	}
	for _, a := range r.agents {
		r.out.AgentStats = r.out.AgentStats.Plus(a.Stats())
	}
	r.out.Faults = r.faults.Stats()
	for _, rt := range r.routers {
		r.out.FrozenDecisions += rt.Stats().FrozenDecisions
		r.out.MapSwitches += rt.Stats().MapSwitches
		r.out.ForcedSwitches += rt.Stats().ForcedSwitches
		r.out.ColdAnswers += rt.Stats().ColdAnswers
		r.out.CacheHits += rt.Stats().CacheHits
		r.out.CacheMisses += rt.Stats().CacheMisses
	}
	r.out.ReplicaLookups, r.out.ReplicaSnapshots = map[sm.NodeID]uint64{}, map[sm.NodeID]uint64{}
	for s, reps := range r.replicas {
		for i, rep := range reps {
			r.out.ReplicaLookups[replicaNode(s, i)] = rep.Stats().Lookups
			r.out.ReplicaSnapshots[replicaNode(s, i)] = rep.Stats().Snapshots
		}
	}
	if r.feed {
		for _, view := range r.replicaViews() {
			for _, rep := range view {
				r.out.ReplicaStats = r.out.ReplicaStats.Plus(rep.Stats())
			}
		}
	}
	if m, ok := r.src.(*sim.Mooncake); ok {
		st := m.Stats()
		r.out.Mooncake = &st
	}
	return &r.out, nil
}

func (r *runner) build(streams *detrand.Streams, trace io.Reader) error {
	c := r.cfg
	r.ns = setup.Namespace(c)
	r.nsID, r.bs = r.ns.ID(), int(c.Namespace.BlockSize)

	net, err := NewNetwork(r.sched, streams.Stream(detrand.StreamNetwork), NetworkParams{
		Median: setup.Us(c.Network.Latency.MedianUs), P99: setup.Us(c.Network.Latency.P99Us),
		Loss: c.Network.Loss, Duplicate: c.Network.Duplicate, Reorder: c.Network.Reorder,
	})
	if err != nil {
		return err
	}
	r.net = net

	cost, err := sim.NewCostModel(c.Fleet.CostModel.AMs, c.Fleet.CostModel.BUsPerTok, c.Fleet.CostModel.CNsPerTok2, c.Fleet.CostModel.DUsPerCtxTok, c.Fleet.CostModel.TDecodeMs)
	if err != nil {
		return err
	}
	ids := setup.Workers(c)
	for _, id := range ids {
		wc := sim.WorkerConfig{
			ID: id, BlockSize: r.bs, CapacityBlocks: c.Fleet.CapacityBlocks, MaxConcurrency: c.Fleet.MaxConcurrency,
			Cost: cost, Namespace: r.nsID,
		}
		r.workerCfgs = append(r.workerCfgs, wc)
		r.workers = append(r.workers, sim.NewWorker(wc))
		w := int(id)
		// Requests reach a worker directly (see decided); its node only
		// completes request phases on time.
		// Closures look the worker up each time: a restart replaces it.
		r.addNode(&node{id: workerNode(w),
			tick:     func(now sm.Time) { r.workerOutput(w, r.workers[w-1].Advance(now)) },
			deadline: func() (sm.Time, bool) { return r.workers[w-1].NextTick() },
		})
	}

	// Each cell has router.replicas routers, numbered across cells.
	var routerIDs []sm.NodeID
	for i, ws := range setup.Cells(c) {
		cl := cell{workers: ws}
		for j := range c.Router.Replicas {
			cl.routers = append(cl.routers, i*c.Router.Replicas+j)
			routerIDs = append(routerIDs, routerNode(i*c.Router.Replicas+j+1))
		}
		r.cells = append(r.cells, cl)
	}
	r.grace = setup.Ms(c.Membership.GraceMs)
	r.registry = membership.NewRegistry(setup.Ms(c.Membership.LeaseTTLMs), setup.Ms(c.Membership.RenewMs), routerIDs)
	r.addNode(&node{id: registryNode,
		handle:   func(now sm.Time, from sm.NodeID, m sm.Message) { r.send(registryNode, r.registry.Handle(now, from, m)) },
		tick:     func(now sm.Time) { r.send(registryNode, r.registry.Tick(now)) },
		deadline: r.registry.NextTick,
	})
	// Where agents send mutations: the index shards for the sharded index,
	// every router for the full-replica design, nowhere otherwise (agents
	// then only report load).
	var shards *shardmap.Map
	cellMaps := make([]*shardmap.Map, len(r.cells))
	source, policy, err := setup.Policy(c, streams.Stream(detrand.StreamRouting))
	if err != nil {
		return err
	}
	switch source {
	case route.SourceIndex:
		r.feed = true
		counts := setup.ReplicaCounts(c, c.Index.Shards)
		shards, err = shardmap.PerShard(1, counts, c.Index.VnodesPerNode, replicaNode)
		if err != nil {
			return err
		}
		for s := range c.Index.Shards {
			var reps []*index.Replica
			for range counts[s] {
				reps = append(reps, index.NewReplica(setup.Replica(c, uint32(s), 1)))
			}
			r.replicas = append(r.replicas, reps)
		}
	case route.SourceFullReplica:
		r.feed = true
	default:
		shards = shardmap.Single(1, nowhere)
	}
	// A full-replica router holds the entries of the workers it serves, so
	// each cell's agents feed that cell's routers.
	for i, cl := range r.cells {
		cellMaps[i] = shards
		if source == route.SourceFullReplica {
			cellMaps[i] = shardmap.Single(1, r.routerNames(cl)...)
		}
	}

	for i, id := range ids {
		ci := r.cellOfWorker(id)
		ac := setup.Agent(c, id, 1, cellMaps[ci], r.routerNames(r.cells[ci]), registryNode)
		r.agentCfgs = append(r.agentCfgs, ac)
		r.agents = append(r.agents, agent.New(ac))
		r.addNode(&node{id: agentNode(int(id)),
			handle: func(now sm.Time, from sm.NodeID, m sm.Message) {
				r.send(agentNode(int(id)), r.agents[i].Handle(now, from, m))
			},
			tick:     func(now sm.Time) { r.send(agentNode(int(id)), r.agents[i].Tick(now)) },
			deadline: func() (sm.Time, bool) { return r.agents[i].NextTick() },
		})
	}
	r.hosts, r.routerIDs, r.mapNow = map[sm.NodeID]*index.Host{}, routerIDs, shards
	for s, reps := range r.replicas {
		for i, rep := range reps {
			if err := r.addHost(replicaNode(s, i), rep); err != nil {
				return err
			}
		}
	}
	for ri, name := range routerIDs {
		ci := ri / c.Router.Replicas
		rc := setup.Router(c, name, r.cells[ci].workers, source, policy, cellMaps[ci])
		rc.TrueMatch = func(w sm.WorkerID, chain []keys.BlockKey) int { return r.workers[w-1].PrefixMatch(chain, len(chain)) }
		rc.TrueLoad = func(w sm.WorkerID) (int64, int64) {
			l := r.workers[w-1].Load()
			return int64(l.Running) + int64(l.Queued), l.QueuedTokens
		}
		rt := route.New(rc)
		r.routers = append(r.routers, rt)
		r.addNode(&node{id: name,
			handle: func(now sm.Time, from sm.NodeID, m sm.Message) {
				d, e := rt.Handle(now, from, m)
				r.send(name, e)
				r.decided(name, d)
			},
			tick: func(now sm.Time) {
				d, e := rt.Tick(now)
				r.send(name, e)
				r.decided(name, d)
			},
			deadline: rt.NextTick,
		})
	}

	if r.faults, err = newInjector(r, streams); err != nil {
		return err
	}
	src, err := setup.Workload(c, streams, trace)
	if err != nil {
		return err
	}
	r.src = src
	return nil
}

func (r *runner) addNode(n *node) { r.nodes[n.id] = n }

// addHost makes name an index node serving rep, or adds rep's epoch to the
// node if it exists.
func (r *runner) addHost(name sm.NodeID, rep *index.Replica) error {
	if h := r.hosts[name]; h != nil {
		return h.Adopt(rep)
	}
	h := index.NewHost(rep)
	r.hosts[name] = h
	r.addNode(&node{id: name,
		handle:   func(now sm.Time, from sm.NodeID, m sm.Message) { r.send(name, r.hosts[name].Handle(now, from, m)) },
		tick:     func(now sm.Time) { r.send(name, r.hosts[name].Tick(now)) },
		deadline: func() (sm.Time, bool) { return r.hosts[name].NextTick() },
	})
	return nil
}

// send delivers state-machine messages over the network and keeps the
// sender's wake-up current.
func (r *runner) send(from sm.NodeID, envs []sm.Envelope) {
	for _, e := range envs {
		to, ok := r.nodes[e.To]
		if !ok {
			if e.To == nowhere {
				continue // agents of baselines without an index only report load
			}
			r.fail(fmt.Errorf("des: %s sent a message to unknown node %s", from, e.To))
			return
		}
		msg := e.Msg
		drop, delay := r.faults.link(from, e.To)
		if drop {
			continue
		}
		// Lease renewals and membership updates are the control plane: in a
		// deployment they are etcd leases and watches over TCP, which a lost
		// packet delays but does not drop. They get latency, not loss.
		control := from == registryNode || e.To == registryNode
		deliver := func() {
			r.net.Send(from, e.To, control, "msg "+string(from)+">"+string(e.To), func(now sm.Time) {
				if to.dead {
					return // delivered to a crashed machine
				}
				to.handle(now, from, msg)
				r.wake(to)
			})
		}
		if delay > 0 {
			r.sched.After(delay, "delayed "+string(from)+">"+string(e.To), func(sm.Time) { deliver() })
		} else {
			deliver()
		}
	}
	if n := r.nodes[from]; n != nil {
		r.wake(n)
	}
}

// wake schedules a node's tick at its next deadline, keeping at most one
// pending wake-up per node.
func (r *runner) wake(n *node) {
	if n.dead {
		return
	}
	next, ok := n.deadline()
	if !ok {
		return
	}
	next = max(next, r.sched.Now())
	if n.waiting && n.wakeAt <= next {
		return
	}
	n.wakeAt, n.waiting = next, true
	r.sched.At(next, "tick "+string(n.id), func(now sm.Time) {
		if !n.waiting || n.wakeAt != now {
			return // superseded by an earlier wake-up
		}
		if n.dead {
			// Crashed: forget the wake-up, or a restart would think one
			// was still pending and the node would never tick again.
			n.waiting = false
			return
		}
		n.waiting = false
		n.tick(now)
		if again, ok := n.deadline(); ok && again <= now {
			r.fail(fmt.Errorf("des: %s still reports deadline %v after ticking at %v", n.id, again, now))
			return
		}
		r.wake(n)
	})
}

func (r *runner) fail(err error) {
	if r.err == nil {
		r.err = err
	}
}

func (r *runner) run() {
	// Every node gets its first tick at time zero (agents register their
	// workers' leases), in a fixed order.
	for _, id := range slices.Sorted(maps.Keys(r.nodes)) {
		r.wake(r.nodes[id])
	}
	r.faults.schedule()
	for _, c := range r.crashes {
		r.sched.At(c.at, "crash "+strconv.Itoa(c.worker), func(now sm.Time) { r.crash(now, c.worker) })
	}
	r.scheduleNextArrival()
	interval := setup.Ms(r.cfg.Router.LoadSampleMs)
	end := sm.Time(0).Add(r.cfg.Duration())
	for i := range r.workers {
		// Stagger samples so workers do not all report at the same instant.
		first := sm.Time(0).Add(time.Duration(int64(interval) * int64(i) / int64(len(r.workers))))
		r.scheduleLoadSample(i, first, interval, end)
	}
	nextCheck := sm.Time(0)
	for r.err == nil && r.sched.Step() {
		done := r.finished == r.arrivals && r.srcDone && r.followUps == 0
		if !done || r.sched.Now() < nextCheck {
			continue
		}
		// The workload is complete: stop once the index has settled.
		// Leases are renewed forever, so the event queue never empties.
		nextCheck = r.sched.Now().Add(100 * time.Millisecond)
		if r.quiescent() {
			break
		}
		if r.sched.Now().Sub(r.lastDone) > drainLimit {
			var overflow, outOfRange uint64
			for _, a := range r.agents {
				overflow += a.Stats().BufferOverflow
				outOfRange += a.Stats().ReplayOutOfRange
			}
			// Not an error: the run happened and its records stand; the
			// index simply never converged, which the audit reports.
			r.unsettled = fmt.Errorf("index did not settle within %v of the last completion (%d events pending; "+
				"%d batches dropped from full replay buffers, %d replay requests out of range: without anti-entropy "+
				"a replica that lost a batch no buffer still holds cannot recover)",
				drainLimit, r.sched.Pending(), overflow, outOfRange)
			break
		}
	}
	if r.err == nil {
		if err := r.src.Err(); err != nil {
			r.fail(err)
		} else if r.finished != r.arrivals {
			rejected := 0
			for _, w := range r.workers {
				rejected += w.Rejected
			}
			r.fail(fmt.Errorf("des: %d of %d requests did not finish (%d too large for a worker's cache)",
				r.arrivals-r.finished, r.arrivals, rejected))
		}
	}
	r.out.Requests = r.finished
	for _, w := range r.workers {
		r.out.Rejected += w.Rejected
	}
}

// quiescent reports whether every live agent, replica and router has
// finished its protocol work.
func (r *runner) quiescent() bool {
	for i, a := range r.agents {
		if _, dead := r.crashed[i+1]; !dead && r.feed && !a.Quiescent() {
			return false
		}
	}
	for _, h := range r.hosts {
		if !h.Quiescent() {
			return false
		}
	}
	for _, rt := range r.routers {
		if !rt.Quiescent() {
			return false
		}
	}
	return true
}

// crash stops worker w and its agent. Requests it was serving are sent
// again by their clients, through a router.
func (r *runner) crash(now sm.Time, w int) {
	if _, already := r.crashed[w]; already {
		return
	}
	r.crashed[w] = now
	r.nodes[agentNode(w)].dead = true
	r.nodes[workerNode(w)].dead = true
	ids := slices.Sorted(maps.Keys(r.onWorker[w]))
	delete(r.onWorker, w)
	for _, id := range ids {
		r.retry(now, r.pending[id])
	}
}

// retry routes a request again after its worker failed it.
func (r *runner) retry(now sm.Time, f *inflight) {
	r.out.Retries++
	r.submit(now, f)
}

func (r *runner) scheduleNextArrival() {
	if r.srcDone {
		return
	}
	req, ok := r.src.Next()
	if !ok {
		if err := r.src.Err(); err != nil {
			r.fail(err)
		}
		r.srcDone = true
		return
	}
	r.sched.At(req.Arrival, "arrive", func(now sm.Time) {
		r.scheduleNextArrival()
		r.arrive(now, req)
	})
}

// arrive admits one request to the run and routes it.
func (r *runner) arrive(now sm.Time, req *sim.Request) {
	r.arrivals++
	f := &inflight{req: req, record: results.RequestRecord{
		Req: req.ID, ArriveNs: int64(now), Policy: r.cfg.Router.Policy,
		InputTokens: len(req.Prompt), FullBlocks: len(req.Keys),
	}}
	r.pending[req.ID] = f
	r.submit(now, f)
}

// submit sends a request to its router.
func (r *runner) submit(now sm.Time, f *inflight) {
	cl := r.cells[0]
	if len(r.cells) > 1 {
		// The cells front door: the prompt's first block picks the cell.
		ci := int(f.req.ID % uint64(len(r.cells)))
		if len(f.req.Keys) > 0 {
			ci = setup.CellOf(f.req.Keys[0], len(r.cells))
		}
		cl = r.cells[ci]
	}
	i := cl.routers[int(f.req.ID%uint64(len(cl.routers)))]
	name := routerNode(i + 1)
	f.record.Router = string(name)
	d, e := r.routers[i].Submit(now, route.Request{ID: f.req.ID, Tokens: f.req.Prompt})
	r.send(name, e)
	r.decided(name, d)
}

func (r *runner) scheduleLoadSample(i int, at sm.Time, interval time.Duration, end sm.Time) {
	if at > end {
		return
	}
	r.sched.At(at, "load "+strconv.Itoa(i+1), func(now sm.Time) {
		if _, dead := r.crashed[i+1]; dead {
			return
		}
		name := agentNode(i + 1)
		r.send(name, r.agents[i].ReportLoad(now, r.workers[i].Load()))
		r.scheduleLoadSample(i, now.Add(interval), interval, end)
	})
}

// decided records routing decisions and forwards the requests to their
// workers.
func (r *runner) decided(router sm.NodeID, ds []route.Decision) {
	for _, d := range ds {
		f := r.pending[d.RequestID]
		if d.NoLiveWorker {
			r.fail(fmt.Errorf("des: request %d: every worker's lease has expired, nowhere to route it", d.RequestID))
			return
		}
		r.choices = append(r.choices, decisionAt{worker: d.Worker, at: d.Decided})
		f.record.DecideNs = int64(d.Decided)
		f.record.LookupNs = int64(d.Decided.Sub(d.Submitted))
		f.record.Worker = uint32(d.Worker)
		f.record.ClaimedBlocks = d.Claimed
		f.record.SegmentsQueried, f.record.SegmentsFailed, f.record.Hedged = d.SegmentsQueried, d.SegmentsFailed, d.Hedged
		limit := keys.ReusableBlocks(len(f.req.Prompt), r.bs)
		f.record.OracleBlocks = 0
		for i, w := range r.workers {
			if _, dead := r.crashed[i+1]; !dead {
				f.record.OracleBlocks = max(f.record.OracleBlocks, w.PrefixMatch(f.req.Keys, limit))
			}
		}
		w := int(d.Worker)
		if drop, _ := r.faults.link(router, workerNode(w)); drop {
			// The request never reaches the worker; the client times out
			// and sends it again.
			r.sched.After(clientRetry, "client retry", func(now sm.Time) { r.retry(now, f) })
			continue
		}
		r.net.Send(router, workerNode(w), true, "request "+strconv.Itoa(w), func(now sm.Time) {
			if _, dead := r.crashed[w]; dead {
				// The worker died before the request arrived: the client
				// sees the failure and sends it again.
				f.record.DeadWorkerChosen = true
				r.retry(now, f)
				return
			}
			if r.onWorker[w] == nil {
				r.onWorker[w] = map[uint64]bool{}
			}
			r.onWorker[w][f.req.ID] = true
			worker := r.workers[w-1]
			before := worker.Rejected
			out := worker.Admit(now, f.req)
			if worker.Rejected > before {
				r.fail(fmt.Errorf("des: request %d needs %d+%d tokens, more than a worker's cache of %d blocks of %d",
					f.req.ID, len(f.req.Prompt), len(f.req.Output), r.cfg.Fleet.CapacityBlocks, r.bs))
				return
			}
			r.workerOutput(w, out)
		})
	}
}

// workerOutput passes a worker's cache events to its agent, completes
// request records, and keeps the worker's wake-up current.
func (r *runner) workerOutput(w int, out sim.Output) {
	now := r.sched.Now()
	a := r.agents[w-1]
	if r.feed && !r.faults.agentDown(w) {
		for _, ev := range out.Events {
			if r.faults.loseEvent(w) {
				continue // lost on the way from the engine to the agent
			}
			r.faults.delivered(w)
			r.send(agentNode(w), a.OnEngineEvent(now, ev))
		}
	}
	for _, s := range out.Started {
		f := r.pending[s.Request.ID]
		f.record.StartNs, f.record.TrueBlocks = int64(s.At), s.TrueBlocks
	}
	for _, fin := range out.Finished {
		f := r.pending[fin.Request.ID]
		f.record.FirstTokenNs, f.record.DoneNs = int64(fin.FirstToken), int64(fin.Done)
		delete(r.pending, fin.Request.ID)
		delete(r.onWorker[w], fin.Request.ID)
		r.finished++
		r.lastDone = fin.Done
		if err := r.sink.Write(f.record); err != nil {
			r.fail(err)
		}
		if fu, ok := r.src.(sim.FollowUps); ok {
			if next, ok := fu.FollowUp(fin.Request.ID, fin.Done); ok {
				r.followUps++
				r.sched.At(max(next.Arrival, now), "follow-up", func(now sm.Time) {
					r.followUps--
					r.arrive(now, next)
				})
			}
		}
	}
	r.wake(r.nodes[workerNode(w)])
}

// audit checks the invariants that must hold once the run has quiesced.
func (r *runner) audit() []results.Invariant {
	var inv []results.Invariant
	add := func(name string, err error) {
		i := results.Invariant{Name: name, Passed: err == nil}
		if err != nil {
			i.Detail = err.Error()
		}
		inv = append(inv, i)
	}

	add("settled", r.unsettled)

	var accounting error
	for _, w := range r.workers {
		if err := w.Check(); err != nil && accounting == nil {
			accounting = err
		}
	}
	add("worker-accounting", accounting)

	// Dead-worker exclusion: no decision chose a worker more than the grace
	// period after its lease expired.
	var exclusion error
	for _, c := range r.choices {
		if expired, ok := r.registry.ExpiredAt(c.worker); ok && c.at > expired.Add(r.grace) && exclusion == nil {
			exclusion = fmt.Errorf("worker %d chosen at %v, its lease expired at %v (grace %v)", c.worker, c.at, expired, r.grace)
		}
	}
	add("dead-worker-exclusion", exclusion)

	if !r.feed {
		return inv
	}
	var tracks error
	for i, a := range r.agents {
		if _, dead := r.crashed[i+1]; dead {
			continue // a crashed worker's cache and agent are gone
		}
		got := map[keys.BlockKey]bool{}
		for k := range a.Resident() {
			got[k] = true
		}
		cached := r.workers[i].CachedKeys()
		if r.faults.isCold(i + 1) {
			// The agent may know less than the worker holds, never more,
			// once it has seen the worker's latest event (a lost final
			// event shows only when the next one arrives).
			if a.EngineSeq() != r.workers[i].LastSeq() {
				continue
			}
			for _, k := range slices.SortedFunc(maps.Keys(got), keys.Compare) {
				if !cached[k] && tracks == nil {
					tracks = fmt.Errorf("worker %d: agent tracks key %s the worker does not hold", i+1, k)
				}
			}
			continue
		}
		if !maps.Equal(got, cached) && tracks == nil {
			tracks = fmt.Errorf("worker %d: agent tracks %d keys, worker caches %d", i+1, len(got), len(cached))
		}
		if s := a.Stats(); (s.UnknownParent > 0 || s.UnknownBlock > 0 || s.InvalidEvents > 0) && tracks == nil {
			tracks = fmt.Errorf("worker %d: agent could not follow %d events", i+1, s.UnknownParent+s.UnknownBlock+s.InvalidEvents)
		}
	}
	add("agent-tracks-worker", tracks)

	// Convergence: each worker's live entries, over all shards, equal its
	// agent's resident set; every replica of a shard agrees; stream order
	// was never broken.
	var conv, order error
	views := r.replicaViews()
	for i, a := range r.agents {
		w := sm.WorkerID(i + 1)
		if _, dead := r.crashed[i+1]; dead {
			// Its entries stay until the index collects dead workers; routers
			// exclude it through membership instead.
			continue
		}
		union := map[keys.BlockKey]uint8{}
		for _, shard := range views {
			first := shard[0].LiveKeys(w)
			for _, rep := range shard[1:] {
				if !maps.Equal(first, rep.LiveKeys(w)) && conv == nil {
					conv = fmt.Errorf("worker %d: replicas of one shard disagree", w)
				}
			}
			maps.Copy(union, first)
		}
		if !maps.Equal(union, a.Resident()) && conv == nil {
			conv = fmt.Errorf("worker %d: index reports %d live keys, agent holds %d", w, len(union), len(a.Resident()))
		}
	}
	for _, shard := range views {
		for _, rep := range shard {
			if n := rep.Stats().OutOfOrder; n > 0 && order == nil {
				order = fmt.Errorf("%d mutations applied out of order", n)
			}
		}
	}
	add("convergence", conv)
	add("stream-order", order)

	// Digest upkeep: every replica's incremental digests equal digests
	// recomputed from its entries, or anti-entropy would compare garbage.
	var digests error
	for _, view := range views {
		for _, rep := range view {
			if err := rep.CheckDigests(); err != nil && digests == nil {
				digests = err
			}
		}
	}
	add("digest-upkeep", digests)

	// Key ownership (fencing at key level): every live key a replica of the
	// newest map holds belongs to that replica's shard, by the segment head
	// the agents know for it.
	if len(r.replicas) > 0 {
		heads := map[keys.BlockKey]keys.BlockKey{}
		for _, a := range r.agents {
			maps.Copy(heads, a.Heads())
		}
		var owned error
		for s, reps := range r.replicas {
			for _, rep := range reps {
				for _, w := range setup.Workers(r.cfg) {
					for _, k := range slices.SortedFunc(maps.Keys(rep.LiveKeys(w)), keys.Compare) {
						if h, known := heads[k]; known && r.mapNow.Owner(h).ID != uint32(s) && owned == nil {
							owned = fmt.Errorf("shard %d (map epoch %d) holds key %s, which shard %d owns",
								s, r.mapNow.Epoch(), k, r.mapNow.Owner(h).ID)
						}
					}
				}
			}
		}
		add("key-ownership", owned)
	}
	return inv
}

// shardStats reports every index replica's share of the work.
func (r *runner) shardStats() []ShardStats {
	if !r.feed {
		return nil // baselines without an index
	}
	var out []ShardStats
	for s, shard := range r.replicaViews() {
		for i, rep := range shard {
			k, e := rep.Size()
			st := rep.Stats()
			out = append(out, ShardStats{Shard: s, Replica: i, Keys: k, Entries: e, Applied: st.Applied, Lookups: st.Lookups})
		}
	}
	return out
}

// replicaViews returns the replicas holding the index, grouped by shard.
func (r *runner) replicaViews() [][]*index.Replica {
	if len(r.replicas) > 0 {
		return r.replicas
	}
	// Full replicas: each cell's routers are the replicas of its entries.
	var views [][]*index.Replica
	for _, cl := range r.cells {
		var reps []*index.Replica
		for _, i := range cl.routers {
			reps = append(reps, r.routers[i].Replica())
		}
		views = append(views, reps)
	}
	return views
}

// cell is a group of workers and the routers (indices into runner.routers)
// that serve them.
type cell struct {
	workers []sm.WorkerID
	routers []int
}

func (r *runner) routerNames(cl cell) []sm.NodeID {
	names := make([]sm.NodeID, len(cl.routers))
	for i, ri := range cl.routers {
		names[i] = routerNode(ri + 1)
	}
	return names
}

func (r *runner) cellOfWorker(w sm.WorkerID) int {
	for i, cl := range r.cells {
		if w >= cl.workers[0] && w <= cl.workers[len(cl.workers)-1] {
			return i
		}
	}
	panic(fmt.Sprintf("des: worker %d is in no cell", w))
}
