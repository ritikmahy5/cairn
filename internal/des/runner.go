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
	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/membership"
	"github.com/ritikmahy5/cairn/internal/results"
	"github.com/ritikmahy5/cairn/internal/route"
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
	cfg      *config.Config
	sched    *Scheduler
	net      *Network
	ns       keys.Namespace
	nsID     keys.NamespaceID
	bs       int
	feed     bool // whether workers' cache events reach the index
	workers  []*sim.Worker
	agents   []*agent.Agent
	replicas [][]*index.Replica // [shard][replica]
	routers  []*route.Router
	nodes    map[sm.NodeID]*node
	src      sim.Source
	srcDone  bool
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

func agentNode(w int) sm.NodeID  { return sm.NodeID("agent-" + strconv.Itoa(w)) }
func workerNode(w int) sm.NodeID { return sm.NodeID("worker-" + strconv.Itoa(w)) }
func routerNode(i int) sm.NodeID { return sm.NodeID("router-" + strconv.Itoa(i)) }
func replicaNode(s, r int) sm.NodeID {
	return sm.NodeID("replica-" + strconv.Itoa(s) + "-" + strconv.Itoa(r))
}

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
	streams := NewStreams(cfg.Seed)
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
	if m, ok := r.src.(*sim.Mooncake); ok {
		st := m.Stats()
		r.out.Mooncake = &st
	}
	return &r.out, nil
}

func (r *runner) build(streams *Streams, trace io.Reader) error {
	c := r.cfg
	r.ns = keys.Namespace{
		ModelID: c.Namespace.ModelID, ModelRevision: c.Namespace.ModelRevision, KVLayout: c.Namespace.KVLayout,
		BlockSize: c.Namespace.BlockSize, LoRAID: c.Namespace.LoRAID, TenantSalt: []byte(c.Namespace.TenantSalt),
	}
	r.nsID, r.bs = r.ns.ID(), int(c.Namespace.BlockSize)

	net, err := NewNetwork(r.sched, streams.Stream(StreamNetwork), NetworkParams{
		Median: usToDuration(c.Network.Latency.MedianUs), P99: usToDuration(c.Network.Latency.P99Us),
		Loss: c.Network.Loss, Duplicate: c.Network.Duplicate, Reorder: c.Network.Reorder,
	})
	if err != nil {
		return err
	}
	r.net = net

	cost, err := sim.NewCostModel(c.Fleet.CostModel.AMs, c.Fleet.CostModel.BUsPerTok, c.Fleet.CostModel.CNsPerTok2, c.Fleet.CostModel.TDecodeMs)
	if err != nil {
		return err
	}
	ids := make([]sm.WorkerID, c.Fleet.Workers)
	for i := range ids {
		ids[i] = sm.WorkerID(i + 1)
	}
	for _, id := range ids {
		worker := sim.NewWorker(sim.WorkerConfig{
			ID: id, BlockSize: r.bs, CapacityBlocks: c.Fleet.CapacityBlocks, MaxConcurrency: c.Fleet.MaxConcurrency,
			Cost: cost, Namespace: r.nsID,
		})
		r.workers = append(r.workers, worker)
		w := int(id)
		// Requests reach a worker directly (see decided); its node only
		// completes request phases on time.
		r.addNode(&node{id: workerNode(w),
			tick:     func(now sm.Time) { r.workerOutput(w, worker.Advance(now)) },
			deadline: worker.NextTick,
		})
	}

	routerIDs := make([]sm.NodeID, c.Router.Replicas)
	for i := range routerIDs {
		routerIDs[i] = routerNode(i + 1)
	}
	r.grace = msToDuration(c.Membership.GraceMs)
	r.registry = membership.NewRegistry(msToDuration(c.Membership.LeaseTTLMs), routerIDs)
	r.addNode(&node{id: registryNode,
		handle:   func(now sm.Time, from sm.NodeID, m sm.Message) { r.send(registryNode, r.registry.Handle(now, from, m)) },
		tick:     func(now sm.Time) { r.send(registryNode, r.registry.Tick(now)) },
		deadline: r.registry.NextTick,
	})
	replicaCfg := index.Config{
		Shard: 0, MapEpoch: 1, ReorderWindow: c.Index.ReorderWindow,
		ReplayRetry: msToDuration(c.Index.ReplayRetryMs), TombstoneGrace: sToDuration(c.Index.TombstoneGraceS),
	}

	// Where agents send mutations: the index shards for the sharded index,
	// every router for the full-replica design, nowhere otherwise (agents
	// then only report load).
	var shards *shardmap.Map
	source, policy, err := r.policy(streams)
	if err != nil {
		return err
	}
	switch source {
	case route.SourceIndex:
		r.feed = true
		shards, err = shardmap.Uniform(1, c.Index.Shards, c.Index.Replicas, c.Index.VnodesPerNode, replicaNode)
		if err != nil {
			return err
		}
		for s := range c.Index.Shards {
			var reps []*index.Replica
			for range c.Index.Replicas {
				rc := replicaCfg
				rc.Shard = uint32(s)
				reps = append(reps, index.NewReplica(rc))
			}
			r.replicas = append(r.replicas, reps)
		}
	case route.SourceFullReplica:
		r.feed = true
		shards = shardmap.Single(1, routerIDs...)
	default:
		shards = shardmap.Single(1, nowhere)
	}

	for i, id := range ids {
		r.agents = append(r.agents, agent.New(agent.Config{
			Worker: id, WorkerEpoch: 1, Namespace: r.ns, SegmentLen: c.Index.SegmentLen,
			Map: shards, Routers: routerIDs, MaxBatch: c.Index.Batch.MaxMutations,
			BatchDelay: msToDuration(c.Index.Batch.MaxDelayMs), ReplayBuffer: c.Index.ReplayBufferBatches,
			RetransmitAfter: msToDuration(c.Index.RetransmitMs),
			Registry:        registryNode, RenewEvery: msToDuration(c.Membership.RenewMs),
		}))
		a := r.agents[i]
		r.addNode(&node{id: agentNode(int(id)),
			handle:   func(now sm.Time, from sm.NodeID, m sm.Message) { r.send(agentNode(int(id)), a.Handle(now, from, m)) },
			tick:     func(now sm.Time) { r.send(agentNode(int(id)), a.Tick(now)) },
			deadline: a.NextTick,
		})
	}
	for s, reps := range r.replicas {
		for i, rep := range reps {
			name := replicaNode(s, i)
			r.addNode(&node{id: name,
				handle:   func(now sm.Time, from sm.NodeID, m sm.Message) { r.send(name, rep.Handle(now, from, m)) },
				tick:     func(now sm.Time) { r.send(name, rep.Tick(now)) },
				deadline: rep.NextTick,
			})
		}
	}
	for _, name := range routerIDs {
		rt := route.New(route.Config{
			Namespace: r.ns, Workers: ids, Source: source, Policy: policy,
			SegmentLen: c.Index.SegmentLen, Parallelism: c.Router.Lookup.Parallelism,
			Timeout: msToDuration(c.Router.Lookup.TimeoutMs), Map: shards,
			HedgeQuantile:  c.Router.Lookup.HedgeAfterQuantile,
			ApproxCapacity: c.Fleet.CapacityBlocks, Replica: replicaCfg,
			TrueMatch: func(w sm.WorkerID, chain []keys.BlockKey) int { return r.workers[w-1].PrefixMatch(chain, len(chain)) },
			TrueLoad: func(w sm.WorkerID) (int64, int64) {
				l := r.workers[w-1].Load()
				return int64(l.Running) + int64(l.Queued), l.QueuedTokens
			},
		})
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

	switch c.Workload.Kind {
	case "synthetic":
		syn := c.Workload.Synthetic
		gen, err := sim.NewSynthetic(sim.SyntheticParams{
			Rate: syn.Arrival.RatePerS, HighRate: syn.Arrival.HighRatePerS, MMPP: syn.Arrival.Process == "mmpp",
			MeanLow: sToDuration(syn.Arrival.MeanLowS), MeanHigh: sToDuration(syn.Arrival.MeanHighS),
			SystemPrompts: syn.SystemPrompts.Count, SystemPromptTokens: syn.SystemPrompts.Tokens, SystemPromptZipf: syn.SystemPrompts.ZipfS,
			Documents: syn.Documents.Count, DocumentTokens: syn.Documents.Tokens, DocumentZipf: syn.Documents.ZipfS,
			DocumentProbability: syn.Documents.Probability,
			MeanTurns:           syn.Conversations.MeanTurns,
			UserTokensMin:       syn.Conversations.UserTokensMin, UserTokensMax: syn.Conversations.UserTokensMax,
			OutputTokensMin: syn.Conversations.OutputTokensMin, OutputTokensMax: syn.Conversations.OutputTokensMax,
			ThinkTime: sToDuration(syn.Conversations.ThinkTimeS),
			// Generated in unscaled time, then scaled into the run's time.
			Duration: sToDuration(c.DurationS / c.Workload.TimeScale), BlockSize: r.bs, Namespace: r.nsID,
		}, streams.Stream(StreamWorkload))
		if err != nil {
			return err
		}
		r.src = &scaled{src: gen, scale: c.Workload.TimeScale}
	case "mooncake":
		if trace == nil {
			return errors.New("des: a Mooncake workload needs the trace")
		}
		r.src = sim.NewMooncake(trace, c.Workload.TimeScale, c.Duration(), r.bs, r.nsID)
	default:
		return fmt.Errorf("des: unknown workload kind %q", c.Workload.Kind)
	}
	return nil
}

// scaled multiplies a synthetic workload's arrival times by the time scale
// so time_scale means the same for both workload kinds: below 1 replays the
// same requests faster. Follow-up turns are generated in unscaled time too.
type scaled struct {
	src   sim.Source
	scale float64
}

func (s *scaled) Next() (*sim.Request, bool) {
	r, ok := s.src.Next()
	if ok {
		r.Arrival = sm.Time(float64(r.Arrival) * s.scale)
	}
	return r, ok
}

func (s *scaled) Err() error { return s.src.Err() }

// FollowUp implements sim.FollowUps when the wrapped source does.
func (s *scaled) FollowUp(id uint64, done sm.Time) (*sim.Request, bool) {
	f, ok := s.src.(sim.FollowUps)
	if !ok {
		return nil, false
	}
	r, ok := f.FollowUp(id, sm.Time(float64(done)/s.scale))
	if ok {
		r.Arrival = max(sm.Time(float64(r.Arrival)*s.scale), done)
	}
	return r, ok
}

// policy maps the configured policy name to a knowledge source and a
// scoring policy.
func (r *runner) policy(streams *Streams) (route.Source, route.Policy, error) {
	score := route.Score{Alpha: r.cfg.Router.Score.Alpha, Beta: r.cfg.Router.Score.Beta, Epsilon: r.cfg.Router.Score.Epsilon}
	switch r.cfg.Router.Policy {
	case "random":
		return route.SourceNone, route.Random{R: streams.Stream(StreamRouting)}, nil
	case "least_loaded":
		return route.SourceNone, route.LeastLoaded{}, nil
	case "approximate":
		return route.SourceApproximate, score, nil
	case "full_replica":
		return route.SourceFullReplica, score, nil
	case "cairn":
		return route.SourceIndex, score, nil
	case "oracle":
		return route.SourceOracle, score, nil
	}
	return "", nil, fmt.Errorf("des: policy %q is not available in simulation", r.cfg.Router.Policy)
}

func (r *runner) addNode(n *node) { r.nodes[n.id] = n }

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
		r.net.Send(from, e.To, false, "msg "+string(from)+">"+string(e.To), func(now sm.Time) {
			if to.dead {
				return // delivered to a crashed machine
			}
			to.handle(now, from, msg)
			r.wake(to)
		})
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
		if !n.waiting || n.wakeAt != now || n.dead {
			return // superseded by an earlier wake-up, or crashed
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
	for _, c := range r.crashes {
		r.sched.At(c.at, "crash "+strconv.Itoa(c.worker), func(now sm.Time) { r.crash(now, c.worker) })
	}
	r.scheduleNextArrival()
	interval := msToDuration(r.cfg.Router.LoadSampleMs)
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
			r.fail(fmt.Errorf("des: index did not settle within %v of the last completion (%d events pending; "+
				"%d batches dropped from full replay buffers, %d replay requests out of range: a replica that lost "+
				"a dropped batch cannot recover until digest-based repair exists)",
				drainLimit, r.sched.Pending(), overflow, outOfRange))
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
	for _, shard := range r.replicas {
		for _, rep := range shard {
			if !rep.Quiescent() {
				return false
			}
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
	i := int(f.req.ID % uint64(len(r.routers)))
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
		f.record.SegmentsQueried, f.record.SegmentsFailed = d.SegmentsQueried, d.SegmentsFailed
		limit := keys.ReusableBlocks(len(f.req.Prompt), r.bs)
		f.record.OracleBlocks = 0
		for i, w := range r.workers {
			if _, dead := r.crashed[i+1]; !dead {
				f.record.OracleBlocks = max(f.record.OracleBlocks, w.PrefixMatch(f.req.Keys, limit))
			}
		}
		w := int(d.Worker)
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
	if r.feed {
		for _, ev := range out.Events {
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
		if !maps.Equal(got, r.workers[i].CachedKeys()) && tracks == nil {
			tracks = fmt.Errorf("worker %d: agent tracks %d keys, worker caches %d", i+1, len(got), len(r.workers[i].CachedKeys()))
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
	var reps []*index.Replica
	for _, rt := range r.routers {
		reps = append(reps, rt.Replica())
	}
	return [][]*index.Replica{reps}
}

func msToDuration(ms float64) time.Duration { return time.Duration(ms * float64(time.Millisecond)) }
func sToDuration(s float64) time.Duration   { return time.Duration(s * float64(time.Second)) }
func usToDuration(us float64) time.Duration { return time.Duration(us * float64(time.Microsecond)) }
