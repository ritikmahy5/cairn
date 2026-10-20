package des

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"strconv"
	"time"

	"github.com/ritikmahy5/cairn/internal/agent"
	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/results"
	"github.com/ritikmahy5/cairn/internal/route"
	"github.com/ritikmahy5/cairn/internal/sim"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// nowhere receives the mutations of baselines that have no index.
const nowhere sm.NodeID = "nowhere"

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
}

// node is anything the runner delivers messages to and wakes up.
type node struct {
	id       sm.NodeID
	handle   func(now sm.Time, from sm.NodeID, m sm.Message)
	tick     func(now sm.Time)
	deadline func() (sm.Time, bool)
	wakeAt   sm.Time
	waiting  bool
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
func runWith(cfg *config.Config, trace io.Reader, src sim.Source, sink results.Sink) (*RunOutput, error) {
	if cfg.Mode != config.ModeDES || len(cfg.Sweep) > 0 {
		return nil, errors.New("des: Run needs a single DES configuration (expand sweeps first)")
	}
	streams := NewStreams(cfg.Seed)
	r := &runner{cfg: cfg, sched: NewScheduler(), nodes: map[sm.NodeID]*node{}, pending: map[uint64]*inflight{}, sink: sink}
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
	replicaCfg := index.Config{
		Shard: 0, MapEpoch: 1, ReorderWindow: c.Index.ReorderWindow,
		ReplayRetry: msToDuration(c.Index.ReplayRetryMs), TombstoneGrace: sToDuration(c.Index.TombstoneGraceS),
	}

	// Where agents send mutations: the index shards for the sharded index,
	// every router for the full-replica design, nowhere otherwise (agents
	// then only report load).
	var shards []agent.Shard
	var routerShards [][]sm.NodeID
	source, policy, err := r.policy(streams)
	if err != nil {
		return err
	}
	switch source {
	case route.SourceIndex:
		r.feed = true
		for s := range c.Index.Shards {
			var reps []*index.Replica
			var names []sm.NodeID
			for rep := range c.Index.Replicas {
				rc := replicaCfg
				rc.Shard = uint32(s)
				reps = append(reps, index.NewReplica(rc))
				names = append(names, replicaNode(s, rep))
			}
			r.replicas = append(r.replicas, reps)
			shards = append(shards, agent.Shard{ID: uint32(s), Replicas: names})
			routerShards = append(routerShards, names)
		}
	case route.SourceFullReplica:
		r.feed = true
		shards = []agent.Shard{{ID: 0, Replicas: routerIDs}}
	default:
		shards = []agent.Shard{{ID: 0, Replicas: []sm.NodeID{nowhere}}}
	}

	for i, id := range ids {
		r.agents = append(r.agents, agent.New(agent.Config{
			Worker: id, WorkerEpoch: 1, Namespace: r.ns, SegmentLen: c.Index.SegmentLen, MapEpoch: 1,
			Shards: shards, Routers: routerIDs, MaxBatch: c.Index.Batch.MaxMutations,
			BatchDelay: msToDuration(c.Index.Batch.MaxDelayMs), ReplayBuffer: c.Index.ReplayBufferBatches,
			RetransmitAfter: msToDuration(c.Index.RetransmitMs),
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
			Timeout: msToDuration(c.Router.Lookup.TimeoutMs), Shards: routerShards, MapEpoch: 1,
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
	r.scheduleNextArrival()
	interval := msToDuration(r.cfg.Router.LoadSampleMs)
	end := sm.Time(0).Add(r.cfg.Duration())
	for i := range r.workers {
		// Stagger samples so workers do not all report at the same instant.
		first := sm.Time(0).Add(time.Duration(int64(interval) * int64(i) / int64(len(r.workers))))
		r.scheduleLoadSample(i, first, interval, end)
	}
	for r.err == nil && r.sched.Step() {
		if r.finished == r.arrivals && r.arrivals > 0 && r.srcDone && r.followUps == 0 &&
			r.sched.Now().Sub(r.lastDone) > drainLimit {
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

// arrive routes one request.
func (r *runner) arrive(now sm.Time, req *sim.Request) {
	{
		r.arrivals++
		i := int(req.ID % uint64(len(r.routers)))
		name := routerNode(i + 1)
		r.pending[req.ID] = &inflight{req: req, record: results.RequestRecord{
			Req: req.ID, ArriveNs: int64(now), Policy: r.cfg.Router.Policy, Router: string(name),
			InputTokens: len(req.Prompt), FullBlocks: len(req.Keys),
		}}
		d, e := r.routers[i].Submit(now, route.Request{ID: req.ID, Tokens: req.Prompt})
		r.send(name, e)
		r.decided(name, d)
	}
}

func (r *runner) scheduleLoadSample(i int, at sm.Time, interval time.Duration, end sm.Time) {
	if at > end {
		return
	}
	r.sched.At(at, "load "+strconv.Itoa(i+1), func(now sm.Time) {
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
		f.record.DecideNs = int64(d.Decided)
		f.record.LookupNs = int64(d.Decided.Sub(d.Submitted))
		f.record.Worker = uint32(d.Worker)
		f.record.ClaimedBlocks = d.Claimed
		f.record.SegmentsQueried, f.record.SegmentsFailed = d.SegmentsQueried, d.SegmentsFailed
		limit := keys.ReusableBlocks(len(f.req.Prompt), r.bs)
		for _, w := range r.workers {
			f.record.OracleBlocks = max(f.record.OracleBlocks, w.PrefixMatch(f.req.Keys, limit))
		}
		w := int(d.Worker)
		r.net.Send(router, workerNode(w), true, "request "+strconv.Itoa(w), func(now sm.Time) {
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

	if !r.feed {
		return inv
	}
	var tracks error
	for i, a := range r.agents {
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
