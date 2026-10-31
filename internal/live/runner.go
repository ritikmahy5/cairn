package live

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/agent"
	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/detrand"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/membership"
	"github.com/ritikmahy5/cairn/internal/results"
	"github.com/ritikmahy5/cairn/internal/route"
	"github.com/ritikmahy5/cairn/internal/setup"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sim"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// RunConfig configures a live run: simulated workers and their agents in
// this process, against index replicas and routers deployed elsewhere and
// found through etcd.
type RunConfig struct {
	Config  *config.Config
	Members *membership.Etcd
	Trace   io.Reader // the Mooncake trace, for that workload
	Sink    results.Sink
	Log     *slog.Logger
	// Wait bounds how long to wait for the shard map and the routers.
	Wait time.Duration
	// Drain bounds how long to wait, after the workload has issued its
	// last request, for requests still in flight.
	Drain time.Duration
	// Store, set for policy "shared_store", replaces the index replicas.
	Store *SharedStore
	// Scrape receives the Prometheus metrics of every announced component
	// that serves them, scraped at the start, every ScrapeEvery, and at
	// the end of the run. Nil disables scraping.
	Scrape      func(node string, at time.Time, body []byte) error
	ScrapeEvery time.Duration
	// ConfigTag, if set, is the tag of the run's resolved configuration
	// (as in its run id); then every announced replica of the run's shard
	// map, and every router the run uses, must announce the same tag.
	ConfigTag string
	// The load generator only. Connections is how many connections to
	// each replica its agents share (0 means 1); in a deployment every
	// agent has its own. Parts > 0 runs part Part (1-based) of Parts of the
	// fleet, starting at StartAt so that parts run elsewhere start
	// together.
	Connections int
	Part, Parts int
	StartAt     time.Time
}

// RunOutput summarizes a live run.
type RunOutput struct {
	Requests    int
	Unfinished  int // requests still in flight when the drain period ended
	RouteErrors int // Route calls that failed after their retries
	Rejected    int // requests too large for a worker's cache
	Invariants  []results.Invariant
	MapEpoch    uint64
	StartUnixNs int64 // when the run's clock read zero; record times count from it
	Routers     []string
	Transport   TransportStats
	Dispatch    DispatchStats
}

// DispatchStats says whether the simulator issued requests when the
// workload said to: a load generator short of CPU issues them late, and
// the run then measures less load than configured.
type DispatchStats struct {
	// Due counts requests whose arrival time fell in the measurement
	// window, and Issued those the simulator issued in it.
	Due    int `json:"due_in_window"`
	Issued int `json:"issued_in_window"`
	// LateNs is how long after its arrival time each request was issued.
	LateNs results.Quantiles `json:"late_ns"`
}

// TransportStats counts what the network layer lost or retried.
type TransportStats struct {
	AgentDropped       uint64 `json:"agent_dropped"`
	AgentStreamErrors  uint64 `json:"agent_stream_errors"`
	LeaseRenewalErrors uint64 `json:"lease_renewal_errors"`
	RouteRetries       uint64 `json:"route_retries"`
}

// Run runs the configured workload in real time and writes one record per
// completed request to the sink.
func Run(ctx context.Context, rc RunConfig) (*RunOutput, error) {
	r, err := newRun(ctx, rc)
	if err != nil {
		return nil, err
	}
	defer r.pool.Close()
	return r.run(ctx)
}

type liveWorker struct {
	id     sm.WorkerID
	worker *sim.Worker
	loop   *Loop
	host   *AgentHost
	agent  *agent.Agent
}

type liveRequest struct {
	req    *sim.Request
	record results.RequestRecord
}

type liveRun struct {
	rc       RunConfig
	cfg      *config.Config
	log      *slog.Logger
	clock    *Clock
	start    sm.Time
	ns       keys.NamespaceID
	bs       int
	feed     bool
	smap     membership.ShardMap
	routers  []sm.NodeID
	rclients RouterClients
	iclients IndexClients
	pool     *Pool
	src      sim.Source
	workers  []*liveWorker

	mu       sync.Mutex
	pending  map[uint64]*liveRequest
	sinkErr  error
	finished int
	rejected int

	done        chan finishedReq // completions, for follow-up turns
	ctx         context.Context  // the run's; ends when the run stops
	issuing     sync.WaitGroup   // requests being routed and admitted
	inflight    atomic.Int64
	dispatched  DispatchStats // written by the dispatcher only
	routeErrors atomic.Int64
	retries     atomic.Uint64
	unfinished  int64 // requests in flight when dispatching stopped
}

type finishedReq struct {
	id   uint64
	done sm.Time // relative to the run's start
}

func newRun(ctx context.Context, rc RunConfig) (*liveRun, error) {
	c := rc.Config
	if c.Mode != config.ModeLive {
		return nil, fmt.Errorf("live: config mode is %q, want %q", c.Mode, config.ModeLive)
	}
	source, _, err := setup.Policy(c, nil)
	if err != nil {
		return nil, err
	}
	switch {
	case source == route.SourceNone, source == route.SourceApproximate, source == route.SourceIndex:
	case source == route.SourceFullReplica && c.Router.Policy == "full_replica":
		// The routers hold the index; agents feed them through the map.
	default:
		return nil, fmt.Errorf("live: router.policy %q needs the simulator", c.Router.Policy)
	}
	r := &liveRun{rc: rc, cfg: c, log: rc.Log, clock: NewClock(), ns: setup.Namespace(c).ID(), bs: int(c.Namespace.BlockSize),
		feed: source == route.SourceIndex || source == route.SourceFullReplica, pending: map[uint64]*liveRequest{}, done: make(chan finishedReq, 1024),
		pool: NewPool(grpc.WithTransportCredentials(insecure.NewCredentials()))}

	smap, clients, err := indexFor(ctx, rc, r.pool)
	if err != nil {
		r.pool.Close()
		return nil, err
	}
	r.smap, r.iclients = smap, clients
	if err := r.findRouters(ctx); err != nil {
		r.pool.Close()
		return nil, err
	}
	if err := sameConfig(ctx, rc, smap.Map.Epoch(), r.routers); err != nil {
		r.pool.Close()
		return nil, err
	}
	src, err := setup.Workload(c, detrand.NewStreams(c.Seed), rc.Trace)
	if err != nil {
		r.pool.Close()
		return nil, err
	}
	r.src = src
	if err := r.buildWorkers(); err != nil {
		r.pool.Close()
		return nil, err
	}
	return r, nil
}

// MatchesConfig refuses a deployment whose shard layout is not the one the
// config describes (setup.IndexMap): a run's labels would misdescribe what
// was measured, and an agent would size its streams for another index.
func MatchesConfig(s membership.ShardMap, c *config.Config) error {
	want, err := setup.IndexMap(c, s.Map.Epoch())
	if err != nil {
		return err
	}
	got, exp := s.Map.Shards(), want.Shards()
	if len(got) != len(exp) {
		return fmt.Errorf("live: shard map epoch %d has %d shards, the config describes %d (index.shards, router.policy)", s.Map.Epoch(), len(got), len(exp))
	}
	for i := range got {
		if got[i].ID != exp[i].ID || !slices.Equal(got[i].Replicas, exp[i].Replicas) {
			return fmt.Errorf("live: shard %d is held by %v, the config describes %v (index.replicas, index.hot_shards, router.policy)",
				got[i].ID, got[i].Replicas, exp[i].Replicas)
		}
	}
	if s.Map.VNodes() != want.VNodes() {
		return fmt.Errorf("live: shard map has %d virtual nodes per shard, the config describes %d (index.vnodes_per_node)", s.Map.VNodes(), want.VNodes())
	}
	return nil
}

// findRouters waits for router.replicas routers to be announced and uses
// the first that many by name, so request i goes to the same router index
// as in simulation.
func (r *liveRun) findRouters(ctx context.Context) error {
	names, addrs, err := FindRouters(ctx, r.rc.Members, r.smap.Map.Epoch(), r.cfg.Router.Replicas, r.rc.Wait)
	if err != nil {
		return err
	}
	r.routers, r.rclients = names, RouterClientsAt(r.pool, addrs)
	return nil
}

// sameConfig refuses replicas and routers that announce another
// configuration than the run's: a router cutting requests into segments
// of another length, for one, would look up the wrong shards without any
// error, and the run's labels would describe something else. Only the
// routers the run uses are checked; replicas that have not announced yet
// cannot be.
func sameConfig(ctx context.Context, rc RunConfig, epoch uint64, routers []sm.NodeID) error {
	if rc.ConfigTag == "" {
		return nil
	}
	anns, err := rc.Members.Announcements(ctx)
	if err != nil {
		return err
	}
	var other []string
	for _, a := range anns {
		used := a.Kind == "replica" || a.Kind == "router" && slices.Contains(routers, a.Node)
		if used && a.MapEpoch == epoch && a.ConfigTag != rc.ConfigTag {
			other = append(other, fmt.Sprintf("%s (tag %q)", a.Node, a.ConfigTag))
		}
	}
	if len(other) > 0 {
		slices.Sort(other)
		return fmt.Errorf("live: %s run another configuration than this run (tag %s); start them with the run's configuration and sweep point (-point)",
			strings.Join(other, ", "), rc.ConfigTag)
	}
	return nil
}

// FindRouters waits up to wait for want routers serving shard-map epoch to
// be announced, and returns the first want by name with their addresses.
func FindRouters(ctx context.Context, members *membership.Etcd, epoch uint64, want int, wait time.Duration) ([]sm.NodeID, map[sm.NodeID]string, error) {
	deadline := time.Now().Add(wait)
	for {
		anns, err := members.Announcements(ctx)
		if err != nil {
			return nil, nil, err
		}
		addrs := map[sm.NodeID]string{}
		for _, a := range anns {
			if a.Kind == "router" && a.MapEpoch == epoch {
				addrs[a.Node] = a.Addr
			}
		}
		if len(addrs) >= want {
			return slices.Sorted(maps.Keys(addrs))[:want], addrs, nil
		}
		if time.Now().After(deadline) {
			return nil, nil, fmt.Errorf("live: %d routers announced at shard map epoch %d within %v, the config says router.replicas %d",
				len(addrs), epoch, wait, want)
		}
		if !sleep(ctx, 200*time.Millisecond) {
			return nil, nil, ctx.Err()
		}
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (r *liveRun) buildWorkers() error {
	c := r.cfg
	cost, err := sim.NewCostModel(c.Fleet.CostModel.AMs, c.Fleet.CostModel.BUsPerTok, c.Fleet.CostModel.CNsPerTok2, c.Fleet.CostModel.DUsPerCtxTok, c.Fleet.CostModel.TDecodeMs)
	if err != nil {
		return err
	}
	// Each run is a new incarnation of every worker, so entries an earlier
	// run left in the replicas are dead to this one.
	// Seconds are fine-grained enough: a run against the same replicas
	// cannot start in the same second the previous one did, since every
	// run lasts its whole duration.
	incarnation := uint32(time.Now().Unix())
	m := r.smap.Map
	if !r.feed {
		m = shardmap.Single(r.smap.Map.Epoch(), "nowhere")
	}
	for _, id := range setup.Workers(c) {
		lw := &liveWorker{id: id, worker: sim.NewWorker(sim.WorkerConfig{ID: id, BlockSize: r.bs,
			CapacityBlocks: c.Fleet.CapacityBlocks, MaxConcurrency: c.Fleet.MaxConcurrency, Cost: cost, Namespace: r.ns})}
		lw.agent = agent.New(setup.Agent(c, id, incarnation, m, r.routers, "registry"))
		lw.host = NewAgentHost(lw.agent, r.clock, r.iclients, r.rclients, r.rc.Members, "registry",
			r.log.With("worker", id))
		lw.loop = NewLoop(r.clock, func(now sm.Time) []sm.Envelope {
			r.workerOutput(lw, lw.worker.Advance(now))
			return nil
		}, lw.worker.NextTick, func([]sm.Envelope) {}, 4096)
		r.workers = append(r.workers, lw)
	}
	return nil
}

func (r *liveRun) rel(t sm.Time) int64 { return int64(t - r.start) }

// workerOutput runs on the worker's loop: it passes cache events to the
// agent and completes request records.
func (r *liveRun) workerOutput(lw *liveWorker, out sim.Output) {
	if r.feed {
		for _, ev := range out.Events {
			_ = lw.host.OnEngineEvent(r.ctx, ev)
		}
	}
	if len(out.Started) == 0 && len(out.Finished) == 0 {
		return
	}
	r.mu.Lock()
	for _, s := range out.Started {
		if f := r.pending[s.Request.ID]; f != nil {
			f.record.StartNs, f.record.TrueBlocks = r.rel(s.At), s.TrueBlocks
		}
	}
	var done []finishedReq
	for _, fin := range out.Finished {
		f := r.pending[fin.Request.ID]
		if f == nil {
			continue
		}
		f.record.FirstTokenNs, f.record.DoneNs = r.rel(fin.FirstToken), r.rel(fin.Done)
		delete(r.pending, fin.Request.ID)
		r.finished++
		if err := r.rc.Sink.Write(f.record); err != nil && r.sinkErr == nil {
			r.sinkErr = err
		}
		done = append(done, finishedReq{id: fin.Request.ID, done: sm.Time(r.rel(fin.Done))})
	}
	r.mu.Unlock()
	// The dispatcher counts these off as it reads them, so it never sees
	// nothing in flight while a completion (and its follow-up) is unread.
	for _, d := range done {
		select {
		case r.done <- d:
		case <-r.ctx.Done():
			return
		}
	}
}

func (r *liveRun) run(ctx context.Context) (*RunOutput, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	r.ctx = ctx
	var wg sync.WaitGroup
	r.start = r.clock.Now()
	for _, lw := range r.workers {
		wg.Add(3)
		go func() { defer wg.Done(); lw.loop.Run(ctx) }()
		go func() { defer wg.Done(); lw.host.Run(ctx) }()
		go func() { defer wg.Done(); r.reportLoad(ctx, lw) }()
	}
	scrapeDone := make(chan struct{})
	stopScraping := make(chan struct{})
	var scrapeErr error
	go func() {
		defer close(scrapeDone)
		scrapeErr = scrapeLoop(ctx, r.rc, stopScraping)
	}()
	dispatched := make(chan error, 1)
	go func() { dispatched <- r.dispatch(ctx) }()
	err := <-dispatched
	// Requests still being routed, admitted or served did not complete
	// within the run, and neither did the conversation of one that
	// finished without the dispatcher reading it: its next turn was never
	// sent.
	r.unfinished = r.inflight.Load()
	// Let events already queued reach the agents before they stop, so the
	// final audit compares settled state.
	for _, lw := range r.workers {
		_, _ = Query(ctx, lw.loop, func() struct{} { return struct{}{} })
		_, _ = Query(ctx, lw.host.Loop(), func() struct{} { return struct{}{} })
	}
	close(stopScraping) // takes the final scrape before the run stops
	<-scrapeDone
	cancel()
	wg.Wait()
	r.issuing.Wait()
	if err == nil {
		err = r.sinkErr
	}
	if err == nil {
		err = scrapeErr
	}
	if err != nil {
		return nil, err
	}
	return r.output(), nil
}

func (r *liveRun) reportLoad(ctx context.Context, lw *liveWorker) {
	t := time.NewTicker(setup.Ms(r.cfg.Router.LoadSampleMs))
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			l, err := Query(ctx, lw.loop, lw.worker.Load)
			if err != nil {
				return
			}
			_ = lw.host.ReportLoad(ctx, l)
		}
	}
}

// arrivals orders requests by arrival time, then id.
type arrivals []*sim.Request

func (a arrivals) Len() int { return len(a) }
func (a arrivals) Less(i, j int) bool {
	return a[i].Arrival < a[j].Arrival || a[i].Arrival == a[j].Arrival && a[i].ID < a[j].ID
}
func (a arrivals) Swap(i, j int) { a[i], a[j] = a[j], a[i] }
func (a *arrivals) Push(x any)   { *a = append(*a, x.(*sim.Request)) }
func (a *arrivals) Pop() any {
	old := *a
	x := old[len(old)-1]
	*a = old[:len(old)-1]
	return x
}

// dispatch issues every request at its arrival time and follow-up turns
// when their predecessors finish, then waits for requests in flight, at
// most the drain period after the last request was issued. Only this
// goroutine touches the request source.
func (r *liveRun) dispatch(ctx context.Context) error {
	var queue arrivals
	next, more := r.src.Next()
	fu, followUps := r.src.(sim.FollowUps)
	var drain <-chan time.Time
	ws, we := int64(r.cfg.Warmup()), int64(r.cfg.Duration())
	var late []int64
	defer func() { r.dispatched.LateNs = results.QuantilesOf(late) }()
	for {
		// The earliest request, from the source or a queued follow-up.
		var due *sim.Request
		fromQueue := len(queue) > 0
		if fromQueue {
			due = queue[0]
		}
		if more && (due == nil || next.Arrival < due.Arrival) {
			due, fromQueue = next, false
		}
		var fire <-chan time.Time
		var timer *time.Timer
		if due != nil {
			drain = nil // the drain period starts only once nothing is due
			timer = time.NewTimer(max(0, r.clock.Until(r.start.Add(time.Duration(due.Arrival)))))
			fire = timer.C
		} else {
			if r.inflight.Load() == 0 {
				return r.src.Err()
			}
			if drain == nil {
				drain = time.After(r.rc.Drain)
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-drain:
			return nil
		case d := <-r.done:
			r.inflight.Add(-1)
			if followUps {
				if f, ok := fu.FollowUp(d.id, d.done); ok {
					heap.Push(&queue, f)
				}
			}
		case <-fire:
			if fromQueue {
				heap.Pop(&queue)
			} else {
				next, more = r.src.Next()
			}
			at := r.rel(r.clock.Now())
			late = append(late, max(0, at-int64(due.Arrival)))
			if a := int64(due.Arrival); a >= ws && a <= we {
				r.dispatched.Due++
			}
			if at >= ws && at <= we {
				r.dispatched.Issued++
			}
			r.inflight.Add(1)
			r.issuing.Go(func() { r.issue(ctx, due) })
			drain = nil
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

// issue routes one request and hands it to the chosen worker.
func (r *liveRun) issue(ctx context.Context, req *sim.Request) {
	now := r.clock.Now()
	i := int(req.ID % uint64(len(r.routers)))
	f := &liveRequest{req: req, record: results.RequestRecord{
		Req: req.ID, ArriveNs: r.rel(now), Policy: r.cfg.Router.Policy, Router: string(r.routers[i]),
		InputTokens: len(req.Prompt), FullBlocks: len(req.Keys),
	}}
	resp, err := r.route(ctx, r.routers[i], req)
	if err != nil {
		if ctx.Err() == nil {
			r.routeErrors.Add(1)
			r.log.Error("request could not be routed", "req", req.ID, "err", err)
		}
		r.inflight.Add(-1)
		return
	}
	decided := r.clock.Now()
	f.record.DecideNs, f.record.LookupNs = r.rel(decided), resp.LookupNs
	f.record.Worker, f.record.ClaimedBlocks = resp.WorkerId, int(resp.ClaimedBlocks)
	f.record.SegmentsQueried, f.record.SegmentsFailed = int(resp.SegmentsQueried), int(resp.SegmentsFailed)
	f.record.Hedged = int(resp.HedgedLookups)
	limit := keys.ReusableBlocks(len(req.Prompt), r.bs)
	for _, w := range r.workers {
		n, err := Query(ctx, w.loop, func() int { return w.worker.PrefixMatch(req.Keys, limit) })
		if err != nil {
			r.inflight.Add(-1)
			return
		}
		f.record.OracleBlocks = max(f.record.OracleBlocks, n)
	}
	if resp.WorkerId < 1 || int(resp.WorkerId) > len(r.workers) {
		r.routeErrors.Add(1)
		r.log.Error("router chose a worker that does not exist", "req", req.ID, "worker", resp.WorkerId)
		r.inflight.Add(-1)
		return
	}
	lw := r.workers[resp.WorkerId-1]
	r.mu.Lock()
	r.pending[req.ID] = f
	r.mu.Unlock()
	err = lw.loop.Do(ctx, func(now sm.Time) []sm.Envelope {
		before := lw.worker.Rejected
		out := lw.worker.Admit(now, req)
		if lw.worker.Rejected > before {
			r.mu.Lock()
			r.rejected++
			delete(r.pending, req.ID)
			r.mu.Unlock()
			r.inflight.Add(-1)
		}
		r.workerOutput(lw, out)
		return nil
	})
	if err != nil {
		r.inflight.Add(-1)
	}
}

// route calls Route, retrying a few times on failure: a request that
// cannot be routed is lost to the run, and counted.
func (r *liveRun) route(ctx context.Context, router sm.NodeID, req *sim.Request) (*cairnv1.RouteResponse, error) {
	cli, err := r.rclients(router)
	if err != nil {
		return nil, err
	}
	var last error
	for attempt := range 3 {
		if attempt > 0 {
			r.retries.Add(1)
			if !sleep(ctx, 100*time.Millisecond) {
				return nil, ctx.Err()
			}
		}
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		resp, err := cli.Route(cctx, &cairnv1.RouteRequest{NamespaceId: uint64(r.ns), Tokens: req.Prompt})
		cancel()
		if err == nil {
			return resp, nil
		}
		last = err
	}
	return nil, last
}

func (r *liveRun) output() *RunOutput {
	out := &RunOutput{Requests: r.finished, Unfinished: int(r.unfinished), RouteErrors: int(r.routeErrors.Load()),
		Rejected: r.rejected, MapEpoch: r.smap.Map.Epoch(), StartUnixNs: int64(r.start)}
	for _, n := range r.routers {
		out.Routers = append(out.Routers, string(n))
	}
	for _, lw := range r.workers {
		out.Transport.AgentDropped += lw.host.Dropped.Load()
		out.Transport.AgentStreamErrors += lw.host.StreamErrors.Load()
		out.Transport.LeaseRenewalErrors += lw.host.RenewalErrors.Load()
	}
	out.Transport.RouteRetries = r.retries.Load()
	out.Dispatch = r.dispatched
	out.Invariants = r.audit()
	return out
}

// audit checks what a live run can check from inside the simulator
// process: worker bookkeeping, that every request completed, and that each
// agent's view equals its worker's cache. Whether the remote replicas
// converged is checked by the simulation and integration tests.
func (r *liveRun) audit() []results.Invariant {
	var inv []results.Invariant
	add := func(name string, err error) {
		i := results.Invariant{Name: name, Passed: err == nil}
		if err != nil {
			i.Detail = err.Error()
		}
		inv = append(inv, i)
	}
	var accounting []string
	for _, lw := range r.workers {
		if err := lw.worker.Check(); err != nil {
			accounting = append(accounting, err.Error())
		}
	}
	if n := r.unfinished; n > 0 {
		accounting = append(accounting, fmt.Sprintf("%d requests still in flight when the drain period ended", n))
	}
	if n := r.routeErrors.Load(); n > 0 {
		accounting = append(accounting, fmt.Sprintf("%d requests could not be routed", n))
	}
	if len(accounting) > 0 {
		add("worker-accounting", fmt.Errorf("%s", strings.Join(accounting, "; ")))
	} else {
		add("worker-accounting", nil)
	}
	if !r.feed {
		return inv
	}
	var tracks error
	for _, lw := range r.workers {
		got := map[keys.BlockKey]bool{}
		for k := range lw.agent.Resident() {
			got[k] = true
		}
		if !maps.Equal(got, lw.worker.CachedKeys()) && tracks == nil {
			tracks = fmt.Errorf("worker %d: agent tracks %d keys, worker caches %d", lw.id, len(got), len(lw.worker.CachedKeys()))
		}
		if s := lw.agent.Stats(); (s.UnknownParent > 0 || s.UnknownBlock > 0 || s.InvalidEvents > 0) && tracks == nil {
			tracks = fmt.Errorf("worker %d: agent could not follow %d events", lw.id, s.UnknownParent+s.UnknownBlock+s.InvalidEvents)
		}
	}
	add("agent-tracks-worker", tracks)
	return inv
}

// scrapeLoop scrapes every component's metrics now, every ScrapeEvery, and
// once more when stop closes. A component that cannot be scraped is
// logged and skipped; a scrape that cannot be stored ends the run.
func scrapeLoop(ctx context.Context, rc RunConfig, stop <-chan struct{}) error {
	if rc.Scrape == nil {
		select {
		case <-stop:
		case <-ctx.Done():
		}
		return nil
	}
	client := &http.Client{Timeout: 5 * time.Second}
	t := time.NewTicker(rc.ScrapeEvery)
	defer t.Stop()
	for {
		if err := scrapeAll(ctx, rc, client); err != nil {
			return err
		}
		select {
		case <-stop:
			return scrapeAll(ctx, rc, client)
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

func scrapeAll(ctx context.Context, rc RunConfig, client *http.Client) error {
	anns, err := rc.Members.Announcements(ctx)
	if err != nil {
		rc.Log.Warn("cannot list components to scrape", "err", err)
		return nil
	}
	for _, a := range anns {
		if a.MetricsAddr == "" {
			continue
		}
		at := time.Now()
		body, err := scrape(ctx, client, a.MetricsAddr)
		if err != nil {
			rc.Log.Warn("scrape failed", "node", a.Node, "addr", a.MetricsAddr, "err", err)
			continue
		}
		if err := rc.Scrape(string(a.Node), at, body); err != nil {
			return err
		}
	}
	return nil
}

func scrape(ctx context.Context, client *http.Client, addr string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/metrics", nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %s", resp.Status)
	}
	return io.ReadAll(io.LimitReader(resp.Body, 64<<20))
}

// indexFor returns the shard map agents and routers use and the clients
// for its nodes: the shared store under that baseline, otherwise the
// replicas of the map published in etcd, which must match the config.
func indexFor(ctx context.Context, rc RunConfig, pool *Pool) (membership.ShardMap, IndexClients, error) {
	if rc.Config.Router.Policy == "shared_store" {
		if rc.Store == nil {
			return membership.ShardMap{}, nil, fmt.Errorf("live: router.policy shared_store needs the store's address")
		}
		return membership.ShardMap{Map: StoreMap()}, rc.Store.Clients(), nil
	}
	smap, following, err := FollowShardMap(ctx, rc.Members, rc.Wait, func(s membership.ShardMap) {
		rc.Log.Warn("a newer shard map was published during the run; agents keep the epoch they started with", "new_epoch", s.Map.Epoch())
	})
	if err != nil {
		return membership.ShardMap{}, nil, err
	}
	go func() {
		// The agents keep the map they started with, so the run can go on,
		// but an unreadable record must be seen.
		if err := <-following; err != nil && !errors.Is(err, context.Canceled) {
			rc.Log.Error("following the shard map failed", "err", err)
		}
	}()
	if err := MatchesConfig(smap, rc.Config); err != nil {
		return membership.ShardMap{}, nil, err
	}
	return smap, IndexClientsAt(pool, smap.Addrs), nil
}
