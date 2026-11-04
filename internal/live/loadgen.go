package live

import (
	"context"
	"fmt"
	"net"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/ritikmahy5/cairn/internal/agent"
	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/results"
	"github.com/ritikmahy5/cairn/internal/setup"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// LoadGenOutput is what a load-generator run produced.
type LoadGenOutput struct {
	Series      []results.LoadBucket
	Invariants  []results.Invariant
	MapEpoch    uint64
	IndexHosts  []string // the machines that served the index, from the shard map
	StartUnixNs int64    // when the run's clock read zero
	OfferEndNs  int64    // when offering stopped, since the start
	Transport   TransportStats
}

// LoadGen feeds every configured worker's agent cache events at the
// configured rate for duration_s, against the replicas registered in etcd,
// then waits up to rc.Drain for the index to acknowledge everything. The
// agents are real; only their engines are replaced by a generator, so the
// path measured (batching, streams, acknowledgements, replay) is the one
// a deployment uses.
func LoadGen(ctx context.Context, rc RunConfig) (*LoadGenOutput, error) {
	c := rc.Config
	if c.Workload.Kind != "mutations" || c.Mode != config.ModeLive {
		return nil, fmt.Errorf("live: the load generator needs mode live and workload.kind mutations")
	}
	conns := max(1, rc.Connections)
	if conns > 1 && c.Router.Policy == "shared_store" {
		return nil, fmt.Errorf("live: several connections per replica do not apply to the shared store")
	}
	pools := make([]*Pool, conns)
	for k := range pools {
		pools[k] = NewPool(grpc.WithTransportCredentials(insecure.NewCredentials()))
		defer pools[k].Close()
	}
	smap, first, err := indexFor(ctx, rc, pools[0])
	if err != nil {
		return nil, err
	}
	clients := []IndexClients{first}
	for _, p := range pools[1:] {
		clients = append(clients, IndexClientsAt(p, smap.Addrs))
	}
	fleet := setup.Workers(c)
	lo, hi := 0, len(fleet)
	if rc.Parts > 0 {
		if lo, hi, err = PartRange(len(fleet), rc.Part, rc.Parts); err != nil {
			return nil, err
		}
	}
	if err := sameConfig(ctx, rc, smap.Map.Epoch(), nil); err != nil {
		return nil, err
	}
	indexHosts, err := hostsOf(smap.Addrs)
	if err != nil {
		return nil, err
	}
	clock := NewClock()
	// Seconds are fine-grained enough: a run against the same replicas
	// cannot start in the same second the previous one did, since every
	// run lasts its whole duration.
	incarnation := uint32(time.Now().Unix())
	type genWorker struct {
		id    sm.WorkerID
		index int // in the whole fleet
		host  *AgentHost
	}
	var workers []*genWorker
	for i := lo; i < hi; i++ {
		id := fleet[i]
		a := agent.New(setup.Agent(c, id, incarnation, smap.Map, nil, "registry"))
		h := NewAgentHost(a, clock, clients[i%conns], nil, rc.Members, "registry", rc.Log.With("worker", id))
		workers = append(workers, &genWorker{id: id, index: i, host: h})
	}
	if !rc.StartAt.IsZero() {
		if late := time.Since(rc.StartAt); late > 0 {
			return nil, fmt.Errorf("live: part %d of %d was ready %v after the shared start; start the parts further ahead", rc.Part, rc.Parts, late.Round(time.Millisecond))
		}
		if !sleep(ctx, time.Until(rc.StartAt)) {
			return nil, ctx.Err()
		}
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	start := clock.Now()
	out := &LoadGenOutput{MapEpoch: smap.Map.Epoch(), IndexHosts: indexHosts, StartUnixNs: int64(start)}
	var hosts sync.WaitGroup
	for _, w := range workers {
		hosts.Go(func() { w.host.Run(ctx) })
	}
	stopScraping := make(chan struct{})
	scrapeDone := make(chan error, 1)
	go func() { scrapeDone <- scrapeLoop(ctx, rc, stopScraping) }()
	// However the run ends, the scraper and the agent hosts stop before
	// LoadGen returns and the connection pool closes.
	var stopOnce sync.Once
	finishScraping := func() error {
		var err error
		stopOnce.Do(func() { close(stopScraping); err = <-scrapeDone })
		return err
	}
	defer func() {
		cancel()
		_ = finishScraping()
		hosts.Wait()
	}()

	// Offer load until the duration ends.
	offerCtx, stopOffering := context.WithDeadline(ctx, time.Now().Add(c.Duration()))
	var gens sync.WaitGroup
	for _, w := range workers {
		gens.Go(func() { generate(offerCtx, c, w.host, w.id, w.index, len(fleet)) })
	}

	// Sample the agents once a second until offering ends and the backlog
	// drains, or the drain period runs out. Each agent's counters are read
	// as its last call left them, without waiting for the agent: waiting
	// for every agent in turn would hold a sample for as long as the busy
	// ones take, and the sample would carry the time it started rather
	// than the time it was read.
	sample := func() results.LoadBucket {
		b := results.LoadBucket{TNs: int64(clock.Now() - start)}
		for _, w := range workers {
			c := w.host.Load()
			b.Offered += c.Offered
			b.Pending += c.Pending
			b.Unacked += c.Unacked
			b.Overflow += c.Overflow
			b.Dropped += w.host.Dropped.Load()
		}
		b.Acked = b.Offered - b.Pending - b.Unacked
		return b
	}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	var drainBy <-chan time.Time
	offering := true
	for done := false; !done; {
		select {
		case <-ctx.Done():
			stopOffering()
			gens.Wait()
			return nil, ctx.Err()
		case <-offerCtx.Done():
			if offering {
				offering = false
				gens.Wait()
				out.OfferEndNs = int64(clock.Now() - start)
				drainBy = time.After(rc.Drain)
			}
			offerCtx = context.Background() // seen; stop selecting on it
		case <-drainBy:
			done = true
		case <-tick.C:
			b := sample()
			out.Series = append(out.Series, b)
			if !offering && b.Pending+b.Unacked == 0 {
				done = true
			}
		}
	}
	stopOffering()
	scrapeErr := finishScraping()
	for _, w := range workers {
		out.Transport.AgentDropped += w.host.Dropped.Load()
		out.Transport.AgentStreamErrors += w.host.StreamErrors.Load()
		out.Transport.LeaseRenewalErrors += w.host.RenewalErrors.Load()
	}
	var invalid uint64
	for _, w := range workers {
		s := w.host.Counters().Stats
		invalid += s.UnknownParent + s.UnknownBlock + s.InvalidEvents
	}
	inv := results.Invariant{Name: "agents-followed-events", Passed: invalid == 0}
	if invalid > 0 {
		inv.Detail = fmt.Sprintf("%d generated events could not be followed", invalid)
	}
	out.Invariants = []results.Invariant{inv}
	if scrapeErr != nil {
		return nil, scrapeErr
	}
	return out, nil
}

// PartRange returns the workers [lo, hi) of a fleet of n that part (1-based)
// of parts runs: contiguous slices whose sizes differ by at most one.
func PartRange(n, part, parts int) (lo, hi int, err error) {
	if parts < 1 || part < 1 || part > parts || parts > n {
		return 0, 0, fmt.Errorf("live: part %d of %d of a fleet of %d workers", part, parts, n)
	}
	return (part - 1) * n / parts, part * n / parts, nil
}

// generate feeds one worker's agent: every event stores a new chain, and
// once the worker holds blocks_per_worker blocks each event also evicts
// its oldest chain. Events are spaced so the agent receives
// rate_per_worker mutations per second throughout, and worker i of n
// starts i/n of an interval late so the fleet's events do not arrive in
// bursts.
func generate(ctx context.Context, c *config.Config, h *AgentHost, w sm.WorkerID, i, n int) {
	m := c.Workload.Mutations
	bs := int(c.Namespace.BlockSize)
	maxChains := m.BlocksPerWorker / m.ChainBlocks
	fill := time.Duration(float64(m.ChainBlocks) / m.RatePerWorker * float64(time.Second))
	at := time.Now().Add(fill * time.Duration(i) / time.Duration(max(1, n)))
	var oldest, next uint64 // chains [oldest, next) are resident
	for {
		if !sleepUntil(ctx, at) {
			return
		}
		ev := chainEvent(w, next, m.ChainBlocks, bs)
		if err := h.OnEngineEvent(ctx, ev); err != nil {
			return
		}
		next++
		interval := fill
		if next-oldest > uint64(maxChains) {
			if err := h.OnEngineEvent(ctx, agent.EngineEvent{Kind: agent.BlocksRemoved, BlockHashes: chainHashes(oldest, m.ChainBlocks)}); err != nil {
				return
			}
			oldest++
			interval = 2 * fill // a store and an eviction
		}
		at = at.Add(interval)
	}
}

func sleepUntil(ctx context.Context, t time.Time) bool {
	d := time.Until(t)
	if d <= 0 {
		return ctx.Err() == nil
	}
	return sleep(ctx, d)
}

// chainHashes are the engine's hashes of chain k's blocks; they only need
// to be unique within one agent.
func chainHashes(k uint64, blocks int) []uint64 {
	hs := make([]uint64, blocks)
	for j := range hs {
		hs[j] = k*uint64(blocks) + uint64(j) + 1
	}
	return hs
}

// chainEvent stores chain k of worker w. Its tokens are unique to (w, k),
// so no two chains share keys and every block is a new index entry: the
// most memory the index can need for this many blocks.
func chainEvent(w sm.WorkerID, k uint64, blocks, bs int) agent.EngineEvent {
	toks := make([]uint32, blocks*bs)
	x := uint64(w)<<32 | k&0xffffffff // distinct for every (worker, chain)
	for j := range toks {
		x += 0x9e3779b97f4a7c15 // splitmix64
		z := x
		z = (z ^ z>>30) * 0xbf58476d1ce4e5b9
		z = (z ^ z>>27) * 0x94d049bb133111eb
		toks[j] = uint32(z ^ z>>31)
	}
	return agent.EngineEvent{Kind: agent.BlocksStored, BlockHashes: chainHashes(k, blocks), TokenIDs: toks, BlockSize: uint32(bs)}
}

// hostsOf is the sorted, distinct hosts of addrs (host:port each), so a
// run records how many machines its index was spread over.
func hostsOf(addrs map[sm.NodeID]string) ([]string, error) {
	var hosts []string
	for n, a := range addrs {
		h, _, err := net.SplitHostPort(a)
		if err != nil {
			return nil, fmt.Errorf("live: shard map address %q of %s: %w", a, n, err)
		}
		hosts = append(hosts, h)
	}
	slices.Sort(hosts)
	return slices.Compact(hosts), nil
}
