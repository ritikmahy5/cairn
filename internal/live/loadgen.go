package live

import (
	"context"
	"fmt"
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
	StartUnixNs int64 // when the run's clock read zero
	OfferEndNs  int64 // when offering stopped, since the start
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
	pool := NewPool(grpc.WithTransportCredentials(insecure.NewCredentials()))
	defer pool.Close()
	smap, clients, err := indexFor(ctx, rc, pool)
	if err != nil {
		return nil, err
	}
	if err := sameConfig(ctx, rc, smap.Map.Epoch(), nil); err != nil {
		return nil, err
	}
	clock := NewClock()
	// Seconds are fine-grained enough: a run against the same replicas
	// cannot start in the same second the previous one did, since every
	// run lasts its whole duration.
	incarnation := uint32(time.Now().Unix())
	type genWorker struct {
		id    sm.WorkerID
		agent *agent.Agent
		host  *AgentHost
	}
	var workers []*genWorker
	for _, id := range setup.Workers(c) {
		a := agent.New(setup.Agent(c, id, incarnation, smap.Map, nil, "registry"))
		h := NewAgentHost(a, clock, clients, nil, rc.Members, "registry", rc.Log.With("worker", id))
		workers = append(workers, &genWorker{id: id, agent: a, host: h})
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	start := clock.Now()
	out := &LoadGenOutput{MapEpoch: smap.Map.Epoch(), StartUnixNs: int64(start)}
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
	for i, w := range workers {
		gens.Go(func() { generate(offerCtx, c, w.host, w.id, i, len(workers)) })
	}

	// Sample the agents once a second until offering ends and the backlog
	// drains, or the drain period runs out.
	sample := func() (results.LoadBucket, error) {
		b := results.LoadBucket{TNs: int64(clock.Now() - start)}
		for _, w := range workers {
			v, err := Query(ctx, w.host.Loop(), func() [4]uint64 {
				p, u := w.agent.Backlog()
				s := w.agent.Stats()
				return [4]uint64{s.Mutations, p, u, s.BufferOverflow}
			})
			if err != nil {
				return b, err
			}
			b.Offered += v[0]
			b.Pending += v[1]
			b.Unacked += v[2]
			b.Overflow += v[3]
			b.Dropped += w.host.Dropped.Load()
		}
		b.Acked = b.Offered - b.Pending - b.Unacked
		return b, nil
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
			b, err := sample()
			if err != nil {
				stopOffering()
				gens.Wait()
				return nil, err
			}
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
		s, err := Query(ctx, w.host.Loop(), w.agent.Stats)
		if err != nil {
			return nil, err
		}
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
