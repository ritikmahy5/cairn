//go:build integration

package live

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/etcdtest"
	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/membership"
	"github.com/ritikmahy5/cairn/internal/obs"
	"github.com/ritikmahy5/cairn/internal/results"
	"github.com/ritikmahy5/cairn/internal/route"
	"github.com/ritikmahy5/cairn/internal/setup"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

func liveConfig(t *testing.T) *config.Config {
	t.Helper()
	c := config.Default()
	c.Experiment, c.Mode, c.Seed, c.Workload.Kind = "live-test", config.ModeLive, 3, "synthetic"
	c.DurationS, c.WarmupS = 4, 0.5
	c.Fleet.Workers, c.Fleet.CapacityBlocks, c.Fleet.MaxConcurrency = 4, 2000, 4
	c.Fleet.CostModel.AMs, c.Fleet.CostModel.TDecodeMs = 1, 1
	syn := &c.Workload.Synthetic
	syn.Arrival.RatePerS = 20
	syn.SystemPrompts.Count, syn.SystemPrompts.Tokens = 3, 128
	syn.Documents.Count, syn.Documents.Tokens = 5, 128
	syn.Conversations.UserTokensMax, syn.Conversations.OutputTokensMax, syn.Conversations.ThinkTimeS = 128, 64, 0.2
	c.Index.Shards, c.Index.Replicas, c.Index.SegmentLen = 2, 1, 4
	c.Router.Replicas = 1
	c.Membership.LeaseTTLMs, c.Membership.RenewMs = 2000, 500
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	return &c
}

// tagOf is the tag of cfg's resolved configuration.
func tagOf(t *testing.T, cfg *config.Config) string {
	t.Helper()
	resolved, err := cfg.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	return results.ConfigTag(resolved)
}

type memorySink struct {
	mu   sync.Mutex
	recs []results.RequestRecord
}

func (s *memorySink) Write(r results.RequestRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recs = append(s.recs, r)
	return nil
}

func listenLoopback(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// testCluster is a deployment served from the test process over real
// loopback gRPC: one replica per shard (each serving metrics), optionally a
// router, and a real etcd for membership and discovery.
type testCluster struct {
	m   *membership.Etcd
	ctx context.Context
}

// Its replicas and router announce configuration tag tag.
func startTestCluster(t *testing.T, cfg *config.Config, withRouter bool, tag string) *testCluster {
	t.Helper()
	e := etcdtest.Start(t)
	log := slog.New(slog.DiscardHandler)
	m, err := membership.Connect([]string{e.ClientURL()}, membership.EtcdConfig{Prefix: "/cairn",
		WorkerTTL: 2 * time.Second, CallTimeout: 2 * time.Second}, log)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	t.Cleanup(func() { cancel(); wg.Wait(); _ = m.Close() })

	n := cfg.Index.Shards
	smap, err := shardmap.Uniform(1, n, 1, cfg.Index.VnodesPerNode, setup.ReplicaNode)
	if err != nil {
		t.Fatal(err)
	}
	lis := make([]net.Listener, n)
	addrs := map[sm.NodeID]string{}
	for s := range n {
		lis[s] = listenLoopback(t)
		addrs[setup.ReplicaNode(s, 0)] = lis[s].Addr().String()
	}
	if err := m.PublishShardMap(ctx, membership.ShardMap{Map: smap, Addrs: addrs}); err != nil {
		t.Fatal(err)
	}
	for s := range n {
		srv := NewIndexServer(index.NewReplica(setup.Replica(cfg, uint32(s), 1)), NewClock())
		gs := grpc.NewServer()
		cairnv1.RegisterIndexServiceServer(gs, srv)
		node := setup.ReplicaNode(s, 0)
		reg := obs.NewRegistry()
		reg.MustRegister(srv.ReplicaCollector(prometheus.Labels{"node": string(node)}))
		ml := listenLoopback(t)
		ann := membership.Announcement{Kind: "replica", Node: node, Addr: addrs[node], MapEpoch: 1, MetricsAddr: ml.Addr().String(), ConfigTag: tag}
		wg.Go(func() { _ = obs.Serve(ctx, ml, reg) })
		wg.Go(func() { srv.Run(ctx) })
		wg.Go(func() { _ = ServeAnnounced(ctx, gs, lis[s], m, ann, 2*time.Second) })
	}
	if withRouter {
		source, policy, err := setup.Policy(cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		pool := NewPool(grpc.WithTransportCredentials(insecure.NewCredentials()))
		t.Cleanup(pool.Close)
		rsrv := NewRouterServer(route.New(setup.Router(cfg, "router-1", setup.Workers(cfg), source, policy, smap)), setup.Namespace(cfg).ID(),
			NewClock(), IndexClientsAt(pool, addrs), setup.Ms(cfg.Router.Lookup.TimeoutMs))
		rl := listenLoopback(t)
		rgs := grpc.NewServer()
		cairnv1.RegisterRouterServiceServer(rgs, rsrv)
		wg.Go(func() { _ = rsrv.Run(ctx, m) })
		wg.Go(func() {
			_ = ServeAnnounced(ctx, rgs, rl, m, membership.Announcement{Kind: "router", Node: "router-1", Addr: rl.Addr().String(), MapEpoch: 1, ConfigTag: tag}, 2*time.Second)
		})
	}
	return &testCluster{m: m, ctx: ctx}
}

// A whole live run over real loopback gRPC: two replicas and a router
// served from this process, workers and agents run by Run, membership and
// discovery through a real etcd.
func TestIntegrationLiveRunRoutesThroughTheDeployedIndex(t *testing.T) {
	cfg := liveConfig(t)
	cl := startTestCluster(t, cfg, true, tagOf(t, cfg))
	m, ctx, log := cl.m, cl.ctx, slog.New(slog.DiscardHandler)
	sink := &memorySink{}
	var mu sync.Mutex
	scrapes := map[string]int{}
	out, err := Run(ctx, RunConfig{Config: cfg, Members: m, Sink: sink, Log: log, Wait: 10 * time.Second, Drain: 20 * time.Second,
		ConfigTag: tagOf(t, cfg), ScrapeEvery: time.Second, Scrape: func(node string, _ time.Time, body []byte) error {
			mu.Lock()
			defer mu.Unlock()
			if len(body) > 0 {
				scrapes[node]++
			}
			return nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	for _, inv := range out.Invariants {
		if !inv.Passed {
			t.Errorf("invariant %s failed: %s", inv.Name, inv.Detail)
		}
	}
	if out.Requests == 0 || out.Requests != len(sink.recs) || out.Unfinished != 0 || out.RouteErrors != 0 {
		t.Fatalf("output %+v with %d records", out, len(sink.recs))
	}
	// Every completed request was issued, and the window saw arrivals.
	if d := out.Dispatch; d.Due == 0 || d.Issued == 0 || d.LateNs.N < out.Requests {
		t.Fatalf("dispatch %+v for %d requests", d, out.Requests)
	}
	claimed, reused, queried := 0, 0, 0
	for _, r := range sink.recs {
		claimed += r.ClaimedBlocks
		reused += r.TrueBlocks
		queried += r.SegmentsQueried
		if r.Router != "router-1" || r.Worker < 1 || r.Worker > 4 || r.DoneNs < r.ArriveNs {
			t.Fatalf("bad record %+v", r)
		}
	}
	// Shared system prompts mean later requests find earlier ones' blocks
	// through the index; nothing more specific is asserted about a timed run.
	if claimed == 0 || reused == 0 || queried == 0 {
		t.Fatalf("no reuse through the index: claimed %d, reused %d, segments queried %d", claimed, reused, queried)
	}
	if scrapes["replica-0-0"] < 2 {
		t.Fatalf("scrapes %v, want at least the first and the last of replica-0-0", scrapes)
	}
	t.Logf("%d requests, %d blocks claimed, %d reused, transport %+v, scrapes %v", out.Requests, claimed, reused, out.Transport, scrapes)
}

// A router configured for another sweep point (here, another segment
// length) would look up the wrong shards without any error, so the run
// refuses to start.
func TestIntegrationLiveRunRefusesComponentsOfAnotherConfiguration(t *testing.T) {
	cfg := liveConfig(t)
	other := *cfg
	other.Index.SegmentLen = 16
	cl := startTestCluster(t, cfg, true, tagOf(t, &other))
	_, err := Run(cl.ctx, RunConfig{Config: cfg, Members: cl.m, Sink: &memorySink{}, Log: slog.New(slog.DiscardHandler),
		Wait: 10 * time.Second, Drain: time.Second, ConfigTag: tagOf(t, cfg), ScrapeEvery: time.Second})
	if err == nil {
		t.Fatal("a run started against components of another configuration")
	}
	// The run waits for the router's announcement, so the router is always
	// named; replicas only if they had announced by then.
	if !strings.Contains(err.Error(), "router-1") {
		t.Errorf("error does not name router-1: %v", err)
	}
}

type scrapeStore struct {
	mu      sync.Mutex
	scrapes []results.Scrape
}

func (s *scrapeStore) add(node string, at time.Time, body []byte) error {
	head := fmt.Sprintf("# scraped_at %s unix_ns %d\n", at.UTC().Format(time.RFC3339Nano), at.UnixNano())
	sc, err := results.ParseScrape(node, append([]byte(head), body...))
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.scrapes = append(s.scrapes, sc)
	return nil
}

func TestIntegrationLoadGeneratorIsFullyAppliedByTheReplicas(t *testing.T) {
	c := config.Default()
	c.Experiment, c.Mode, c.Seed, c.Workload.Kind = "index-scaling", config.ModeLive, 1, "mutations"
	c.DurationS, c.WarmupS = 3, 1
	c.Fleet.Workers = 8
	// Caches too large to fill in the run: every mutation stores a new block.
	c.Workload.Mutations = config.Mutations{RatePerWorker: 2000, BlocksPerWorker: 100000, ChainBlocks: 16}
	c.Index.Shards, c.Index.Replicas = 2, 1
	c.Membership.LeaseTTLMs, c.Membership.RenewMs = 2000, 500
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	cl := startTestCluster(t, &c, false, tagOf(t, &c))
	store := &scrapeStore{}
	out, err := LoadGen(cl.ctx, RunConfig{Config: &c, Members: cl.m, Log: slog.New(slog.DiscardHandler), Wait: 10 * time.Second,
		ConfigTag: tagOf(t, &c), Drain: 20 * time.Second, ScrapeEvery: 500 * time.Millisecond, Scrape: store.add})
	if err != nil {
		t.Fatal(err)
	}
	if !out.Invariants[0].Passed {
		t.Fatalf("invariant: %+v", out.Invariants[0])
	}
	last := out.Series[len(out.Series)-1]
	if last.Pending+last.Unacked != 0 || last.Acked != last.Offered {
		t.Fatalf("backlog never drained: %+v", last)
	}
	sum := results.ComputeLoadSummary(out.Series, store.scrapes, &c, out.StartUnixNs, out.OfferEndNs)
	// With one replica per shard, every offered mutation is applied exactly
	// once, so the final scrapes account for every mutation.
	var applied float64
	for _, r := range sum.Replicas {
		var final float64
		for _, s := range store.scrapes {
			if s.Node == r.Node {
				final = s.Value["cairn_replica_mutations_applied_total"]
			}
		}
		applied += final
	}
	if uint64(applied) != last.Offered || len(sum.Replicas) != 2 {
		t.Fatalf("replicas applied %.0f mutations, agents offered %d (%d replicas scraped)", applied, last.Offered, len(sum.Replicas))
	}
	// And every block was new: the replicas hold one key per mutation.
	var keys float64
	for _, r := range sum.Replicas {
		keys += *r.KeysEnd
	}
	if uint64(keys) != last.Offered {
		t.Fatalf("replicas hold %.0f keys after %d stores of distinct blocks", keys, last.Offered)
	}
	// The generator's pacing, loosely: 8 workers at 2,000 mutations/s.
	if sum.OfferedPerS == nil || sum.AckedPerS == nil || sum.AppliedPerS == nil || sum.BacklogMax == nil {
		t.Fatalf("summary left a rate unmeasured: %+v", sum)
	}
	if *sum.OfferedPerS < 0.65*16000 || *sum.OfferedPerS > 1.35*16000 {
		t.Fatalf("offered %.0f mutations/s, configured 16,000", *sum.OfferedPerS)
	}
	if sum.DrainedAtNs == nil {
		t.Fatal("summary says the backlog never drained")
	}
	t.Logf("offered %.0f/s, acked %.0f/s, applied %.0f/s, backlog max %d, drained %.2f s after offering stopped, transport %+v",
		*sum.OfferedPerS, *sum.AckedPerS, *sum.AppliedPerS, *sum.BacklogMax, float64(*sum.DrainedAtNs-sum.OfferEndNs)/1e9, out.Transport)
}

// The load generator split over two processes (here two LoadGen calls,
// each with its half of the fleet and three connections per replica)
// from a shared start: merged, the parts are the whole fleet's run, and
// the replicas apply every mutation of both exactly once.
func TestIntegrationSplitLoadGeneratorIsTheWholeFleet(t *testing.T) {
	c := config.Default()
	c.Experiment, c.Mode, c.Seed, c.Workload.Kind = "index-scaling", config.ModeLive, 1, "mutations"
	c.DurationS, c.WarmupS = 4, 1
	c.Fleet.Workers = 9
	c.Workload.Mutations = config.Mutations{RatePerWorker: 2000, BlocksPerWorker: 100000, ChainBlocks: 16}
	c.Index.Shards, c.Index.Replicas = 2, 1
	c.Membership.LeaseTTLMs, c.Membership.RenewMs = 2000, 500
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	cl := startTestCluster(t, &c, false, tagOf(t, &c))
	store := &scrapeStore{}
	startAt := time.Now().Add(3 * time.Second)
	outs := make([]*LoadGenOutput, 2)
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i := range 2 {
		rc := RunConfig{Config: &c, Members: cl.m, Log: slog.New(slog.DiscardHandler), Wait: 10 * time.Second,
			ConfigTag: tagOf(t, &c), Drain: 20 * time.Second, ScrapeEvery: 500 * time.Millisecond,
			Connections: 3, Part: i + 1, Parts: 2, StartAt: startAt}
		if i == 0 {
			rc.Scrape = store.add
		}
		wg.Go(func() { outs[i], errs[i] = LoadGen(cl.ctx, rc) })
	}
	wg.Wait()
	var parts []results.LoadPart
	for i, out := range outs {
		if errs[i] != nil {
			t.Fatalf("part %d: %v", i+1, errs[i])
		}
		if !out.Invariants[0].Passed {
			t.Fatalf("part %d invariant: %+v", i+1, out.Invariants[0])
		}
		if d := time.Duration(out.StartUnixNs - startAt.UnixNano()); d < 0 || d > 200*time.Millisecond {
			t.Fatalf("part %d started %v after the shared start", i+1, d)
		}
		parts = append(parts, results.LoadPart{Part: i + 1, Parts: 2, StartUnixNs: out.StartUnixNs, OfferEndNs: out.OfferEndNs, Series: out.Series})
	}
	series, start, offerEnd, err := results.MergeLoadSeries(parts)
	if err != nil {
		t.Fatal(err)
	}
	last := series[len(series)-1]
	whole := outs[0].Series[len(outs[0].Series)-1].Offered + outs[1].Series[len(outs[1].Series)-1].Offered
	if last.Offered != whole || last.Acked != whole || last.Pending+last.Unacked != 0 {
		t.Fatalf("merged run ends %+v; the parts offered %d", last, whole)
	}
	sum := results.ComputeLoadSummary(series, store.scrapes, &c, start, offerEnd)
	var applied, keys float64
	for _, r := range sum.Replicas {
		final := 0.0 // at the last scrape
		for _, s := range store.scrapes {
			if s.Node == r.Node {
				final = s.Value["cairn_replica_mutations_applied_total"]
			}
		}
		applied += final
		keys += *r.KeysEnd
	}
	if uint64(applied) != whole || uint64(keys) != whole || len(sum.Replicas) != 2 {
		t.Fatalf("replicas applied %.0f mutations and hold %.0f keys; the parts offered %d", applied, keys, whole)
	}
	// 9 workers at 2,000 mutations/s, loosely.
	if sum.OfferedPerS == nil || *sum.OfferedPerS < 0.65*18000 || *sum.OfferedPerS > 1.35*18000 || sum.DrainedAtNs == nil {
		t.Fatalf("merged summary: offered %v/s, drained at %v", sum.OfferedPerS, sum.DrainedAtNs)
	}
}
