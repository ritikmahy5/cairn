//go:build integration

package live

import (
	"context"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/etcdtest"
	"github.com/ritikmahy5/cairn/internal/membership"
	"github.com/ritikmahy5/cairn/internal/obs"
	"github.com/ritikmahy5/cairn/internal/route"
	"github.com/ritikmahy5/cairn/internal/setup"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// startFullReplicaCluster serves cfg.Router.Replicas full-replica routers
// from the test process over loopback gRPC, as cairn-router does: each
// holds the whole index, takes agents' Ingest streams and serves metrics,
// and the published shard map's single shard lists the routers.
func startFullReplicaCluster(t *testing.T, cfg *config.Config) *testCluster {
	t.Helper()
	e := etcdtest.Start(t)
	m, err := membership.Connect([]string{e.ClientURL()}, membership.EtcdConfig{Prefix: "/cairn",
		WorkerTTL: 2 * time.Second, CallTimeout: 2 * time.Second}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	t.Cleanup(func() { cancel(); wg.Wait(); _ = m.Close() })

	smap, err := setup.IndexMap(cfg, 1)
	if err != nil {
		t.Fatal(err)
	}
	nodes := smap.Shards()[0].Replicas
	lis := map[sm.NodeID]net.Listener{}
	addrs := map[sm.NodeID]string{}
	for _, n := range nodes {
		lis[n] = listenLoopback(t)
		addrs[n] = lis[n].Addr().String()
	}
	if err := m.PublishShardMap(ctx, membership.ShardMap{Map: smap, Addrs: addrs}); err != nil {
		t.Fatal(err)
	}
	source, policy, err := setup.Policy(cfg, nil)
	if err != nil || source != route.SourceFullReplica {
		t.Fatalf("policy %q: source %q, %v", cfg.Router.Policy, source, err)
	}
	tag := tagOf(t, cfg)
	for _, n := range nodes {
		rc := setup.Router(cfg, n, setup.Workers(cfg), source, policy, smap)
		copyOfIndex := NewFullCopy(cfg.Router.FullReplicaThreads, setup.Replica(cfg, 0, smap.Epoch()), NewClock())
		rc.FullLookup = copyOfIndex.Lookup
		srv := NewRouterServer(route.New(rc), setup.Namespace(cfg).ID(), NewClock(), nil, setup.Ms(cfg.Router.Lookup.TimeoutMs))
		gs := grpc.NewServer()
		cairnv1.RegisterRouterServiceServer(gs, srv)
		cairnv1.RegisterIndexServiceServer(gs, copyOfIndex.Ingester())
		reg := obs.NewRegistry()
		reg.MustRegister(srv.RouterCollector(prometheus.Labels{"node": string(n)}))
		reg.MustRegister(copyOfIndex.Collector(prometheus.Labels{"node": string(n)}))
		wg.Go(func() { copyOfIndex.Run(ctx) })
		ml := listenLoopback(t)
		ann := membership.Announcement{Kind: "router", Node: n, Addr: addrs[n], MapEpoch: 1, MetricsAddr: ml.Addr().String(), ConfigTag: tag}
		wg.Go(func() { _ = obs.Serve(ctx, ml, reg) })
		wg.Go(func() { _ = srv.Run(ctx, m) })
		wg.Go(func() { _ = ServeAnnounced(ctx, gs, lis[n], m, ann, 2*time.Second) })
	}
	return &testCluster{m: m, ctx: ctx}
}

// Every mutation reaches every full-replica router, and every router's
// acknowledgements reach the agents, so the load generator's backlog
// drains and each router applies everything offered.
func TestIntegrationFullReplicaRoutersApplyEveryMutation(t *testing.T) {
	c := config.Default()
	c.Experiment, c.Mode, c.Seed, c.Workload.Kind = "index-scaling", config.ModeLive, 1, "mutations"
	c.DurationS, c.WarmupS = 3, 1
	c.Fleet.Workers = 8
	c.Workload.Mutations = config.Mutations{RatePerWorker: 2000, BlocksPerWorker: 100000, ChainBlocks: 16}
	c.Router.Policy, c.Router.Replicas, c.Router.FullReplicaThreads = "full_replica", 2, 4
	c.Membership.LeaseTTLMs, c.Membership.RenewMs = 2000, 500
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	cl := startFullReplicaCluster(t, &c)
	store := &scrapeStore{}
	out, err := LoadGen(cl.ctx, RunConfig{Config: &c, Members: cl.m, Log: slog.New(slog.DiscardHandler), Wait: 10 * time.Second,
		ConfigTag: tagOf(t, &c), Drain: 20 * time.Second, ScrapeEvery: 500 * time.Millisecond, Scrape: store.add})
	if err != nil {
		t.Fatal(err)
	}
	last := out.Series[len(out.Series)-1]
	if !out.Invariants[0].Passed || last.Pending+last.Unacked != 0 || last.Acked != last.Offered {
		t.Fatalf("invariant %+v, last sample %+v: the backlog never drained", out.Invariants[0], last)
	}
	final := map[string]float64{}
	for _, s := range store.scrapes {
		if v, ok := s.Value["cairn_replica_mutations_applied_total"]; ok {
			final[s.Node] = v
		}
	}
	for _, n := range []string{"router-1", "router-2"} {
		if final[n] != float64(last.Offered) {
			t.Errorf("%s applied %v mutations, %d were offered", n, final[n], last.Offered)
		}
	}
}

// A live run routes through full-replica routers: requests find earlier
// requests' blocks in the routers' own copies of the index.
func TestIntegrationLiveRunRoutesThroughFullReplicaRouters(t *testing.T) {
	cfg := liveConfig(t)
	cfg.Router.Policy, cfg.Router.Replicas, cfg.Router.FullReplicaThreads = "full_replica", 2, 3
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	cl := startFullReplicaCluster(t, cfg)
	sink := &memorySink{}
	out, err := Run(cl.ctx, RunConfig{Config: cfg, Members: cl.m, Sink: sink, Log: slog.New(slog.DiscardHandler),
		Wait: 10 * time.Second, Drain: 20 * time.Second, ConfigTag: tagOf(t, cfg), ScrapeEvery: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	for _, inv := range out.Invariants {
		if !inv.Passed {
			t.Errorf("invariant %s failed: %s", inv.Name, inv.Detail)
		}
	}
	claimed, reused, queried := 0, 0, 0
	for _, r := range sink.recs {
		claimed += r.ClaimedBlocks
		reused += r.TrueBlocks
		queried += r.SegmentsQueried
	}
	if out.Requests == 0 || claimed == 0 || reused == 0 || queried != 0 {
		t.Fatalf("%d requests: %d blocks claimed, %d reused, %d segments looked up remotely (want none)", out.Requests, claimed, reused, queried)
	}
	t.Logf("%d requests, %d blocks claimed, %d reused, transport %+v", out.Requests, claimed, reused, out.Transport)
}
