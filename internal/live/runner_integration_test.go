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

// A whole live run over real loopback gRPC: two replicas and a router
// served from this process, workers and agents run by Run, membership and
// discovery through a real etcd.
func TestIntegrationLiveRunRoutesThroughTheDeployedIndex(t *testing.T) {
	e := etcdtest.Start(t)
	cfg := liveConfig(t)
	log := slog.New(slog.DiscardHandler)
	m, err := membership.Connect([]string{e.ClientURL()}, membership.EtcdConfig{Prefix: "/cairn",
		WorkerTTL: 2 * time.Second, CallTimeout: 2 * time.Second}, log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()

	// Replicas, one per shard.
	lis := []net.Listener{listenLoopback(t), listenLoopback(t)}
	smap, err := shardmap.Uniform(1, 2, 1, cfg.Index.VnodesPerNode, setup.ReplicaNode)
	if err != nil {
		t.Fatal(err)
	}
	addrs := map[sm.NodeID]string{"replica-0-0": lis[0].Addr().String(), "replica-1-0": lis[1].Addr().String()}
	if err := m.PublishShardMap(ctx, membership.ShardMap{Map: smap, Addrs: addrs}); err != nil {
		t.Fatal(err)
	}
	for s := range 2 {
		srv := NewIndexServer(index.NewReplica(setup.Replica(cfg, uint32(s), 1)), NewClock())
		gs := grpc.NewServer()
		cairnv1.RegisterIndexServiceServer(gs, srv)
		node := setup.ReplicaNode(s, 0)
		ann := membership.Announcement{Kind: "replica", Node: node, Addr: addrs[node], MapEpoch: 1}
		if s == 0 { // one replica serves metrics, to check scraping
			reg := obs.NewRegistry()
			reg.MustRegister(srv.ReplicaCollector(prometheus.Labels{"node": string(node)}))
			ml := listenLoopback(t)
			ann.MetricsAddr = ml.Addr().String()
			wg.Go(func() { _ = obs.Serve(ctx, ml, reg) })
		}
		wg.Go(func() { srv.Run(ctx) })
		wg.Go(func() { _ = ServeAnnounced(ctx, gs, lis[s], m, ann, 2*time.Second) })
	}

	// The router.
	source, policy, err := setup.Policy(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	pool := NewPool(grpc.WithTransportCredentials(insecure.NewCredentials()))
	defer pool.Close()
	rsrv := NewRouterServer(route.New(setup.Router(cfg, setup.Workers(cfg), source, policy, smap)), setup.Namespace(cfg).ID(),
		NewClock(), IndexClientsAt(pool, addrs), setup.Ms(cfg.Router.Lookup.TimeoutMs))
	rl := listenLoopback(t)
	rgs := grpc.NewServer()
	cairnv1.RegisterRouterServiceServer(rgs, rsrv)
	wg.Go(func() { _ = rsrv.Run(ctx, m) })
	wg.Go(func() {
		_ = ServeAnnounced(ctx, rgs, rl, m, membership.Announcement{Kind: "router", Node: "router-1", Addr: rl.Addr().String(), MapEpoch: 1}, 2*time.Second)
	})

	sink := &memorySink{}
	var mu sync.Mutex
	scrapes := map[string]int{}
	out, err := Run(ctx, RunConfig{Config: cfg, Members: m, Sink: sink, Log: log, Wait: 10 * time.Second, Drain: 20 * time.Second,
		ScrapeEvery: time.Second, Scrape: func(node string, _ time.Time, body []byte) error {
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
