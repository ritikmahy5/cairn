// Command cairn-router serves cache-aware routing decisions.
//
// It reads the shard map from etcd, follows worker liveness there, looks
// up prompt prefixes in the index replicas, and serves RouterService over
// gRPC. It announces itself in etcd for as long as it runs.
//
// Exit status: 0 after a clean shutdown (SIGINT or SIGTERM), 1 on an
// invalid configuration or a runtime failure, 2 on a usage error.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/live"
	"github.com/ritikmahy5/cairn/internal/membership"
	"github.com/ritikmahy5/cairn/internal/obs"
	"github.com/ritikmahy5/cairn/internal/results"
	"github.com/ritikmahy5/cairn/internal/route"
	"github.com/ritikmahy5/cairn/internal/setup"
	"github.com/ritikmahy5/cairn/internal/sm"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stderr))
}

func run(ctx context.Context, args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("cairn-router", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", "", "run configuration whose router, index and fleet sections configure the router (required)")
	point := fs.Int("point", 0, "for a configuration with a sweep, the point (1-based) this router serves")
	node := fs.String("node", "", "this router's node name, e.g. router-1 (required)")
	listen := fs.String("listen", ":7100", "gRPC listen address")
	advertise := fs.String("advertise", "", "address other components reach this router at (required)")
	endpoints := fs.String("etcd", "localhost:2379", "comma-separated etcd endpoints")
	prefix := fs.String("prefix", "/cairn", "etcd key prefix")
	announceTTL := fs.Duration("announce-ttl", 3*time.Second, "lease time-to-live of this router's announcement (whole seconds)")
	mapWait := fs.Duration("map-wait", time.Minute, "how long to wait for a shard map to be published")
	metrics := fs.String("metrics", ":9100", "Prometheus metrics listen address (empty: no metrics)")
	redisAddr := fs.String("redis", "", "for router.policy shared_store: the Redis holding the shared store")
	pprofAddr := fs.String("pprof", "", "serve Go profiles (/debug/pprof/) on this address, for diagnosing (empty: off)")
	metricsAdvertise := fs.String("metrics-advertise", "", "address others scrape metrics at (default: the advertised host with the metrics port)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *cfgPath == "" || *node == "" || *advertise == "" || fs.NArg() != 0 {
		_, _ = fmt.Fprintln(stderr, "cairn-router: -config, -node and -advertise are required and no arguments are taken")
		fs.Usage()
		return 2
	}
	log := slog.New(slog.NewTextHandler(stderr, nil)).With("node", *node)
	if err := obs.StartProfiles(ctx, *pprofAddr, log); err != nil {
		log.Error("cairn-router failed", "err", err)
		return 1
	}
	err := serve(ctx, log, *cfgPath, *point, sm.NodeID(*node), *listen, *advertise, *metrics, *metricsAdvertise, *redisAddr, strings.Split(*endpoints, ","), *prefix, *announceTTL, *mapWait)
	if err != nil {
		log.Error("cairn-router failed", "err", err)
		return 1
	}
	log.Info("stopped")
	return 0
}

func serve(ctx context.Context, log *slog.Logger, cfgPath string, point int, node sm.NodeID, listen, advertise, metrics, metricsAdvertise, redisAddr string, endpoints []string,
	prefix string, announceTTL, mapWait time.Duration) error {
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return fmt.Errorf("%s: invalid configuration: %w", cfgPath, err)
	}
	if cfg, err = cfg.Point(point); err != nil {
		return fmt.Errorf("%s: %w; choose one with -point", cfgPath, err)
	}
	resolved, err := cfg.Marshal()
	if err != nil {
		return err
	}
	// The random policy draws from a stream seeded by the run's seed and
	// this router's name, so each router draws differently but every run
	// with the same seed draws the same.
	h := sha256.Sum256([]byte("cairn/router/" + string(node)))
	source, policy, err := setup.Policy(cfg, rand.New(rand.NewPCG(cfg.Seed, binary.LittleEndian.Uint64(h[:8]))))
	if err != nil {
		return err
	}
	switch {
	case source == route.SourceNone, source == route.SourceApproximate, source == route.SourceIndex:
	case source == route.SourceFullReplica && cfg.Router.Policy == "full_replica":
		// Every router holds the whole index, fed by every agent.
	default:
		return fmt.Errorf("router.policy %q needs the simulator (its knowledge source %q is not served over the network)", cfg.Router.Policy, source)
	}

	m, err := membership.Connect(endpoints, membership.EtcdConfig{Prefix: prefix,
		WorkerTTL: setup.Ms(cfg.Membership.LeaseTTLMs), CallTimeout: 5 * time.Second}, log)
	if err != nil {
		return err
	}
	defer func() { _ = m.Close() }()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	pool := live.NewPool(grpc.WithTransportCredentials(insecure.NewCredentials()))
	defer pool.Close()
	var first membership.ShardMap
	var clients live.IndexClients
	mapFailed := func() error { return nil }
	if cfg.Router.Policy == "shared_store" {
		// The shared-store baseline looks up every segment in one Redis.
		if redisAddr == "" {
			return fmt.Errorf("router.policy shared_store needs -redis")
		}
		store := live.NewSharedStore(redisAddr)
		defer func() { _ = store.Close() }()
		first, clients = membership.ShardMap{Map: live.StoreMap()}, store.Clients()
	} else {
		var following <-chan error
		first, following, err = live.FollowShardMap(ctx, m, mapWait, func(s membership.ShardMap) {
			log.Warn("a newer shard map was published; this router keeps using the epoch it started with",
				"new_epoch", s.Map.Epoch())
		})
		if err != nil {
			return err
		}
		clients = live.IndexClientsAt(pool, first.Addrs)
		mapFailed = live.StopOnError(following, cancel)
	}
	rc := setup.Router(cfg, node, setup.Workers(cfg), source, policy, first.Map)
	// A full-replica router's copy of the index serves the published map
	// (whose single shard lists the routers) and is applied by
	// router.full_replica_threads goroutines, outside the routing loop.
	var copyOfIndex *live.FullCopy
	if source == route.SourceFullReplica {
		copyOfIndex = live.NewFullCopy(cfg.Router.FullReplicaThreads, setup.Replica(cfg, 0, first.Map.Epoch()), live.NewClock())
		rc.FullLookup = copyOfIndex.Lookup
	}
	if err := rc.Validate(); err != nil {
		return err
	}
	timeout := setup.Ms(cfg.Router.Lookup.TimeoutMs)
	srv := live.NewRouterServer(route.New(rc), setup.Namespace(cfg).ID(), live.NewClock(), clients, timeout)

	lis, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	gs := grpc.NewServer()
	cairnv1.RegisterRouterServiceServer(gs, srv)
	if copyOfIndex != nil {
		cairnv1.RegisterIndexServiceServer(gs, copyOfIndex.Ingester())
	}
	hs := health.NewServer()
	healthpb.RegisterHealthServer(gs, hs)

	ann := membership.Announcement{Kind: "router", Node: node, Addr: advertise, MapEpoch: first.Map.Epoch(),
		ConfigTag: results.ConfigTag(resolved)}
	if metrics != "" {
		reg := obs.NewRegistry()
		reg.MustRegister(srv.RouterCollector(prometheus.Labels{"node": string(node)}),
			srv.LookupHistogram(prometheus.Labels{"node": string(node)}))
		if copyOfIndex != nil {
			reg.MustRegister(copyOfIndex.Collector(prometheus.Labels{"node": string(node)}))
		}
		mlis, err := net.Listen("tcp", metrics)
		if err != nil {
			return err
		}
		ann.MetricsAddr = metricsAdvertise
		if ann.MetricsAddr == "" {
			if ann.MetricsAddr, err = live.MetricsAddr(advertise, mlis.Addr().String()); err != nil {
				return err
			}
		}
		go func() {
			if err := obs.Serve(ctx, mlis, reg); err != nil {
				log.Error("metrics server failed", "err", err)
			}
		}()
	}

	if copyOfIndex != nil {
		go copyOfIndex.Run(ctx)
	}
	routed := make(chan error, 1)
	go func() {
		err := srv.Run(ctx, m)
		cancel() // routing stopped, so stop serving too
		routed <- err
	}()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	log.Info("serving", "policy", cfg.Router.Policy, "map_epoch", first.Map.Epoch(), "workers", cfg.Fleet.Workers,
		"listen", lis.Addr().String(), "addr", advertise, "metrics", ann.MetricsAddr)
	err = live.ServeAnnounced(ctx, gs, lis, m, ann, announceTTL)
	cancel()
	if rerr := <-routed; rerr != nil && err == nil {
		err = rerr
	}
	if merr := mapFailed(); merr != nil {
		err = fmt.Errorf("following the shard map: %w", merr)
	}
	return err
}
