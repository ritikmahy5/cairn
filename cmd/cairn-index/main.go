// Command cairn-index serves one replica of one index shard.
//
// It reads the shard map from etcd, finds the shard its node holds, serves
// IndexService over gRPC, and announces itself in etcd for as long as it
// runs. It starts empty: the index is advisory and refills from the
// agents' mutations.
//
// Exit status: 0 after a clean shutdown (SIGINT or SIGTERM), 1 on an
// invalid configuration or a runtime failure, 2 on a usage error.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/live"
	"github.com/ritikmahy5/cairn/internal/membership"
	"github.com/ritikmahy5/cairn/internal/obs"
	"github.com/ritikmahy5/cairn/internal/results"
	"github.com/ritikmahy5/cairn/internal/setup"
	"github.com/ritikmahy5/cairn/internal/sm"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stderr))
}

func run(ctx context.Context, args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("cairn-index", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", "", "run configuration whose index section configures the replica (required)")
	point := fs.Int("point", 0, "for a configuration with a sweep, the point (1-based) this replica serves")
	node := fs.String("node", "", "this replica's node name in the shard map, e.g. replica-0-1 (required)")
	listen := fs.String("listen", ":7000", "gRPC listen address")
	endpoints := fs.String("etcd", "localhost:2379", "comma-separated etcd endpoints")
	prefix := fs.String("prefix", "/cairn", "etcd key prefix")
	announceTTL := fs.Duration("announce-ttl", 3*time.Second, "lease time-to-live of this replica's announcement (whole seconds)")
	mapWait := fs.Duration("map-wait", time.Minute, "how long to wait for a shard map to be published")
	metrics := fs.String("metrics", ":9100", "Prometheus metrics listen address (empty: no metrics)")
	pprofAddr := fs.String("pprof", "", "serve Go profiles (/debug/pprof/) on this address, for diagnosing (empty: off)")
	metricsAdvertise := fs.String("metrics-advertise", "", "address others scrape metrics at (default: the advertised host with the metrics port)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *cfgPath == "" || *node == "" || fs.NArg() != 0 {
		_, _ = fmt.Fprintln(stderr, "cairn-index: -config and -node are required and no arguments are taken")
		fs.Usage()
		return 2
	}
	log := slog.New(slog.NewTextHandler(stderr, nil)).With("node", *node)
	if err := obs.StartProfiles(ctx, *pprofAddr, log); err != nil {
		log.Error("cairn-index failed", "err", err)
		return 1
	}
	if err := serve(ctx, log, *cfgPath, *point, sm.NodeID(*node), *listen, *metrics, *metricsAdvertise, strings.Split(*endpoints, ","), *prefix, *announceTTL, *mapWait); err != nil {
		log.Error("cairn-index failed", "err", err)
		return 1
	}
	log.Info("stopped")
	return 0
}

func serve(ctx context.Context, log *slog.Logger, cfgPath string, point int, node sm.NodeID, listen, metrics, metricsAdvertise string, endpoints []string,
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
	m, err := membership.Connect(endpoints, membership.EtcdConfig{Prefix: prefix,
		WorkerTTL: setup.Ms(cfg.Membership.LeaseTTLMs), CallTimeout: 5 * time.Second}, log)
	if err != nil {
		return err
	}
	defer func() { _ = m.Close() }()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	first, following, err := live.FollowShardMap(ctx, m, mapWait, func(s membership.ShardMap) {
		// Moving shards between replicas is not implemented: keep serving
		// the old epoch, whose requests remain answerable; routers and
		// agents on the new epoch get epoch errors and stop using us.
		log.Warn("a newer shard map was published; this replica keeps serving the epoch it started with",
			"new_epoch", s.Map.Epoch())
	})
	if err != nil {
		return err
	}
	mapFailed := live.StopOnError(following, cancel)
	var shard *uint32
	for _, s := range first.Map.Shards() {
		for _, r := range s.Replicas {
			if r == node {
				id := s.ID
				shard = &id
			}
		}
	}
	if shard == nil {
		return fmt.Errorf("node %q holds no shard in shard map epoch %d", node, first.Map.Epoch())
	}
	rc := setup.Replica(cfg, *shard, first.Map.Epoch())
	if err := rc.Validate(); err != nil {
		return err
	}
	srv := live.NewIndexServer(index.NewReplica(rc), live.NewClock())

	lis, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	gs := grpc.NewServer()
	cairnv1.RegisterIndexServiceServer(gs, srv)
	hs := health.NewServer()
	healthpb.RegisterHealthServer(gs, hs)

	ann := membership.Announcement{Kind: "replica", Node: node, Addr: first.Addrs[node], MapEpoch: first.Map.Epoch(),
		ConfigTag: results.ConfigTag(resolved)}
	if metrics != "" {
		reg := obs.NewRegistry()
		reg.MustRegister(srv.ReplicaCollector(prometheus.Labels{"node": string(node), "shard": strconv.FormatUint(uint64(*shard), 10)}))
		mlis, err := net.Listen("tcp", metrics)
		if err != nil {
			return err
		}
		ann.MetricsAddr = metricsAdvertise
		if ann.MetricsAddr == "" {
			if ann.MetricsAddr, err = live.MetricsAddr(ann.Addr, mlis.Addr().String()); err != nil {
				return err
			}
		}
		go func() {
			if err := obs.Serve(ctx, mlis, reg); err != nil {
				log.Error("metrics server failed", "err", err)
			}
		}()
	}

	go srv.Run(ctx)
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	log.Info("serving", "shard", *shard, "map_epoch", first.Map.Epoch(), "listen", lis.Addr().String(), "addr", ann.Addr,
		"metrics", ann.MetricsAddr)
	err = live.ServeAnnounced(ctx, gs, lis, m, ann, announceTTL)
	if merr := mapFailed(); merr != nil {
		return fmt.Errorf("following the shard map: %w", merr)
	}
	return err
}
