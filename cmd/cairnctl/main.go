// Command cairnctl inspects and configures a running Cairn deployment.
//
// Usage:
//
//	cairnctl status [flags]                 report every component's health
//	cairnctl shardmap publish [flags]       publish a shard map for a run configuration
//
// Exit status: 0 on success (for status: everything healthy), 1 on failure
// or when something is unhealthy, 2 on a usage error.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/membership"
	"github.com/ritikmahy5/cairn/internal/setup"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

const usage = `usage: cairnctl <command> [flags]

commands:
  status              report the shard map, every replica and router, and live workers
  shardmap publish    publish the shard map a run configuration describes
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	switch {
	case len(args) >= 1 && args[0] == "status":
		return status(ctx, args[1:], stdout, stderr)
	case len(args) >= 2 && args[0] == "shardmap" && args[1] == "publish":
		return publish(ctx, args[2:], stdout, stderr)
	case len(args) == 1 && (args[0] == "help" || args[0] == "-h" || args[0] == "--help"):
		_, _ = fmt.Fprint(stdout, usage)
		return 0
	}
	_, _ = fmt.Fprint(stderr, usage)
	return 2
}

type etcdFlags struct {
	endpoints, prefix *string
}

func addEtcdFlags(fs *flag.FlagSet) etcdFlags {
	return etcdFlags{
		endpoints: fs.String("etcd", "localhost:2379", "comma-separated etcd endpoints"),
		prefix:    fs.String("prefix", "/cairn", "etcd key prefix"),
	}
}

func (f etcdFlags) connect(stderr io.Writer) (*membership.Etcd, error) {
	// Leases are not renewed by cairnctl; the worker TTL only has to be valid.
	return membership.Connect(strings.Split(*f.endpoints, ","), membership.EtcdConfig{Prefix: *f.prefix,
		WorkerTTL: 3 * time.Second, CallTimeout: 5 * time.Second}, slog.New(slog.NewTextHandler(stderr, nil)))
}

func status(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("cairnctl status", flag.ContinueOnError)
	fs.SetOutput(stderr)
	ef := addEtcdFlags(fs)
	routers := fs.Int("routers", 1, "number of routers that must be serving")
	timeout := fs.Duration("timeout", 2*time.Second, "health-check timeout per component")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 {
		return 2
	}
	m, err := ef.connect(stderr)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cairnctl: %v\n", err)
		return 1
	}
	defer func() { _ = m.Close() }()
	healthy, err := report(ctx, m, *routers, *timeout, stdout)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cairnctl: %v\n", err)
		return 1
	}
	if !healthy {
		return 1
	}
	return 0
}

// report prints the deployment's state and reports whether every replica
// in the shard map and at least wantRouters routers are announced and
// answer health checks.
func report(ctx context.Context, m *membership.Etcd, wantRouters int, timeout time.Duration, w io.Writer) (bool, error) {
	smap, err := currentShardMap(ctx, m, timeout)
	if err != nil {
		return false, err
	}
	anns, err := m.Announcements(ctx)
	if err != nil {
		return false, err
	}
	workers, err := m.Workers(ctx)
	if err != nil {
		return false, err
	}
	announced := map[string]membership.Announcement{}
	for _, a := range anns {
		announced[a.Kind+"/"+string(a.Node)] = a
	}

	healthy := true
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintf(tw, "shard map epoch %d: %d shards\n\n", smap.Map.Epoch(), len(smap.Map.Shards()))
	_, _ = fmt.Fprintln(tw, "KIND\tNODE\tSHARD\tADDRESS\tANNOUNCED\tHEALTH")
	for _, s := range smap.Map.Shards() {
		for _, n := range s.Replicas {
			a, ok := announced["replica/"+string(n)]
			ann := "no"
			if ok {
				ann = "epoch " + strconv.FormatUint(a.MapEpoch, 10)
			}
			h := check(ctx, smap.Addrs[n], timeout)
			if !ok || a.MapEpoch != smap.Map.Epoch() || h != "SERVING" {
				healthy = false
			}
			_, _ = fmt.Fprintf(tw, "replica\t%s\t%d\t%s\t%s\t%s\n", n, s.ID, smap.Addrs[n], ann, h)
		}
	}
	serving := 0
	for _, a := range anns {
		if a.Kind != "router" {
			continue
		}
		h := check(ctx, a.Addr, timeout)
		if h == "SERVING" {
			serving++
		}
		_, _ = fmt.Fprintf(tw, "router\t%s\t-\t%s\tepoch %d\t%s\n", a.Node, a.Addr, a.MapEpoch, h)
	}
	if err := tw.Flush(); err != nil {
		return false, err
	}
	_, _ = fmt.Fprintf(w, "\nlive workers: %d\n", len(workers))
	if serving < wantRouters {
		healthy = false
		_, _ = fmt.Fprintf(w, "routers serving: %d, want at least %d\n", serving, wantRouters)
	}
	if healthy {
		_, _ = fmt.Fprintln(w, "status: healthy")
	} else {
		_, _ = fmt.Fprintln(w, "status: UNHEALTHY")
	}
	return healthy, nil
}

func currentShardMap(ctx context.Context, m *membership.Etcd, timeout time.Duration) (membership.ShardMap, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	got := make(chan membership.ShardMap, 1)
	err := m.WatchShardMap(ctx, func(s membership.ShardMap) {
		select {
		case got <- s:
		default:
		}
		cancel()
	})
	select {
	case s := <-got:
		return s, nil
	default:
	}
	if err == nil || errors.Is(err, context.DeadlineExceeded) {
		return membership.ShardMap{}, errors.New("no shard map is published")
	}
	return membership.ShardMap{}, err
}

// check returns the gRPC health status of the server at addr, or why it
// could not be had.
func check(ctx context.Context, addr string, timeout time.Duration) string {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return "bad address"
	}
	defer func() { _ = conn.Close() }()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	resp, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		return "unreachable"
	}
	return resp.Status.String()
}

func publish(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("cairnctl shardmap publish", flag.ContinueOnError)
	fs.SetOutput(stderr)
	ef := addEtcdFlags(fs)
	cfgPath := fs.String("config", "", "run configuration whose index section gives shards, replicas and virtual nodes (required)")
	epoch := fs.Uint64("epoch", 1, "epoch of the new map; must exceed the published one")
	addr := fs.String("addr", "replica-{shard}-{replica}:7000", "address of each replica, with {shard} and {replica} substituted")
	addrList := fs.String("addrs", "", "comma-separated replica addresses in shard-then-replica order (overrides -addr)")
	point := fs.Int("point", 0, "for a configuration with a sweep, the point (1-based) whose shard layout to publish")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 || *cfgPath == "" {
		_, _ = fmt.Fprintln(stderr, "cairnctl shardmap publish: -config is required and no arguments are taken")
		return 2
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "%s: invalid configuration: %v\n", *cfgPath, err)
		return 1
	}
	if cfg, err = sweepPoint(cfg, *point); err != nil {
		_, _ = fmt.Fprintf(stderr, "cairnctl: %v\n", err)
		return 2
	}
	var smap membership.ShardMap
	if *addrList != "" {
		smap, err = shardMapAt(cfg, *epoch, strings.Split(*addrList, ","))
	} else {
		smap, err = shardMapFor(cfg, *epoch, *addr)
	}
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cairnctl: %v\n", err)
		return 1
	}
	m, err := ef.connect(stderr)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cairnctl: %v\n", err)
		return 1
	}
	defer func() { _ = m.Close() }()
	if err := m.PublishShardMap(ctx, smap); err != nil {
		// Publishing the map already stored is a no-op, so a deployment can
		// run this on every start.
		var stale *membership.StaleEpochError
		if errors.As(err, &stale) && stale.Stored == *epoch {
			if cur, cerr := currentShardMap(ctx, m, 5*time.Second); cerr == nil && sameShardMap(cur, smap) {
				_, _ = fmt.Fprintf(stdout, "shard map epoch %d is already published\n", *epoch)
				return 0
			}
		}
		_, _ = fmt.Fprintf(stderr, "cairnctl: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "published shard map epoch %d: %d shards x %d replicas, %d virtual nodes per shard\n",
		*epoch, cfg.Index.Shards, cfg.Index.Replicas, cfg.Index.VnodesPerNode)
	return 0
}

func shardMapFor(cfg *config.Config, epoch uint64, addrTemplate string) (membership.ShardMap, error) {
	if !strings.Contains(addrTemplate, "{shard}") || !strings.Contains(addrTemplate, "{replica}") {
		return membership.ShardMap{}, fmt.Errorf("-addr %q must contain {shard} and {replica}", addrTemplate)
	}
	m, err := shardmap.Uniform(epoch, cfg.Index.Shards, cfg.Index.Replicas, cfg.Index.VnodesPerNode, setup.ReplicaNode)
	if err != nil {
		return membership.ShardMap{}, err
	}
	addrs := map[sm.NodeID]string{}
	for s := range cfg.Index.Shards {
		for r := range cfg.Index.Replicas {
			a := strings.NewReplacer("{shard}", strconv.Itoa(s), "{replica}", strconv.Itoa(r)).Replace(addrTemplate)
			addrs[setup.ReplicaNode(s, r)] = a
		}
	}
	return membership.ShardMap{Map: m, Addrs: addrs}, nil
}

func sameShardMap(a, b membership.ShardMap) bool {
	x, err1 := membership.EncodeShardMap(a)
	y, err2 := membership.EncodeShardMap(b)
	return err1 == nil && err2 == nil && string(x) == string(y)
}

// sweepPoint returns point n (1-based) of cfg's sweep. A configuration
// with a sweep has no single shard layout, so n is required for one.
func sweepPoint(cfg *config.Config, n int) (*config.Config, error) {
	points, err := cfg.Expand()
	if err != nil {
		return nil, err
	}
	switch {
	case n == 0 && len(cfg.Sweep) == 0:
		return cfg, nil
	case n == 0:
		return nil, fmt.Errorf("the configuration has a sweep of %d points; choose one with -point", len(points))
	case n < 1 || n > len(points):
		return nil, fmt.Errorf("-point %d, the configuration has %d points", n, len(points))
	}
	return &points[n-1], nil
}

// shardMapAt is shardMapFor with explicit addresses: addrs[s*replicas+r]
// is replica r of shard s. Batch schedulers hand out hosts by name, which
// no template can produce.
func shardMapAt(cfg *config.Config, epoch uint64, addrs []string) (membership.ShardMap, error) {
	want := cfg.Index.Shards * cfg.Index.Replicas
	if len(addrs) != want {
		return membership.ShardMap{}, fmt.Errorf("-addrs has %d addresses, the configuration has %d shards x %d replicas = %d",
			len(addrs), cfg.Index.Shards, cfg.Index.Replicas, want)
	}
	smap, err := shardMapFor(cfg, epoch, "{shard}-{replica}")
	if err != nil {
		return membership.ShardMap{}, err
	}
	for s := range cfg.Index.Shards {
		for r := range cfg.Index.Replicas {
			a := strings.TrimSpace(addrs[s*cfg.Index.Replicas+r])
			if a == "" {
				return membership.ShardMap{}, fmt.Errorf("-addrs: address %d is empty", s*cfg.Index.Replicas+r)
			}
			smap.Addrs[setup.ReplicaNode(s, r)] = a
		}
	}
	return smap, nil
}
