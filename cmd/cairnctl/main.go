// Command cairnctl inspects and configures a running Cairn deployment.
//
// Usage:
//
//	cairnctl status [flags]                 report every component's health
//	cairnctl shardmap publish [flags]       publish a shard map for a run configuration
//	cairnctl route [flags]                  ask a router where it would send a prompt
//	cairnctl replay [flags]                 replay a trace through a router to real engines
//
// Exit status: 0 on success (for status: everything healthy), 1 on failure
// or when something is unhealthy, 2 on a usage error.
package main

import (
	"context"
	"encoding/json"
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
	"unicode"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/membership"
	"github.com/ritikmahy5/cairn/internal/setup"
	"github.com/ritikmahy5/cairn/internal/sm"
)

const usage = `usage: cairnctl <command> [flags]

commands:
  status              report the shard map, every replica and router, and live workers
  shardmap publish    publish the shard map a run configuration describes
  route               ask a router where it would send a prompt, given as token IDs
  replay              replay a Mooncake trace through a router to vLLM engines, recording
                      each request's time to first token and the engine's cached tokens
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	switch {
	case len(args) >= 1 && args[0] == "status":
		return status(ctx, args[1:], stdout, stderr)
	case len(args) >= 2 && args[0] == "shardmap" && args[1] == "publish":
		return publish(ctx, args[2:], stdout, stderr)
	case len(args) >= 1 && args[0] == "route":
		return route(ctx, args[1:], stdin, stdout, stderr)
	case len(args) >= 1 && args[0] == "replay":
		return replayCmd(ctx, args[1:], stdout, stderr)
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
			// Full-replica routers hold the index themselves.
			a, ok := announced["replica/"+string(n)]
			if !ok {
				a, ok = announced["router/"+string(n)]
			}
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
	if cfg, err = cfg.Point(*point); err != nil {
		_, _ = fmt.Fprintf(stderr, "cairnctl: %v; choose one with -point\n", err)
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
	_, _ = fmt.Fprintf(stdout, "published shard map epoch %d: %d shards, %d index nodes, %d virtual nodes per shard\n",
		*epoch, len(smap.Map.Shards()), len(smap.Addrs), smap.Map.VNodes())
	return 0
}

func shardMapFor(cfg *config.Config, epoch uint64, addrTemplate string) (membership.ShardMap, error) {
	if cfg.Router.Policy == "full_replica" {
		return membership.ShardMap{}, fmt.Errorf("router.policy full_replica: the index is the routers; give their addresses with -addrs")
	}
	if !strings.Contains(addrTemplate, "{shard}") || !strings.Contains(addrTemplate, "{replica}") {
		return membership.ShardMap{}, fmt.Errorf("-addr %q must contain {shard} and {replica}", addrTemplate)
	}
	m, err := setup.IndexMap(cfg, epoch)
	if err != nil {
		return membership.ShardMap{}, err
	}
	addrs := map[sm.NodeID]string{}
	for s := range cfg.Index.Shards {
		for r := range cfg.Index.ReplicasOf(s) {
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

// shardMapAt is shardMapFor with explicit addresses, one per index node
// in shard-then-replica order (all of shard 0's replicas, then shard 1's,
// and so on; for policy full_replica, the routers in order). Batch
// schedulers hand out hosts by name, which no template can produce.
func shardMapAt(cfg *config.Config, epoch uint64, addrs []string) (membership.ShardMap, error) {
	m, err := setup.IndexMap(cfg, epoch)
	if err != nil {
		return membership.ShardMap{}, err
	}
	var nodes []sm.NodeID
	for _, s := range m.Shards() {
		nodes = append(nodes, s.Replicas...)
	}
	if len(addrs) != len(nodes) {
		return membership.ShardMap{}, fmt.Errorf("-addrs has %d addresses, the configuration has %d index nodes (%d shards)",
			len(addrs), len(nodes), len(m.Shards()))
	}
	smap := membership.ShardMap{Map: m, Addrs: map[sm.NodeID]string{}}
	for i, n := range nodes {
		a := strings.TrimSpace(addrs[i])
		if a == "" {
			return membership.ShardMap{}, fmt.Errorf("-addrs: address %d is empty", i)
		}
		smap.Addrs[n] = a
	}
	return smap, nil
}

// route asks one router where it would send a prompt and prints the
// decision as one JSON object. The prompt is given as token IDs, since the
// router derives block keys from tokens and has no tokenizer; the namespace
// comes from the run configuration, as it does for the agents.
func route(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("cairnctl route", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", "", "run configuration whose namespace the prompt belongs to (required)")
	point := fs.Int("point", 0, "for a configuration with a sweep, the point (1-based) whose namespace to use")
	router := fs.String("router", "localhost:7100", "the router's gRPC address")
	tokens := fs.String("tokens", "", `the prompt's token IDs, comma-separated, or "-" to read them from standard `+
		`input as a JSON array, a JSON object with a "tokens" array, or numbers separated by commas or white space (required)`)
	timeout := fs.Duration("timeout", 10*time.Second, "how long to wait for the decision")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 || *cfgPath == "" || *tokens == "" {
		_, _ = fmt.Fprintln(stderr, "cairnctl route: -config and -tokens are required and no arguments are taken")
		return 2
	}
	text := *tokens
	if text == "-" {
		b, err := io.ReadAll(stdin)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "cairnctl route: read standard input: %v\n", err)
			return 1
		}
		text = string(b)
	}
	toks, err := parseTokens(text)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cairnctl route: %v\n", err)
		return 2
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "%s: invalid configuration: %v\n", *cfgPath, err)
		return 1
	}
	if cfg, err = cfg.Point(*point); err != nil {
		_, _ = fmt.Fprintf(stderr, "cairnctl: %v; choose one with -point\n", err)
		return 2
	}
	conn, err := grpc.NewClient(*router, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cairnctl route: %v\n", err)
		return 1
	}
	defer func() { _ = conn.Close() }()
	out, err := routeOnce(ctx, cairnv1.NewRouterServiceClient(conn), cfg, toks, *timeout)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cairnctl route: %s: %v\n", *router, err)
		return 1
	}
	_, _ = stdout.Write(out)
	return 0
}

// routeDecision is what cairnctl route prints: the router's answer for one
// prompt, with the namespace and block size it was asked under, so that a
// caller can turn claimed blocks into tokens.
type routeDecision struct {
	NamespaceID      uint64  `json:"namespace_id"`
	BlockSize        uint32  `json:"block_size"`
	Tokens           int     `json:"tokens"`
	WorkerID         uint32  `json:"worker_id"`
	ClaimedBlocks    uint32  `json:"claimed_blocks"`
	NewPrefillTokens uint32  `json:"new_prefill_tokens"`
	Outstanding      int64   `json:"outstanding"`
	QueuedTokens     int64   `json:"queued_tokens"`
	Cost             float64 `json:"cost"`
	SegmentsQueried  uint32  `json:"segments_queried"`
	SegmentsFailed   uint32  `json:"segments_failed"`
	HedgedLookups    uint32  `json:"hedged_lookups"`
	LookupNs         int64   `json:"lookup_ns"`
}

func routeOnce(ctx context.Context, cli cairnv1.RouterServiceClient, cfg *config.Config, toks []uint32,
	timeout time.Duration) ([]byte, error) {
	ns := setup.Namespace(cfg)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	resp, err := cli.Route(ctx, &cairnv1.RouteRequest{NamespaceId: uint64(ns.ID()), Tokens: toks})
	if err != nil {
		return nil, err
	}
	b, err := json.Marshal(routeDecision{
		NamespaceID: uint64(ns.ID()), BlockSize: ns.BlockSize, Tokens: len(toks),
		WorkerID: resp.GetWorkerId(), ClaimedBlocks: resp.GetClaimedBlocks(), NewPrefillTokens: resp.GetNewPrefillTokens(),
		Outstanding: resp.GetOutstanding(), QueuedTokens: resp.GetQueuedTokens(), Cost: resp.GetCost(),
		SegmentsQueried: resp.GetSegmentsQueried(), SegmentsFailed: resp.GetSegmentsFailed(),
		HedgedLookups: resp.GetHedgedLookups(), LookupNs: resp.GetLookupNs(),
	})
	if err != nil {
		return nil, fmt.Errorf("encode the decision: %w", err)
	}
	return append(b, '\n'), nil
}

// parseTokens reads token IDs written as a JSON array, as a JSON object
// with a "tokens" array (the shape of vLLM's /tokenize answer), or as
// numbers separated by commas or white space.
func parseTokens(text string) ([]uint32, error) {
	text = strings.TrimSpace(text)
	var toks []uint32
	switch {
	case strings.HasPrefix(text, "["):
		if err := json.Unmarshal([]byte(text), &toks); err != nil {
			return nil, fmt.Errorf("token IDs: %w", err)
		}
	case strings.HasPrefix(text, "{"):
		var obj struct {
			Tokens *[]uint32 `json:"tokens"`
		}
		if err := json.Unmarshal([]byte(text), &obj); err != nil {
			return nil, fmt.Errorf("token IDs: %w", err)
		}
		if obj.Tokens == nil {
			return nil, errors.New(`token IDs: the JSON object has no "tokens" array`)
		}
		toks = *obj.Tokens
	default:
		for _, f := range strings.FieldsFunc(text, func(r rune) bool { return r == ',' || unicode.IsSpace(r) }) {
			v, err := strconv.ParseUint(f, 10, 32)
			if err != nil {
				return nil, fmt.Errorf("token ID %q: %w", f, err)
			}
			toks = append(toks, uint32(v))
		}
	}
	if len(toks) == 0 {
		return nil, errors.New("no token IDs given")
	}
	return toks, nil
}
