package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/des"
	"github.com/ritikmahy5/cairn/internal/obs"
	"github.com/ritikmahy5/cairn/internal/results"
	"github.com/ritikmahy5/cairn/internal/setup"
)

// runCmd runs every point of a configuration's sweep and writes one run
// directory per point.
func runCmd(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(stderr)
	root := fs.String("results", "results", "directory that holds results/<experiment>/<run-id>/")
	notes := fs.String("notes", "", "free-text note stored in each manifest")
	only := fs.Int("point", 0, "run only this point of the sweep (1-based; 0 runs every point)")
	var lo liveOptions
	fs.StringVar(&lo.endpoints, "etcd", "localhost:2379", "live mode: comma-separated etcd endpoints")
	fs.StringVar(&lo.prefix, "prefix", "/cairn", "live mode: etcd key prefix")
	fs.DurationVar(&lo.wait, "wait", time.Minute, "live mode: how long to wait for the shard map and routers")
	fs.DurationVar(&lo.drain, "drain", time.Minute, "live mode: how long to wait for requests in flight after the last one is issued")
	fs.DurationVar(&lo.scrapeEvery, "scrape-every", 5*time.Second, "live mode: interval between metrics scrapes")
	fs.StringVar(&lo.redis, "redis", "", "live mode, router.policy shared_store: the Redis holding the shared store")
	fs.IntVar(&lo.connections, "connections", 1, "load generator: how many connections to each replica its agents share (in a deployment each agent has its own)")
	part := fs.String("part", "", "load generator: run part i of n of the fleet (\"i/n\") from -start-at, as one of n processes; cairn-sim merge joins the parts")
	startAt := fs.Int64("start-at", 0, "load generator, with -part: the Unix time (seconds) at which every part starts")
	pprofAddr := fs.String("pprof", "", "serve Go profiles (/debug/pprof/) on this address while running, for diagnosing (empty: off)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if lo.wait <= 0 || lo.drain <= 0 || lo.scrapeEvery <= 0 || lo.connections < 1 {
		_, _ = fmt.Fprintln(stderr, "run: -wait, -drain, -scrape-every and -connections must be positive")
		return 2
	}
	if *part != "" {
		var extra string
		if n, _ := fmt.Sscanf(*part+" end", "%d/%d %s", &lo.part, &lo.parts, &extra); n != 3 || extra != "end" || lo.parts < 1 || lo.part < 1 || lo.part > lo.parts {
			_, _ = fmt.Fprintf(stderr, "run: -part %q is not i/n with 1 <= i <= n\n", *part)
			return 2
		}
		if *startAt <= 0 {
			_, _ = fmt.Fprintln(stderr, "run: -part needs -start-at, the instant every part starts")
			return 2
		}
		lo.startAt = time.Unix(*startAt, 0)
	} else if *startAt != 0 {
		_, _ = fmt.Fprintln(stderr, "run: -start-at only applies with -part")
		return 2
	}
	if fs.NArg() != 1 {
		_, _ = fmt.Fprintln(stderr, "usage: cairn-sim run [-results dir] [-notes text] [live flags] <config.yaml>")
		return 2
	}
	path := fs.Arg(0)
	cfg, err := config.Load(path)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "%s: invalid configuration\n", path)
		for _, e := range split(err) {
			_, _ = fmt.Fprintf(stderr, "  %v\n", e)
		}
		return 1
	}
	points, err := cfg.Expand()
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "run: %v\n", err)
		return 1
	}
	if *only < 0 || *only > len(points) {
		_, _ = fmt.Fprintf(stderr, "run: -point %d, the configuration has %d points\n", *only, len(points))
		return 2
	}
	if lo.parts > 0 && *only == 0 && len(points) > 1 {
		_, _ = fmt.Fprintln(stderr, "run: -part runs one point; choose it with -point")
		return 2
	}
	build, err := results.ReadBuild()
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "run: %v\n", err)
		return 1
	}
	if build.Dirty {
		_, _ = fmt.Fprintln(stderr, "run: warning: built from a modified tree; these runs must not be cited")
	}
	// One interrupt stops the whole sweep, not just the point running.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := obs.StartProfiles(ctx, *pprofAddr, slog.New(slog.NewTextHandler(stderr, nil))); err != nil {
		_, _ = fmt.Fprintf(stderr, "run: %v\n", err)
		return 1
	}
	failed := 0
	for i := range points {
		if *only != 0 && i+1 != *only {
			continue
		}
		if ctx.Err() != nil {
			_, _ = fmt.Fprintln(stderr, "run: interrupted; remaining points not run")
			failed++
			break
		}
		suffix := ""
		if len(points) > 1 {
			suffix = fmt.Sprintf("-%d", i+1)
		}
		dir, line, err := runPoint(ctx, &points[i], suffix, *root, *notes, build, lo, stderr)
		if err != nil {
			failed++
			_, _ = fmt.Fprintf(stderr, "run %d/%d: %v\n", i+1, len(points), err)
			continue
		}
		_, _ = fmt.Fprintf(stdout, "%s  %s\n", dir, line)
	}
	if failed > 0 {
		_, _ = fmt.Fprintf(stderr, "run: %d runs failed\n", failed)
		return 1
	}
	return 0
}

// runPoint executes one configuration and returns its run directory and a
// one-line result.
func runPoint(ctx context.Context, cfg *config.Config, suffix, root, notes string, build results.Build, lo liveOptions, stderr io.Writer) (string, string, error) {
	started := time.Now()
	workload := results.WorkloadInfo{Kind: cfg.Workload.Kind, Path: cfg.Workload.Path}
	var trace io.Reader
	if cfg.Workload.Kind == "mooncake" {
		sum, err := results.FileSHA256(cfg.Workload.Path)
		if err != nil {
			return "", "", err
		}
		f, err := os.Open(cfg.Workload.Path)
		if err != nil {
			return "", "", err
		}
		defer func() { _ = f.Close() }()
		workload.SHA256, trace = sum, f
	}
	resolved, err := cfg.Marshal()
	if err != nil {
		return "", "", err
	}
	id := results.RunID(started, build.Commit, cfg.Seed) + suffix + "-" + results.ConfigTag(resolved)
	if lo.parts > 0 {
		if cfg.Workload.Kind != "mutations" {
			return "", "", fmt.Errorf("-part splits only a load-generator run (workload.kind mutations), not %q", cfg.Workload.Kind)
		}
		id += partSuffix(lo.part, lo.parts)
	}
	run, err := results.Create(root, results.Manifest{
		RunID:      id,
		Experiment: cfg.Experiment, Mode: string(cfg.Mode),
		Seed: cfg.Seed, GitCommit: build.Commit, GitDirty: build.Dirty, GoVersion: build.GoVersion,
		Host: results.LocalHost(), StartedAt: started.UTC().Format(time.RFC3339), Workload: workload,
		CostModelProvenance: cfg.Fleet.CostModel.Provenance, Notes: notes,
	})
	if err != nil {
		return "", "", err
	}
	if err := run.WriteFile("config.resolved.yaml", resolved); err != nil {
		return "", "", err
	}
	if cfg.Workload.Kind == "mutations" {
		return runLoadGen(ctx, cfg, run, lo, stderr)
	}
	records, err := run.CreateRecords("requests.jsonl.gz")
	if err != nil {
		return "", "", err
	}
	summarizer := results.NewSummarizer(int(cfg.Namespace.BlockSize), cfg.Warmup(), cfg.Duration())
	if cfg.Mode == config.ModeLive {
		return runLive(ctx, cfg, run, trace, records, summarizer, lo, stderr)
	}
	out, runErr := des.Run(cfg, trace, results.Tee{records, summarizer})
	if err := records.Close(); err != nil && runErr == nil {
		runErr = err
	}
	if runErr != nil {
		return run.Dir(), "", fmt.Errorf("%s: %w (directory left without summary.json)", run.Dir(), runErr)
	}
	if err := run.WriteJSON("invariants.json", out.Invariants); err != nil {
		return "", "", err
	}
	ts, err := run.CreateRecords("timeseries.jsonl.gz")
	if err != nil {
		return "", "", err
	}
	for _, b := range summarizer.TimeSeries() {
		if err := ts.WriteValue(b); err != nil {
			return "", "", err
		}
	}
	if err := ts.Close(); err != nil {
		return "", "", err
	}
	summary := summarizer.Summary("virtual")
	summary.Extra["policy"] = cfg.Router.Policy
	summary.Extra["labels"] = labels(cfg)
	if len(out.Shards) > 0 {
		summary.Extra["shards"] = out.Shards
		summary.Extra["imbalance"] = des.Imbalance(out.Shards)
	}
	summary.Extra["retries"] = out.Retries
	summary.Extra["hedges"] = out.Hedges
	summary.Extra["lookups_sent"], summary.Extra["segments_sent"] = out.LookupsSent, out.SegmentsSent
	if cfg.Router.Lookup.CacheTTLMs > 0 {
		summary.Extra["cache_hits"], summary.Extra["cache_misses"] = out.CacheHits, out.CacheMisses
	}
	// What the protocol had to do: replays, overflows, digests, snapshots,
	// new incarnations, and what the injected faults did.
	summary.Extra["agent_stats"] = out.AgentStats
	summary.Extra["replica_stats"] = out.ReplicaStats
	summary.Extra["faults"] = out.Faults
	summary.Extra["map_switches"] = out.MapSwitches
	summary.Extra["frozen_decisions"] = out.FrozenDecisions
	summary.Extra["event_log_sha256"] = out.EventLogSHA256
	summary.Extra["events"] = out.Events
	summary.Extra["network"] = out.Network
	if out.Mooncake != nil {
		summary.Extra["mooncake"] = out.Mooncake
	}
	if err := run.Finish(time.Now(), summary); err != nil {
		return "", "", err
	}
	passed := true
	for _, inv := range out.Invariants {
		passed = passed && inv.Passed
	}
	line := fmt.Sprintf("policy %s, %d requests, reuse ratio %s, invariants passed: %v",
		cfg.Router.Policy, out.Requests, fmtRatio(summary.ReuseRatio), passed)
	if !passed {
		return run.Dir(), line, fmt.Errorf("%s: an invariant failed (see invariants.json)", run.Dir())
	}
	return run.Dir(), line, nil
}

func fmtRatio(f *float64) string {
	if f == nil {
		return "n/a"
	}
	return fmt.Sprintf("%.4f", *f)
}

// labels are the settings that analysis groups and plots runs by.
func labels(cfg *config.Config) map[string]any {
	faults := make([]map[string]any, 0, len(cfg.Faults))
	for _, f := range cfg.Faults {
		faults = append(faults, map[string]any{"kind": f.Kind, "at_s": f.AtS, "until_s": f.UntilS,
			"probability": f.Probability, "delay_ms": f.DelayMs, "from": f.From, "to": f.To, "node": f.Node,
			"count": f.Count, "workers": len(f.Workers), "shards": f.Shards})
	}
	l := map[string]any{
		"segment_len": cfg.Index.SegmentLen, "shards": cfg.Index.Shards, "replicas": cfg.Index.Replicas,
		"workers": cfg.Fleet.Workers, "parallelism": cfg.Router.Lookup.Parallelism,
		"system_prompt_zipf": cfg.Workload.Synthetic.SystemPrompts.ZipfS, "workload": cfg.Workload.Kind,
		"anti_entropy_interval_s": cfg.Index.AntiEntropyIntervalS, "faults": faults,
	}
	if cfg.Workload.Kind == "conversations" {
		cv := cfg.Workload.Conversations
		l["system_prompt_zipf"] = cv.SystemPrompts.ZipfS
		l["conversations_per_s"], l["mean_turns"] = cv.RatePerS, cv.MeanTurns
	}
	if len(cfg.Index.HotShards) > 0 {
		l["hot_shards"], l["hot_replicas"] = cfg.Index.HotShards, cfg.Index.HotReplicas
	}
	// Where the index lives: which policy, and how many nodes hold it (the
	// routers themselves for policy full_replica).
	l["policy"] = cfg.Router.Policy
	if cfg.Router.Policy == "full_replica" {
		l["full_replica_threads"] = max(1, cfg.Router.FullReplicaThreads)
	}
	if m, err := setup.IndexMap(cfg, 1); err == nil {
		n := 0
		for _, s := range m.Shards() {
			n += len(s.Replicas)
		}
		l["index_nodes"], l["index_shards"] = n, len(m.Shards())
	}
	return l
}

// pointsCmd lists a configuration's sweep points with the deployment each
// needs, one per line: point, shards, replicas per shard, routers, routing
// policy, workload kind. Replicas per shard is one number when every shard
// has the same, otherwise a comma-separated count for each shard in order.
// A script that brings up a cluster per point reads it.
func pointsCmd(args []string, stdout, stderr io.Writer) int {
	if len(args) != 1 {
		_, _ = fmt.Fprintln(stderr, "usage: cairn-sim points <config.yaml>")
		return 2
	}
	cfg, err := config.Load(args[0])
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "%s: invalid configuration: %v\n", args[0], err)
		return 1
	}
	points, err := cfg.Expand()
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "points: %v\n", err)
		return 1
	}
	for i, p := range points {
		replicas := strconv.Itoa(p.Index.Replicas)
		if len(p.Index.HotShards) > 0 {
			var counts []string
			for _, n := range setup.ReplicaCounts(&p, p.Index.Shards) {
				counts = append(counts, strconv.Itoa(n))
			}
			replicas = strings.Join(counts, ",")
		}
		_, _ = fmt.Fprintf(stdout, "%d\t%d\t%s\t%d\t%s\t%s\n", i+1, p.Index.Shards, replicas, p.Router.Replicas, p.Router.Policy, p.Workload.Kind)
	}
	return 0
}
