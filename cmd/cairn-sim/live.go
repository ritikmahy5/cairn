package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/live"
	"github.com/ritikmahy5/cairn/internal/membership"
	"github.com/ritikmahy5/cairn/internal/results"
	"github.com/ritikmahy5/cairn/internal/setup"
)

type liveOptions struct {
	endpoints, prefix, redis string
	wait, drain, scrapeEvery time.Duration
}

// runLive runs one live point: simulated workers and agents here, against
// the replicas and routers registered in etcd.
func runLive(ctx context.Context, cfg *config.Config, run *results.Run, trace io.Reader, records *results.RecordWriter,
	summarizer *results.Summarizer, lo liveOptions, stderr io.Writer) (string, string, error) {
	m, log, err := connect(cfg, lo, stderr)
	if err != nil {
		return run.Dir(), "", err
	}
	defer func() { _ = m.Close() }()
	store, err := sharedStore(cfg, lo)
	if err != nil {
		return run.Dir(), "", err
	}
	if store != nil {
		defer func() { _ = store.Close() }()
	}
	tag, err := configTag(cfg)
	if err != nil {
		return run.Dir(), "", err
	}
	out, runErr := live.Run(ctx, live.RunConfig{
		Config: cfg, Members: m, Trace: trace, Store: store, Sink: results.Tee{records, summarizer}, Log: log,
		Wait: lo.wait, Drain: lo.drain, ScrapeEvery: lo.scrapeEvery,
		Scrape: scrapeWriter(run), ConfigTag: tag,
	})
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
	scrapes, err := results.ReadScrapes(run.Dir())
	if err != nil {
		return run.Dir(), "", fmt.Errorf("%s: reading the metrics scrapes: %w", run.Dir(), err)
	}
	if err := run.WriteJSON("lookups.json", results.ComputeLookupLoad(scrapes, cfg, out.StartUnixNs)); err != nil {
		return "", "", err
	}
	summary := summarizer.Summary("wall")
	summary.Extra["policy"] = cfg.Router.Policy
	summary.Extra["labels"] = labels(cfg)
	summary.Extra["map_epoch"] = out.MapEpoch
	summary.Extra["start_unix_ns"] = out.StartUnixNs
	summary.Extra["routers"] = out.Routers
	summary.Extra["transport"] = out.Transport
	summary.Extra["dispatch"] = out.Dispatch
	summary.Extra["unfinished"] = out.Unfinished
	summary.Extra["route_errors"] = out.RouteErrors
	summary.Extra["rejected"] = out.Rejected
	if err := run.Finish(time.Now(), summary); err != nil {
		return "", "", err
	}
	passed := true
	for _, inv := range out.Invariants {
		passed = passed && inv.Passed
	}
	line := fmt.Sprintf("policy %s (live), %d requests, reuse ratio %s, invariants passed: %v",
		cfg.Router.Policy, out.Requests, fmtRatio(summary.ReuseRatio), passed)
	if !passed {
		return run.Dir(), line, fmt.Errorf("%s: an invariant failed (see invariants.json)", run.Dir())
	}
	return run.Dir(), line, nil
}

// scrapeWriter stores each component's scrapes as metrics/<node>.<seq>.prom,
// headed by the time of the scrape.
func scrapeWriter(run *results.Run) func(node string, at time.Time, body []byte) error {
	seq := map[string]int{}
	return func(node string, at time.Time, body []byte) error {
		seq[node]++
		name := path.Join("metrics", fmt.Sprintf("%s.%04d.prom", node, seq[node]))
		head := "# scraped_at " + at.UTC().Format(time.RFC3339Nano) + " unix_ns " + strconv.FormatInt(at.UnixNano(), 10) + "\n"
		return run.WriteFile(name, append([]byte(head), body...))
	}
}

// configTag is the tag of cfg's resolved configuration, which the run's
// replicas and routers must announce.
func configTag(cfg *config.Config) (string, error) {
	resolved, err := cfg.Marshal()
	if err != nil {
		return "", err
	}
	return results.ConfigTag(resolved), nil
}

// connect opens the etcd connection a live run uses.
func connect(cfg *config.Config, lo liveOptions, stderr io.Writer) (*membership.Etcd, *slog.Logger, error) {
	log := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	m, err := membership.Connect(strings.Split(lo.endpoints, ","), membership.EtcdConfig{Prefix: lo.prefix,
		WorkerTTL: setup.Ms(cfg.Membership.LeaseTTLMs), CallTimeout: 5 * time.Second}, log)
	return m, log, err
}

// runLoadGen runs one load-generator point against the replicas
// registered in etcd.
func runLoadGen(ctx context.Context, cfg *config.Config, run *results.Run, lo liveOptions, stderr io.Writer) (string, string, error) {
	m, log, err := connect(cfg, lo, stderr)
	if err != nil {
		return run.Dir(), "", err
	}
	defer func() { _ = m.Close() }()
	store, err := sharedStore(cfg, lo)
	if err != nil {
		return run.Dir(), "", err
	}
	if store != nil {
		defer func() { _ = store.Close() }()
	}
	tag, err := configTag(cfg)
	if err != nil {
		return run.Dir(), "", err
	}
	out, err := live.LoadGen(ctx, live.RunConfig{Config: cfg, Members: m, Log: log, Wait: lo.wait, Drain: lo.drain, Store: store,
		ScrapeEvery: lo.scrapeEvery, Scrape: scrapeWriter(run), ConfigTag: tag})
	if err != nil {
		return run.Dir(), "", fmt.Errorf("%s: %w (directory left without summary.json)", run.Dir(), err)
	}
	if err := run.WriteJSON("invariants.json", out.Invariants); err != nil {
		return "", "", err
	}
	ts, err := run.CreateRecords("timeseries.jsonl.gz")
	if err != nil {
		return "", "", err
	}
	for _, b := range out.Series {
		if err := ts.WriteValue(b); err != nil {
			return "", "", err
		}
	}
	if err := ts.Close(); err != nil {
		return "", "", err
	}
	scrapes, err := results.ReadScrapes(run.Dir())
	if err != nil {
		return "", "", err
	}
	summary := results.ComputeLoadSummary(out.Series, scrapes, cfg, out.StartUnixNs, out.OfferEndNs)
	summary.Extra["labels"] = labels(cfg)
	summary.Extra["map_epoch"] = out.MapEpoch
	summary.Extra["transport"] = out.Transport
	// What the generator was asked to offer; offered_per_s below it means
	// the generator, not the index, was the limit.
	summary.Extra["configured_per_s"] = float64(cfg.Fleet.Workers) * cfg.Workload.Mutations.RatePerWorker
	if err := run.Finish(time.Now(), summary); err != nil {
		return "", "", err
	}
	drained := "never drained"
	if summary.DrainedAtNs != nil {
		drained = fmt.Sprintf("drained %.1f s after offering stopped", float64(*summary.DrainedAtNs-summary.OfferEndNs)/1e9)
	}
	rate := func(v *float64) string {
		if v == nil {
			return "unmeasured"
		}
		return fmt.Sprintf("%.0f/s", *v)
	}
	backlog := "unmeasured"
	if summary.BacklogEnd != nil {
		backlog = fmt.Sprint(*summary.BacklogEnd)
	}
	line := fmt.Sprintf("load generator: offered %s, acknowledged %s, replicas applied %s, backlog %s at window end, %s",
		rate(summary.OfferedPerS), rate(summary.AckedPerS), rate(summary.AppliedPerS), backlog, drained)
	for _, inv := range out.Invariants {
		if !inv.Passed {
			return run.Dir(), line, fmt.Errorf("%s: an invariant failed (see invariants.json)", run.Dir())
		}
	}
	return run.Dir(), line, nil
}

// sharedStore opens the shared store for policy shared_store.
func sharedStore(cfg *config.Config, lo liveOptions) (*live.SharedStore, error) {
	if cfg.Router.Policy != "shared_store" {
		return nil, nil
	}
	if lo.redis == "" {
		return nil, fmt.Errorf("router.policy shared_store needs -redis")
	}
	return live.NewSharedStore(lo.redis), nil
}
