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
	// The load generator only: connections per replica, and which part of
	// a run split over several processes this is (parts 0: not split).
	connections int
	part, parts int
	startAt     time.Time
}

// partRecord is part.json, what a part of a split load-generator run
// leaves for cairn-sim merge besides its time series and invariants.
type partRecord struct {
	results.LoadPart
	Workers     [2]int              `json:"workers"` // [first, last+1) in the fleet
	MapEpoch    uint64              `json:"map_epoch"`
	IndexHosts  []string            `json:"index_hosts,omitempty"`
	Transport   live.TransportStats `json:"transport"`
	Connections int                 `json:"connections"`
	FinishedAt  string              `json:"finished_at"`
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
	rc := live.RunConfig{Config: cfg, Members: m, Log: log, Wait: lo.wait, Drain: lo.drain, Store: store,
		ScrapeEvery: lo.scrapeEvery, ConfigTag: tag,
		Connections: lo.connections, Part: lo.part, Parts: lo.parts, StartAt: lo.startAt}
	if lo.part <= 1 {
		// Of a split run, only the first part scrapes the components.
		rc.Scrape = scrapeWriter(run)
	}
	out, err := live.LoadGen(ctx, rc)
	if err != nil {
		return run.Dir(), "", fmt.Errorf("%s: %w (directory left without summary.json)", run.Dir(), err)
	}
	if err := run.WriteJSON("invariants.json", out.Invariants); err != nil {
		return "", "", err
	}
	if err := writeSeries(run, out.Series); err != nil {
		return "", "", err
	}
	if lo.parts > 0 {
		lo2, hi, _ := live.PartRange(cfg.Fleet.Workers, lo.part, lo.parts)
		rec := partRecord{LoadPart: results.LoadPart{Part: lo.part, Parts: lo.parts, StartUnixNs: out.StartUnixNs, OfferEndNs: out.OfferEndNs},
			Workers: [2]int{lo2, hi}, MapEpoch: out.MapEpoch, IndexHosts: out.IndexHosts, Transport: out.Transport, Connections: max(1, lo.connections),
			FinishedAt: time.Now().UTC().Format(time.RFC3339)}
		if err := run.WriteJSON("part.json", rec); err != nil {
			return "", "", err
		}
		var offered uint64
		if len(out.Series) > 0 {
			offered = out.Series[len(out.Series)-1].Offered
		}
		return run.Dir(), fmt.Sprintf("part %d of %d (workers %d to %d): %d load samples, %d mutations offered; merge the parts with cairn-sim merge",
			lo.part, lo.parts, lo2, hi-1, len(out.Series), offered), nil
	}
	scrapes, err := results.ReadScrapes(run.Dir())
	if err != nil {
		return "", "", err
	}
	summary := loadSummary(cfg, out.Series, scrapes, out.StartUnixNs, out.OfferEndNs, out.MapEpoch, out.IndexHosts, out.Transport, max(1, lo.connections))
	if err := run.Finish(time.Now(), summary); err != nil {
		return "", "", err
	}
	return finishLoad(run.Dir(), summary, out.Invariants)
}

func writeSeries(run *results.Run, series []results.LoadBucket) error {
	ts, err := run.CreateRecords("timeseries.jsonl.gz")
	if err != nil {
		return err
	}
	for _, b := range series {
		if err := ts.WriteValue(b); err != nil {
			return err
		}
	}
	return ts.Close()
}

// loadSummary is a load-generator run's summary.
func loadSummary(cfg *config.Config, series []results.LoadBucket, scrapes []results.Scrape, startUnixNs, offerEndNs int64,
	epoch uint64, indexHosts []string, transport live.TransportStats, connections int) results.LoadSummary {
	summary := results.ComputeLoadSummary(series, scrapes, cfg, startUnixNs, offerEndNs)
	summary.Extra["labels"] = labels(cfg)
	summary.Extra["map_epoch"] = epoch
	summary.Extra["transport"] = transport
	summary.Extra["load_connections"] = connections
	if len(indexHosts) > 0 {
		summary.Extra["index_hosts"] = indexHosts
	}
	// What the generator was asked to offer; offered_per_s below it means
	// the generator, not the index, was the limit.
	summary.Extra["configured_per_s"] = float64(cfg.Fleet.Workers) * cfg.Workload.Mutations.RatePerWorker
	return summary
}

// finishLoad returns a finished load-generator run's one-line result, and
// an error if an invariant failed.
func finishLoad(dir string, summary results.LoadSummary, invariants []results.Invariant) (string, string, error) {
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
	for _, inv := range invariants {
		if !inv.Passed {
			return dir, line, fmt.Errorf("%s: an invariant failed (see invariants.json)", dir)
		}
	}
	return dir, line, nil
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
