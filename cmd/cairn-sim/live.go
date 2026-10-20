package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/live"
	"github.com/ritikmahy5/cairn/internal/membership"
	"github.com/ritikmahy5/cairn/internal/results"
	"github.com/ritikmahy5/cairn/internal/setup"
)

type liveOptions struct {
	endpoints, prefix        string
	wait, drain, scrapeEvery time.Duration
}

// runLive runs one live point: simulated workers and agents here, against
// the replicas and routers registered in etcd.
func runLive(cfg *config.Config, run *results.Run, trace io.Reader, records *results.RecordWriter,
	summarizer *results.Summarizer, lo liveOptions, stderr io.Writer) (string, string, error) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	m, err := membership.Connect(strings.Split(lo.endpoints, ","), membership.EtcdConfig{Prefix: lo.prefix,
		WorkerTTL: setup.Ms(cfg.Membership.LeaseTTLMs), CallTimeout: 5 * time.Second}, log)
	if err != nil {
		return run.Dir(), "", err
	}
	defer func() { _ = m.Close() }()

	seq := map[string]int{}
	out, runErr := live.Run(ctx, live.RunConfig{
		Config: cfg, Members: m, Trace: trace, Sink: results.Tee{records, summarizer}, Log: log,
		Wait: lo.wait, Drain: lo.drain, ScrapeEvery: lo.scrapeEvery,
		Scrape: func(node string, at time.Time, body []byte) error {
			seq[node]++
			name := path.Join("metrics", fmt.Sprintf("%s.%04d.prom", node, seq[node]))
			head := "# scraped_at " + at.UTC().Format(time.RFC3339Nano) + " unix_ns " + strconv.FormatInt(at.UnixNano(), 10) + "\n"
			return run.WriteFile(name, append([]byte(head), body...))
		},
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
	summary := summarizer.Summary("wall")
	summary.Extra["policy"] = cfg.Router.Policy
	summary.Extra["labels"] = labels(cfg)
	summary.Extra["map_epoch"] = out.MapEpoch
	summary.Extra["routers"] = out.Routers
	summary.Extra["transport"] = out.Transport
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
