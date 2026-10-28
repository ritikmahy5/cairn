// Command cairn-agent runs the agent of one vLLM worker.
//
// It subscribes to the worker's KV-cache event stream, turns the events
// into index mutations for the shard map in etcd, sends them to the index
// replicas, renews the worker's lease, and reports the worker's load (read
// from vLLM's /metrics) to the routers. Start vLLM with KV events enabled,
// for example
//
//	vllm serve <model> --kv-events-config '{"enable_kv_cache_events": true,
//	  "publisher": "zmq", "endpoint": "tcp://*:5557", "replay_endpoint": "tcp://*:5558"}'
//
// then
//
//	cairn-agent -config run.yaml -worker 3 -vllm-events tcp://10.0.0.5:5557 \
//	  -vllm-replay tcp://10.0.0.5:5558 -vllm-metrics http://10.0.0.5:8000/metrics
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
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/ritikmahy5/cairn/internal/adapters/vllm"
	"github.com/ritikmahy5/cairn/internal/agent"
	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/live"
	"github.com/ritikmahy5/cairn/internal/membership"
	"github.com/ritikmahy5/cairn/internal/setup"
	"github.com/ritikmahy5/cairn/internal/sm"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stderr))
}

type options struct {
	config, events, replay, metrics, prefix string
	worker                                  uint
	point                                   int
	endpoints                               []string
	mapWait, replayTimeout                  time.Duration
}

func run(ctx context.Context, args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("cairn-agent", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var o options
	fs.StringVar(&o.config, "config", "", "run configuration whose namespace, index, agent and membership settings apply (required)")
	fs.UintVar(&o.worker, "worker", 0, "this worker's id, from 1 (required)")
	fs.IntVar(&o.point, "point", 0, "for a configuration with a sweep, the point (1-based) this agent serves")
	fs.StringVar(&o.events, "vllm-events", "", "the vLLM engine's KV-event PUB endpoint, e.g. tcp://host:5557 (required)")
	fs.StringVar(&o.replay, "vllm-replay", "", "the engine's replay endpoint, e.g. tcp://host:5558 (without one, missed events cannot be recovered)")
	fs.StringVar(&o.metrics, "vllm-metrics", "", "the vLLM server's /metrics URL, for load reports and restart detection")
	endpoints := fs.String("etcd", "localhost:2379", "comma-separated etcd endpoints")
	fs.StringVar(&o.prefix, "prefix", "/cairn", "etcd key prefix")
	fs.DurationVar(&o.mapWait, "map-wait", time.Minute, "how long to wait for the shard map and the routers")
	fs.DurationVar(&o.replayTimeout, "replay-timeout", 5*time.Second, "how long a replay of missed events may take")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if o.config == "" || o.worker == 0 || o.events == "" || fs.NArg() != 0 {
		_, _ = fmt.Fprintln(stderr, "cairn-agent: -config, -worker and -vllm-events are required and no arguments are taken")
		fs.Usage()
		return 2
	}
	o.endpoints = strings.Split(*endpoints, ",")
	log := slog.New(slog.NewTextHandler(stderr, nil)).With("worker", o.worker)
	if err := serve(ctx, log, o); err != nil && ctx.Err() == nil {
		log.Error("cairn-agent failed", "err", err)
		return 1
	}
	log.Info("stopped")
	return 0
}

func serve(ctx context.Context, log *slog.Logger, o options) error {
	cfg, err := config.Load(o.config)
	if err != nil {
		return fmt.Errorf("%s: invalid configuration: %w", o.config, err)
	}
	if cfg, err = cfg.Point(o.point); err != nil {
		return fmt.Errorf("%s: %w; choose one with -point", o.config, err)
	}
	if cfg.Mode != config.ModeLive {
		return fmt.Errorf("%s: mode is %q; a deployed agent needs mode live", o.config, cfg.Mode)
	}
	ns := setup.Namespace(cfg)
	m, err := membership.Connect(o.endpoints, membership.EtcdConfig{Prefix: o.prefix,
		WorkerTTL: setup.Ms(cfg.Membership.LeaseTTLMs), CallTimeout: 5 * time.Second}, log)
	if err != nil {
		return err
	}
	defer func() { _ = m.Close() }()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	smap, following, err := live.FollowShardMap(ctx, m, o.mapWait, func(s membership.ShardMap) {
		log.Warn("a newer shard map was published; this agent keeps the epoch it started with", "new_epoch", s.Map.Epoch())
	})
	if err != nil {
		return err
	}
	if err := live.MatchesConfig(smap, cfg); err != nil {
		return err
	}
	routers, routerAddrs, err := live.FindRouters(ctx, m, smap.Map.Epoch(), cfg.Router.Replicas, o.mapWait)
	if err != nil {
		return err
	}
	pool := live.NewPool(grpc.WithTransportCredentials(insecure.NewCredentials()))
	defer pool.Close()

	// Every start is a new incarnation of the worker: whatever an earlier
	// agent reported for it is dead to the index once this one announces.
	worker := sm.WorkerID(o.worker)
	incarnation := uint32(time.Now().Unix())
	a := agent.New(setup.Agent(cfg, worker, incarnation, smap.Map, routers, "registry"))
	host := live.NewAgentHost(a, live.NewClock(), live.IndexClientsAt(pool, smap.Addrs), live.RouterClientsAt(pool, routerAddrs),
		m, "registry", log)
	go host.Run(ctx)
	log.Info("agent started", "incarnation", incarnation, "map_epoch", smap.Map.Epoch(), "routers", len(routers),
		"namespace", ns.ID(), "block_size", ns.BlockSize)

	// The translator is fed from the subscription and, when the metrics show
	// the engine restarted, a cleared cache; one lock keeps them in order.
	var mu sync.Mutex
	tr := vllm.NewTranslator(ns.BlockSize)
	unknown := map[string]bool{}
	feed := func(d vllm.Delivery) error {
		mu.Lock()
		defer mu.Unlock()
		evs, unk, err := tr.Feed(d)
		if err != nil {
			log.Warn("dropping an undecodable vLLM batch; the agent starts a new incarnation", "err", err)
		}
		for _, u := range unk {
			if !unknown[u] {
				unknown[u] = true
				log.Warn("vLLM sends something this agent does not know; it is ignored", "what", u)
			}
		}
		for _, ev := range evs {
			if err := host.OnEngineEvent(ctx, ev); err != nil {
				return err
			}
		}
		return nil
	}
	if o.metrics == "" {
		log.Warn("no -vllm-metrics: no load reports to the routers, and an engine restart that its event stream does not show goes unnoticed")
	} else {
		go reportLoad(ctx, log, o.metrics, setup.Ms(float64(cfg.Router.LoadSampleMs)), host, func() error {
			// A restarted engine's cache is empty whether or not it has
			// published anything yet.
			mu.Lock()
			defer mu.Unlock()
			for _, ev := range tr.Translate(&vllm.Batch{Events: []vllm.Event{{Type: vllm.AllBlocksCleared}}}) {
				if err := host.OnEngineEvent(ctx, ev); err != nil {
					return err
				}
			}
			return nil
		})
	}
	go func() {
		t := time.NewTicker(30 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				mu.Lock()
				st := tr.Stats()
				mu.Unlock()
				log.Info("agent", "translated", st, "dropped", host.Dropped.Load(), "stream_errors", host.StreamErrors.Load())
			}
		}
	}()
	errs := make(chan error, 2)
	go func() {
		errs <- vllm.Subscribe(ctx, vllm.SubscriberConfig{Endpoint: o.events, ReplayEndpoint: o.replay, ReplayTimeout: o.replayTimeout}, log, feed)
	}()
	go func() {
		if err := <-following; err != nil {
			errs <- fmt.Errorf("following the shard map: %w", err)
		}
	}()
	return <-errs
}

// reportLoad scrapes vLLM's metrics every interval, sends the load to the
// routers, and calls restarted when the engine has restarted.
func reportLoad(ctx context.Context, log *slog.Logger, url string, interval time.Duration, host *live.AgentHost, restarted func() error) {
	client := &http.Client{Timeout: interval}
	var detector vllm.RestartDetector
	t := time.NewTicker(interval)
	defer t.Stop()
	failing := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		m, err := scrape(ctx, client, url)
		if err != nil {
			if !failing {
				log.Warn("cannot read vLLM metrics; no load reports until it works", "url", url, "err", err)
			}
			failing = true
			continue
		}
		failing = false
		if detector.Observe(m) {
			log.Warn("vLLM restarted (its prompt-token counter went down); the agent starts a new incarnation")
			if err := restarted(); err != nil {
				log.Error("could not tell the agent the engine restarted; stopping load reports", "err", err)
				return
			}
		}
		_ = host.ReportLoad(ctx, agent.Load{Running: m.Running, Queued: m.Waiting})
	}
}

func scrape(ctx context.Context, client *http.Client, url string) (vllm.EngineMetrics, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return vllm.EngineMetrics{}, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return vllm.EngineMetrics{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return vllm.EngineMetrics{}, fmt.Errorf("vllm: metrics: %s", resp.Status)
	}
	return vllm.ParseMetrics(resp.Body)
}
