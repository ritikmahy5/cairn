package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/replay"
	"github.com/ritikmahy5/cairn/internal/results"
	"github.com/ritikmahy5/cairn/internal/setup"
)

// replayMeta is meta.json: what a replay ran, from which build, on what.
type replayMeta struct {
	Command     []string          `json:"command"`
	GitCommit   string            `json:"git_commit"`
	GitDirty    bool              `json:"git_dirty"`
	GoVersion   string            `json:"go_version"`
	StartedAt   time.Time         `json:"started_at"`
	FinishedAt  time.Time         `json:"finished_at"`
	Interrupted bool              `json:"interrupted"`
	Trace       string            `json:"trace"`
	TraceSHA256 string            `json:"trace_sha256"`
	NamespaceID uint64            `json:"namespace_id"`
	BlockSize   uint32            `json:"block_size"`
	Router      string            `json:"router"`
	Engines     map[uint32]string `json:"engines"`
	Notes       string            `json:"notes"`
}

func replayCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("cairnctl replay", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", "", "run configuration whose namespace the engines' agents use (required)")
	point := fs.Int("point", 0, "for a configuration with a sweep, the point (1-based) whose namespace to use")
	router := fs.String("router", "localhost:7100", "the router's gRPC address")
	tracePath := fs.String("trace", "", "the Mooncake-format trace to replay (required)")
	start := fs.Duration("start", 0, "trace time at which the replayed slice begins")
	duration := fs.Duration("duration", 0, "length of the replayed slice, in trace time (required)")
	scale := fs.Float64("time-scale", 1, "multiplies trace time; 1 replays the trace at its own pace")
	model := fs.String("model", "", "the model name the engines serve (required)")
	vocab := fs.Uint("vocab", 0, "the model's count of ordinary token IDs (the first special token's ID); "+
		"every token ID is taken modulo it (required)")
	maxLen := fs.Int("max-model-len", 0, "the engines' limit on prompt plus output tokens (required)")
	maxOut := fs.Int("max-output", 0, "the most tokens to generate per request (0: the trace's output length)")
	engines := fs.String("engines", "", `the engine serving each worker ID, as "0=http://10.0.0.5:8000,1=http://10.0.0.6:8000" (required)`)
	out := fs.String("out", "", "directory to create for requests.jsonl, summary.json and meta.json (required)")
	routeTimeout := fs.Duration("route-timeout", 10*time.Second, "how long to wait for one routing decision")
	requestTimeout := fs.Duration("request-timeout", 10*time.Minute, "how long to wait for one completion")
	notes := fs.String("notes", "", "free text kept in meta.json, such as the engine version, GPU and routing policy")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 {
		_, _ = fmt.Fprintln(stderr, "cairnctl replay: takes flags only")
		return 2
	}
	var missing []string
	for name, empty := range map[string]bool{"-config": *cfgPath == "", "-trace": *tracePath == "", "-duration": *duration == 0,
		"-model": *model == "", "-vocab": *vocab == 0, "-max-model-len": *maxLen == 0, "-engines": *engines == "", "-out": *out == ""} {
		if empty {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		_, _ = fmt.Fprintf(stderr, "cairnctl replay: %s required\n", strings.Join(missing, ", "))
		return 2
	}
	if *vocab > 1<<32-1 {
		_, _ = fmt.Fprintf(stderr, "cairnctl replay: -vocab %d does not fit a token ID\n", *vocab)
		return 2
	}
	engineURLs, err := parseEngines(*engines)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cairnctl replay: -engines: %v\n", err)
		return 2
	}
	build, err := results.ReadBuild()
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cairnctl replay: %v\n", err)
		return 1
	}
	if build.Dirty {
		_, _ = fmt.Fprintln(stderr, "cairnctl replay: warning: built from a modified tree; this replay must not be cited")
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
	ns := setup.Namespace(cfg)
	sum, err := fileSHA256(*tracePath)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cairnctl replay: %v\n", err)
		return 1
	}
	conn, err := grpc.NewClient(*router, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cairnctl replay: %v\n", err)
		return 1
	}
	defer func() { _ = conn.Close() }()
	o := replay.Options{
		Start: *start, Duration: *duration, TimeScale: *scale, Namespace: ns, Vocab: uint32(*vocab),
		MaxModelLen: *maxLen, MaxOutput: *maxOut, Model: *model, Engines: engineURLs,
		RouteTimeout: *routeTimeout, RequestTimeout: *requestTimeout,
	}
	meta := replayMeta{
		Command: append([]string{"cairnctl", "replay"}, args...), GitCommit: build.Commit, GitDirty: build.Dirty,
		GoVersion: build.GoVersion, Trace: *tracePath, TraceSHA256: sum, NamespaceID: uint64(ns.ID()),
		BlockSize: ns.BlockSize, Router: *router, Engines: engineURLs, Notes: *notes,
	}
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 256}}
	s, err := runReplay(ctx, o, *tracePath, *out, meta, cairnv1.NewRouterServiceClient(conn), client)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cairnctl replay: %v\n", err)
		return 1
	}
	share := "none"
	if s.CachedShare != nil {
		share = strconv.FormatFloat(*s.CachedShare, 'f', 4, 64)
	}
	_, _ = fmt.Fprintf(stdout, "%s: %d requests, %d failed, cached share %s\n", *out, s.Requests, s.Failed, share)
	if s.Failed > 0 {
		return 1
	}
	return 0
}

// runReplay creates dir, replays the trace into dir/requests.jsonl (one
// record per line, in the order requests finish) and writes summary.json
// and meta.json when the replay ends or is interrupted.
func runReplay(ctx context.Context, o replay.Options, tracePath, dir string, meta replayMeta,
	router cairnv1.RouterServiceClient, client *http.Client) (replay.Summary, error) {
	if err := os.Mkdir(dir, 0o755); err != nil {
		return replay.Summary{}, fmt.Errorf("the output directory must not exist yet: %w", err)
	}
	tr, err := os.Open(tracePath)
	if err != nil {
		return replay.Summary{}, err
	}
	defer func() { _ = tr.Close() }()
	f, err := os.Create(filepath.Join(dir, "requests.jsonl"))
	if err != nil {
		return replay.Summary{}, err
	}
	defer func() { _ = f.Close() }()
	enc := json.NewEncoder(f)
	var mu sync.Mutex
	var recs []replay.Record
	var writeErr error
	meta.StartedAt = time.Now().UTC()
	runErr := replay.Run(ctx, o, tr, router, client, func(r replay.Record) {
		mu.Lock()
		defer mu.Unlock()
		recs = append(recs, r)
		if err := enc.Encode(r); err != nil && writeErr == nil {
			writeErr = err
		}
	})
	meta.FinishedAt = time.Now().UTC()
	meta.Interrupted = errors.Is(runErr, context.Canceled) || errors.Is(runErr, context.DeadlineExceeded)
	if runErr != nil && !meta.Interrupted {
		return replay.Summary{}, runErr
	}
	s := replay.Summarize(recs, o.Namespace.BlockSize)
	for name, v := range map[string]any{"summary.json": s, "meta.json": meta} {
		b, err := json.MarshalIndent(v, "", "  ")
		if err != nil {
			return s, err
		}
		if err := os.WriteFile(filepath.Join(dir, name), append(b, '\n'), 0o644); err != nil {
			return s, err
		}
	}
	if writeErr != nil {
		return s, fmt.Errorf("write requests.jsonl: %w", writeErr)
	}
	if meta.Interrupted {
		return s, fmt.Errorf("interrupted after %d requests; what finished is in %s", len(recs), dir)
	}
	return s, f.Close()
}

// parseEngines reads "ID=URL" pairs separated by commas.
func parseEngines(text string) (map[uint32]string, error) {
	out := map[uint32]string{}
	for _, pair := range strings.Split(text, ",") {
		id, u, ok := strings.Cut(strings.TrimSpace(pair), "=")
		if !ok {
			return nil, fmt.Errorf("%q is not ID=URL", pair)
		}
		n, err := strconv.ParseUint(id, 10, 32)
		if err != nil {
			return nil, fmt.Errorf("worker ID %q: %w", id, err)
		}
		if p, err := url.Parse(u); err != nil || (p.Scheme != "http" && p.Scheme != "https") || p.Host == "" {
			return nil, fmt.Errorf("engine URL %q must be http:// or https:// with a host", u)
		}
		if _, dup := out[uint32(n)]; dup {
			return nil, fmt.Errorf("worker %d given twice", n)
		}
		out[uint32(n)] = u
	}
	return out, nil
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", fmt.Errorf("hash %s: %w", path, err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
