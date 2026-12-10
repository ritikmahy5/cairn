// Package replay sends the requests of a recorded Mooncake trace to real
// inference engines through a Cairn router, at the trace's own pace, and
// records what each engine reports: when the first token arrived and how
// many prompt tokens it found already in its prefix cache.
//
// Prompts are built exactly as the simulator builds them (each hash_id of
// the trace stands for 512 fixed tokens, so two requests share tokens where
// they share ids), with every token ID taken modulo the model's count of
// ordinary tokens so that the engine accepts it. The router and the engine
// see the same token IDs, so the router's block keys match the ones the
// engine's agent derives from its KV events.
package replay

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sim"
)

// Options configure one replay.
type Options struct {
	// Start and Duration select the requests whose trace time lies in
	// [Start, Start+Duration).
	Start, Duration time.Duration
	// TimeScale multiplies trace time; 1 replays at the trace's own pace.
	TimeScale float64
	// Namespace is the one the router and the engines' agents use; its
	// block size must be the engines'.
	Namespace keys.Namespace
	// Vocab is the model's count of ordinary token IDs (the first special
	// token's ID); every token ID is taken modulo it.
	Vocab uint32
	// MaxModelLen bounds prompt plus output tokens, as the engine does;
	// a longer prompt keeps its first tokens.
	MaxModelLen int
	// MaxOutput caps the tokens generated per request (0: the trace's).
	MaxOutput int
	// Model is the name the engines serve.
	Model string
	// Engines maps the router's worker IDs to engine base URLs.
	Engines map[uint32]string
	// RouteTimeout and RequestTimeout bound one route call and one
	// engine request.
	RouteTimeout, RequestTimeout time.Duration
}

func (o Options) validate() error {
	switch {
	case o.Duration <= 0 || o.Start < 0:
		return fmt.Errorf("replay: start %v and duration %v must be >= 0 and > 0", o.Start, o.Duration)
	case o.TimeScale <= 0:
		return fmt.Errorf("replay: time scale %v must be > 0", o.TimeScale)
	case o.Vocab == 0:
		return errors.New("replay: vocab must be > 0")
	case o.MaxModelLen < 2:
		return fmt.Errorf("replay: max model length %d must be at least 2", o.MaxModelLen)
	case o.Model == "":
		return errors.New("replay: model is required")
	case len(o.Engines) == 0:
		return errors.New("replay: no engines")
	case o.Namespace.BlockSize == 0:
		return errors.New("replay: the namespace has no block size")
	}
	return nil
}

// Record is what happened to one request. Times are milliseconds since the
// replay began (due, sent) or durations in milliseconds.
type Record struct {
	Request     uint64  `json:"request"` // line of the trace
	DueMs       float64 `json:"due_ms"`
	SentMs      float64 `json:"sent_ms"`
	TraceTokens int     `json:"trace_tokens"` // prompt length in the trace
	// PromptTokens were sent (fewer than TraceTokens if the prompt was cut
	// to fit the model's length); MaxTokens were asked for.
	PromptTokens  int     `json:"prompt_tokens"`
	MaxTokens     int     `json:"max_tokens"`
	Routed        bool    `json:"routed"` // the router answered; Worker is its choice
	Worker        uint32  `json:"worker"`
	ClaimedBlocks uint32  `json:"claimed_blocks"`
	RouteMs       float64 `json:"route_ms"`
	// TTFTMs runs from when the request was due to its first token, so it
	// includes routing; EngineTTFTMs runs from when the engine was asked.
	TTFTMs       float64 `json:"ttft_ms"`
	EngineTTFTMs float64 `json:"engine_ttft_ms"`
	E2EMs        float64 `json:"e2e_ms"`
	// The engine's own usage report for the request.
	CachedTokens       int    `json:"cached_tokens"`
	EnginePromptTokens int    `json:"engine_prompt_tokens"`
	CompletionTokens   int    `json:"completion_tokens"`
	Error              string `json:"error,omitempty"`
}

// Run replays the trace read from trace, calling out once per request from
// any goroutine (out must be safe for concurrent use). It returns when every
// request has finished, or ctx is cancelled; a failed request is a Record
// with Error set, not an error.
func Run(ctx context.Context, o Options, trace io.Reader, router cairnv1.RouterServiceClient, client *http.Client,
	out func(Record)) error {
	if err := o.validate(); err != nil {
		return err
	}
	scaled := func(d time.Duration) time.Duration { return time.Duration(float64(d) * o.TimeScale) }
	from, to := scaled(o.Start), scaled(o.Start+o.Duration)
	// The reader stops after the first record past to; one exactly at to
	// is still returned, and dropped below.
	reqs := sim.NewMooncake(trace, o.TimeScale, to, int(o.Namespace.BlockSize), o.Namespace.ID())
	begin := time.Now()
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		r, ok := reqs.Next()
		if !ok {
			break
		}
		if time.Duration(r.Arrival) < from || time.Duration(r.Arrival) >= to {
			continue
		}
		due := time.Duration(r.Arrival) - from
		if wait := time.Until(begin.Add(due)); wait > 0 {
			t := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				t.Stop()
				return ctx.Err()
			case <-t.C:
			}
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			out(o.send(ctx, router, client, r, begin, due))
		}()
	}
	if err := reqs.Err(); err != nil {
		return err
	}
	return ctx.Err()
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// send routes one request and sends it to the chosen engine.
func (o Options) send(ctx context.Context, router cairnv1.RouterServiceClient, client *http.Client, r *sim.Request,
	begin time.Time, due time.Duration) Record {
	maxTokens := max(len(r.Output), 1)
	if o.MaxOutput > 0 {
		maxTokens = min(maxTokens, o.MaxOutput)
	}
	maxTokens = min(maxTokens, o.MaxModelLen-1)
	n := min(len(r.Prompt), o.MaxModelLen-maxTokens)
	prompt := make([]uint32, n)
	for i, t := range r.Prompt[:n] {
		prompt[i] = t % o.Vocab
	}
	rec := Record{Request: r.ID, DueMs: ms(due), TraceTokens: len(r.Prompt), PromptTokens: n, MaxTokens: maxTokens}
	sent := time.Now()
	rec.SentMs = ms(sent.Sub(begin))

	rctx, cancel := context.WithTimeout(ctx, o.RouteTimeout)
	resp, err := router.Route(rctx, &cairnv1.RouteRequest{NamespaceId: uint64(o.Namespace.ID()), Tokens: prompt})
	cancel()
	routed := time.Now()
	rec.RouteMs = ms(routed.Sub(sent))
	if err != nil {
		rec.Error = "route: " + err.Error()
		return rec
	}
	rec.Routed, rec.Worker, rec.ClaimedBlocks = true, resp.GetWorkerId(), resp.GetClaimedBlocks()
	url, ok := o.Engines[rec.Worker]
	if !ok {
		rec.Error = fmt.Sprintf("route: the router chose worker %d, which has no engine", rec.Worker)
		return rec
	}

	first, u, err := o.complete(ctx, client, url, prompt, maxTokens)
	done := time.Now()
	if !first.IsZero() {
		rec.TTFTMs = ms(first.Sub(begin.Add(due)))
		rec.EngineTTFTMs = ms(first.Sub(routed))
	}
	rec.E2EMs = ms(done.Sub(begin.Add(due)))
	if err != nil {
		rec.Error = "engine: " + err.Error()
		return rec
	}
	rec.CachedTokens, rec.EnginePromptTokens, rec.CompletionTokens = u.cached, u.prompt, u.completion
	return rec
}

type usage struct{ prompt, completion, cached int }

type chunk struct {
	Choices []json.RawMessage `json:"choices"`
	Usage   *struct {
		PromptTokens        int `json:"prompt_tokens"`
		CompletionTokens    int `json:"completion_tokens"`
		PromptTokensDetails *struct {
			CachedTokens *int `json:"cached_tokens"`
		} `json:"prompt_tokens_details"`
	} `json:"usage"`
}

// complete streams one completion and returns when its first token arrived
// and the engine's usage report, which vLLM sends as the last chunk when
// the request asks for it (stream_options.include_usage); the cached-token
// count is in it only if vLLM runs with --enable-prompt-tokens-details.
func (o Options) complete(ctx context.Context, client *http.Client, url string, prompt []uint32,
	maxTokens int) (time.Time, usage, error) {
	body, err := json.Marshal(map[string]any{
		"model": o.Model, "prompt": prompt, "max_tokens": maxTokens, "ignore_eos": true, "temperature": 0,
		"stream": true, "stream_options": map[string]any{"include_usage": true},
	})
	if err != nil {
		return time.Time{}, usage{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, o.RequestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(url, "/")+"/v1/completions",
		bytes.NewReader(body))
	if err != nil {
		return time.Time{}, usage{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return time.Time{}, usage{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
		return time.Time{}, usage{}, fmt.Errorf("%s: HTTP %d: %s", url, resp.StatusCode, strings.TrimSpace(string(b)))
	}
	var first time.Time
	var u *usage
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64<<10), 16<<20)
	for sc.Scan() {
		line, ok := strings.CutPrefix(sc.Text(), "data: ")
		if !ok {
			continue
		}
		if line == "[DONE]" {
			break
		}
		var c chunk
		if err := json.Unmarshal([]byte(line), &c); err != nil {
			return first, usage{}, fmt.Errorf("%s: undecodable stream chunk %.120q: %w", url, line, err)
		}
		if len(c.Choices) > 0 && first.IsZero() {
			first = time.Now()
		}
		if c.Usage != nil {
			if c.Usage.PromptTokensDetails == nil || c.Usage.PromptTokensDetails.CachedTokens == nil {
				return first, usage{}, fmt.Errorf("%s: the usage report has no prompt_tokens_details.cached_tokens; "+
					"start vLLM with --enable-prompt-tokens-details", url)
			}
			u = &usage{prompt: c.Usage.PromptTokens, completion: c.Usage.CompletionTokens,
				cached: *c.Usage.PromptTokensDetails.CachedTokens}
		}
	}
	if err := sc.Err(); err != nil {
		return first, usage{}, fmt.Errorf("%s: read the stream: %w", url, err)
	}
	if u == nil {
		return first, usage{}, fmt.Errorf("%s: the stream ended without a usage report", url)
	}
	if first.IsZero() {
		return first, *u, fmt.Errorf("%s: the stream carried no token", url)
	}
	return first, *u, nil
}
