package replay

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/keys"
)

// fakeRouter answers Route with a worker chosen by pick and records what it
// was asked. Its other methods are never called here.
type fakeRouter struct {
	cairnv1.RouterServiceClient
	mu   sync.Mutex
	pick func(tokens []uint32) uint32
	seen [][]uint32
	nsID []uint64
}

func (f *fakeRouter) Route(_ context.Context, in *cairnv1.RouteRequest, _ ...grpc.CallOption) (*cairnv1.RouteResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seen = append(f.seen, slices.Clone(in.GetTokens()))
	f.nsID = append(f.nsID, in.GetNamespaceId())
	return &cairnv1.RouteResponse{WorkerId: f.pick(in.GetTokens()), ClaimedBlocks: 3}, nil
}

type completion struct {
	Model         string   `json:"model"`
	Prompt        []uint32 `json:"prompt"`
	MaxTokens     int      `json:"max_tokens"`
	IgnoreEOS     bool     `json:"ignore_eos"`
	Stream        bool     `json:"stream"`
	StreamOptions struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
}

// fakeEngine streams completions the way vLLM's OpenAI server does: one
// chunk per token, then a usage chunk with no choices, then [DONE]. cached
// says how many prompt tokens it reports as found in its cache; with
// noDetails the usage chunk lacks prompt_tokens_details.
type fakeEngine struct {
	mu        sync.Mutex
	got       []completion
	cached    int
	noDetails bool
}

func (e *fakeEngine) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/v1/completions" || r.Method != http.MethodPost {
		http.NotFound(w, r)
		return
	}
	var c completion
	if err := json.NewDecoder(r.Body).Decode(&c); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	e.mu.Lock()
	e.got = append(e.got, c)
	e.mu.Unlock()
	w.Header().Set("Content-Type", "text/event-stream")
	for i := 0; i < c.MaxTokens; i++ {
		_, _ = fmt.Fprintf(w, "data: {\"choices\":[{\"index\":0,\"text\":\"t%d\"}],\"usage\":null}\n\n", i)
	}
	details := fmt.Sprintf(`,"prompt_tokens_details":{"cached_tokens":%d}`, e.cached)
	if e.noDetails {
		details = ""
	}
	_, _ = fmt.Fprintf(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":%d,\"completion_tokens\":%d,\"total_tokens\":%d%s}}\n\n",
		len(c.Prompt), c.MaxTokens, len(c.Prompt)+c.MaxTokens, details)
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
}

// trace writes a Mooncake trace: one record per line, each with its
// timestamp in ms, its input and output lengths and its 512-token block ids.
func trace(recs ...string) *strings.Reader { return strings.NewReader(strings.Join(recs, "\n") + "\n") }

func options(engines map[uint32]string) Options {
	return Options{
		Duration: time.Second, TimeScale: 1,
		Namespace: keys.Namespace{ModelID: "Qwen/Qwen3-0.6B", ModelRevision: "main", KVLayout: "bf16", BlockSize: 16},
		Vocab:     151643, MaxModelLen: 40960, Model: "Qwen/Qwen3-0.6B", Engines: engines,
		RouteTimeout: time.Second, RequestTimeout: 5 * time.Second,
	}
}

func collect(t *testing.T, o Options, tr *strings.Reader, router cairnv1.RouterServiceClient) []Record {
	t.Helper()
	var mu sync.Mutex
	var recs []Record
	err := Run(context.Background(), o, tr, router, http.DefaultClient, func(r Record) {
		mu.Lock()
		defer mu.Unlock()
		recs = append(recs, r)
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	slices.SortFunc(recs, func(a, b Record) int { return int(a.Request) - int(b.Request) })
	return recs
}

func TestRunSendsEachRequestToTheRoutedEngineAndRecordsItsUsage(t *testing.T) {
	e0, e1 := &fakeEngine{cached: 512}, &fakeEngine{cached: 0}
	s0, s1 := httptest.NewServer(e0), httptest.NewServer(e1)
	defer s0.Close()
	defer s1.Close()
	// Requests sharing their first block go to worker 0, the rest to 1.
	router := &fakeRouter{}
	var first []uint32
	router.pick = func(tokens []uint32) uint32 {
		if first == nil {
			first = slices.Clone(tokens[:512])
		}
		if slices.Equal(tokens[:512], first) {
			return 0
		}
		return 1
	}
	o := options(map[uint32]string{0: s0.URL, 1: s1.URL + "/"})
	recs := collect(t, o, trace(
		`{"timestamp": 0, "input_length": 600, "output_length": 4, "hash_ids": [1, 2]}`,
		`{"timestamp": 20, "input_length": 1100, "output_length": 2, "hash_ids": [1, 2, 3]}`,
		`{"timestamp": 40, "input_length": 512, "output_length": 0, "hash_ids": [7]}`,
	), router)

	if len(recs) != 3 {
		t.Fatalf("got %d records, want 3", len(recs))
	}
	want := []struct {
		worker              uint32
		prompt, max, cached int
	}{{0, 600, 4, 512}, {0, 1100, 2, 512}, {1, 512, 1, 0}}
	for i, r := range recs {
		w := want[i]
		if r.Error != "" {
			t.Fatalf("request %d: %s", r.Request, r.Error)
		}
		if r.Request != uint64(i+1) || r.Worker != w.worker || r.PromptTokens != w.prompt || r.TraceTokens != w.prompt ||
			r.MaxTokens != w.max || r.CachedTokens != w.cached || r.EnginePromptTokens != w.prompt ||
			r.CompletionTokens != w.max || r.ClaimedBlocks != 3 {
			t.Errorf("record %d = %+v, want worker %d, prompt %d, max %d, cached %d", i, r, w.worker, w.prompt, w.max, w.cached)
		}
		if r.TTFTMs <= 0 || r.EngineTTFTMs <= 0 || r.E2EMs < r.TTFTMs || r.TTFTMs < r.EngineTTFTMs {
			t.Errorf("record %d times: ttft %v, engine ttft %v, e2e %v", i, r.TTFTMs, r.EngineTTFTMs, r.E2EMs)
		}
	}
	if recs[1].DueMs != 20 || recs[2].DueMs != 40 || recs[2].SentMs < 40 {
		t.Errorf("due %v, %v, sent %v: want requests sent at their trace time", recs[1].DueMs, recs[2].DueMs, recs[2].SentMs)
	}
	// The router and the engine saw the same tokens, every one an ordinary
	// token of the model, and requests sharing block ids share tokens.
	if len(e0.got) != 2 || len(e1.got) != 1 {
		t.Fatalf("engine 0 got %d requests, engine 1 %d; want 2 and 1", len(e0.got), len(e1.got))
	}
	for _, c := range append(slices.Clone(e0.got), e1.got...) {
		if c.Model != o.Model || !c.IgnoreEOS || !c.Stream || !c.StreamOptions.IncludeUsage {
			t.Errorf("completion request %+v lacks the model, ignore_eos or a streamed usage report", c)
		}
		for _, tok := range c.Prompt {
			if tok >= o.Vocab {
				t.Fatalf("token %d is not below the vocabulary size %d", tok, o.Vocab)
			}
		}
	}
	if !slices.Equal(e0.got[0].Prompt[:512], e0.got[1].Prompt[:512]) || slices.Equal(e0.got[0].Prompt[:512], e1.got[0].Prompt) {
		t.Error("shared block ids must give equal tokens, different ones different tokens")
	}
	for i, toks := range router.seen {
		if router.nsID[i] != uint64(o.Namespace.ID()) {
			t.Errorf("route %d asked for namespace %d, want %d", i, router.nsID[i], o.Namespace.ID())
		}
		if !slices.ContainsFunc(append(slices.Clone(e0.got), e1.got...), func(c completion) bool { return slices.Equal(c.Prompt, toks) }) {
			t.Errorf("route %d's tokens were not sent to any engine", i)
		}
	}
}

func TestRunReplaysOnlyTheSelectedSliceRelativeToItsStart(t *testing.T) {
	e := &fakeEngine{}
	s := httptest.NewServer(e)
	defer s.Close()
	o := options(map[uint32]string{0: s.URL})
	o.Start, o.Duration, o.TimeScale = 100*time.Millisecond, 200*time.Millisecond, 0.5
	// The slice [100 ms, 300 ms) of trace time holds the records at 100
	// and 200 ms; the one at 300 ms lies on its end, outside. Scaled by
	// 0.5 they are due 0 and 50 ms after the replay begins.
	recs := collect(t, o, trace(
		`{"timestamp": 100, "input_length": 16, "output_length": 1, "hash_ids": [1]}`,
		`{"timestamp": 200, "input_length": 16, "output_length": 1, "hash_ids": [2]}`,
		`{"timestamp": 300, "input_length": 16, "output_length": 1, "hash_ids": [3]}`,
		`{"timestamp": 500, "input_length": 16, "output_length": 1, "hash_ids": [4]}`,
	), &fakeRouter{pick: func([]uint32) uint32 { return 0 }})
	if len(recs) != 2 || recs[0].Request != 1 || recs[1].Request != 2 || recs[0].DueMs != 0 || recs[1].DueMs != 50 {
		t.Fatalf("records %+v, want trace lines 1 and 2 due at 0 and 50 ms", recs)
	}
}

func TestRunCutsPromptsToTheModelLengthAndCapsOutput(t *testing.T) {
	e := &fakeEngine{}
	s := httptest.NewServer(e)
	defer s.Close()
	o := options(map[uint32]string{0: s.URL})
	o.MaxModelLen, o.MaxOutput = 1000, 8
	recs := collect(t, o, trace(`{"timestamp": 0, "input_length": 1100, "output_length": 50, "hash_ids": [1, 2, 3]}`),
		&fakeRouter{pick: func([]uint32) uint32 { return 0 }})
	r := recs[0]
	if r.Error != "" || r.TraceTokens != 1100 || r.MaxTokens != 8 || r.PromptTokens != 992 || len(e.got[0].Prompt) != 992 {
		t.Fatalf("record %+v: want the prompt cut to 1000 - 8 = 992 tokens and 8 output tokens", r)
	}
}

func TestRunFailsLoudlyWithoutTheEnginesCachedTokenCount(t *testing.T) {
	s := httptest.NewServer(&fakeEngine{noDetails: true})
	defer s.Close()
	recs := collect(t, options(map[uint32]string{0: s.URL}),
		trace(`{"timestamp": 0, "input_length": 16, "output_length": 1, "hash_ids": [1]}`),
		&fakeRouter{pick: func([]uint32) uint32 { return 0 }})
	if !strings.Contains(recs[0].Error, "--enable-prompt-tokens-details") {
		t.Fatalf("error %q should name the vLLM flag that adds cached_tokens", recs[0].Error)
	}
}

func TestRunRecordsAWorkerWithoutAnEngineAsAnError(t *testing.T) {
	s := httptest.NewServer(&fakeEngine{})
	defer s.Close()
	recs := collect(t, options(map[uint32]string{0: s.URL}),
		trace(`{"timestamp": 0, "input_length": 16, "output_length": 1, "hash_ids": [1]}`),
		&fakeRouter{pick: func([]uint32) uint32 { return 5 }})
	if !strings.Contains(recs[0].Error, "worker 5") {
		t.Fatalf("error %q should name the worker the router chose", recs[0].Error)
	}
}

func TestRunRejectsInvalidOptions(t *testing.T) {
	o := options(map[uint32]string{0: "http://127.0.0.1:1"})
	o.Vocab = 0
	err := Run(context.Background(), o, trace(), &fakeRouter{}, http.DefaultClient, func(Record) {})
	if err == nil || !strings.Contains(err.Error(), "vocab") {
		t.Fatalf("Run with vocab 0: %v, want an error naming vocab", err)
	}
}

func TestSummarizeCountsOnlySucceededTokensAndRoutedWorkers(t *testing.T) {
	recs := []Record{
		{Routed: true, Worker: 0, TraceTokens: 100, PromptTokens: 100, EnginePromptTokens: 100, CachedTokens: 32,
			ClaimedBlocks: 3, TTFTMs: 10, EngineTTFTMs: 8, RouteMs: 1, E2EMs: 20},
		{Routed: true, Worker: 1, TraceTokens: 300, PromptTokens: 200, EnginePromptTokens: 200, CachedTokens: 48,
			ClaimedBlocks: 2, TTFTMs: 30, EngineTTFTMs: 25, RouteMs: 3, E2EMs: 40},
		{Routed: true, Worker: 1, TraceTokens: 50, PromptTokens: 50, Error: "engine: HTTP 500"},
		{TraceTokens: 50, PromptTokens: 50, Error: "route: unavailable"},
	}
	// Claims of 3 and 2 blocks of 16 tokens: 48 > 32 cached, 32 < 48 cached.
	s := Summarize(recs, 16)
	if s.Requests != 4 || s.Failed != 2 || s.CutPrompts != 1 || s.PromptTokens != 300 || s.CachedTokens != 80 ||
		s.ClaimedTokens != 80 || s.ClaimedMore != 1 || s.ClaimedLess != 1 {
		t.Fatalf("summary %+v", s)
	}
	if s.CachedShare == nil || *s.CachedShare != 80.0/300 {
		t.Errorf("cached share %v, want 80/300", s.CachedShare)
	}
	if s.PerWorker[0] != 1 || s.PerWorker[1] != 2 || len(s.PerWorker) != 2 {
		t.Errorf("per worker %v, want 0:1 and 1:2 (the unrouted request counted nowhere)", s.PerWorker)
	}
	if s.TTFTUs.N != 2 || *s.TTFTUs.P50 != 10000 || *s.TTFTUs.Max != 30000 || *s.RouteUs.P99 != 3000 {
		t.Errorf("ttft %+v, route %+v", s.TTFTUs, s.RouteUs)
	}
}
