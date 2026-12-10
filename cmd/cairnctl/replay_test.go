package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/replay"
	"github.com/ritikmahy5/cairn/internal/setup"
)

func TestReplayUsageErrorsExitTwo(t *testing.T) {
	full := []string{"replay", "-config", "x.yaml", "-trace", "t.jsonl", "-duration", "1m", "-model", "m", "-vocab", "100",
		"-max-model-len", "4096", "-out", "o"}
	for _, args := range [][]string{{"replay"}, {"replay", "-config", "x.yaml"}, {"replay", "extra"},
		append(full, "-engines", "0"), append(full, "-engines", "x=http://h:1"), append(full, "-engines", "0=ftp://h"),
		append(full, "-engines", "0=http://h:1,0=http://h:2"), full} {
		var out, errb bytes.Buffer
		if code := run(context.Background(), args, strings.NewReader(""), &out, &errb); code != 2 {
			t.Errorf("cairnctl %s exited %d (%s), want 2", strings.Join(args, " "), code, errb.String())
		}
	}
}

func TestParseEnginesReadsIDURLPairs(t *testing.T) {
	got, err := parseEngines("0=http://10.0.0.5:8000, 3=https://e3.example:443/")
	if err != nil || len(got) != 2 || got[0] != "http://10.0.0.5:8000" || got[3] != "https://e3.example:443/" {
		t.Fatalf("parseEngines = %v, %v", got, err)
	}
}

// streamingEngine answers completions as vLLM's OpenAI server streams them,
// reporting cached tokens of every prompt.
func streamingEngine(cached int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var c struct {
			Prompt    []uint32 `json:"prompt"`
			MaxTokens int      `json:"max_tokens"`
		}
		if err := json.NewDecoder(r.Body).Decode(&c); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"text\":\"x\"}]}\n\n")
		_, _ = fmt.Fprintf(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":%d,\"completion_tokens\":%d,"+
			"\"prompt_tokens_details\":{\"cached_tokens\":%d}}}\n\ndata: [DONE]\n\n", len(c.Prompt), c.MaxTokens, cached)
	}
}

func TestRunReplayWritesRecordsSummaryAndMeta(t *testing.T) {
	cfg, err := config.Load("../../testdata/synthetic_config_full.yaml")
	if err != nil {
		t.Fatal(err)
	}
	ns := setup.Namespace(cfg)
	engine := httptest.NewServer(streamingEngine(16))
	defer engine.Close()
	dir := t.TempDir()
	tracePath := filepath.Join(dir, "trace.jsonl")
	text := `{"timestamp": 0, "input_length": 40, "output_length": 2, "hash_ids": [1]}` + "\n" +
		`{"timestamp": 10, "input_length": 600, "output_length": 1, "hash_ids": [1, 2]}` + "\n"
	if err := os.WriteFile(tracePath, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	o := replay.Options{Duration: time.Second, TimeScale: 1, Namespace: ns, Vocab: 151643, MaxModelLen: 4096,
		Model: "m", Engines: map[uint32]string{3: engine.URL}, RouteTimeout: time.Second, RequestTimeout: 5 * time.Second}
	out := filepath.Join(dir, "out")
	s, err := runReplay(context.Background(), o, tracePath, out, replayMeta{Notes: "test", TraceSHA256: "abc"},
		&fakeRouter{}, http.DefaultClient)
	if err != nil {
		t.Fatalf("runReplay: %v", err)
	}
	if s.Requests != 2 || s.Failed != 0 || s.CachedTokens != 32 || s.PromptTokens != 640 || s.ClaimedTokens != int64(2*2*ns.BlockSize) {
		t.Fatalf("summary %+v", s)
	}
	f, err := os.Open(filepath.Join(out, "requests.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	var lines int
	for sc := bufio.NewScanner(f); sc.Scan(); lines++ {
		var r replay.Record
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil || r.Worker != 3 || !r.Routed {
			t.Fatalf("line %q: %v", sc.Text(), err)
		}
	}
	if lines != 2 {
		t.Fatalf("requests.jsonl has %d lines, want 2", lines)
	}
	var meta replayMeta
	var sum replay.Summary
	for name, v := range map[string]any{"meta.json": &meta, "summary.json": &sum} {
		b, err := os.ReadFile(filepath.Join(out, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(b, v); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if meta.Notes != "test" || meta.Interrupted || meta.StartedAt.IsZero() || meta.FinishedAt.Before(meta.StartedAt) ||
		sum.Requests != 2 || *sum.CachedShare != 32.0/640 {
		t.Fatalf("meta %+v, summary %+v", meta, sum)
	}
	// A second replay into the same directory is refused, not mixed in.
	if _, err := runReplay(context.Background(), o, tracePath, out, replayMeta{}, &fakeRouter{}, http.DefaultClient); err == nil {
		t.Fatal("runReplay into an existing directory succeeded")
	}
}

func TestFileSHA256(t *testing.T) {
	p := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(p, []byte("cairn"), 0o644); err != nil {
		t.Fatal(err)
	}
	want := sha256.Sum256([]byte("cairn"))
	if got, err := fileSHA256(p); err != nil || got != hex.EncodeToString(want[:]) {
		t.Fatalf("fileSHA256 = %q, %v", got, err)
	}
}
