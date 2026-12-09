package main

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/sim"
)

// With every length fixed and one turn per conversation, each request has
// a 64 + 500 + 20 = 584-token prompt and a 30-token answer, so the mean
// service time is exactly the cost model's time for that request.
func TestWorkloadMatchesAnAnalyticCase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "w.yaml")
	doc := `experiment: x
seed: 1
mode: des
duration_s: 400
warmup_s: 100
fleet: {workers: 4, max_concurrency: 2}
workload:
  kind: conversations
  conversations: {rate_per_s: 3, system_prompts: {count: 2, tokens: 64}, context_tokens_min: 500, context_tokens_max: 500,
    mean_turns: 1, user_tokens_min: 20, user_tokens_max: 20, output_tokens_min: 30, output_tokens_max: 30, max_context_tokens: 1000}
`
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	code, out, errs := runCLI("workload", path)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errs)
	}
	var s workloadStats
	if err := json.Unmarshal([]byte(out), &s); err != nil {
		t.Fatal(err)
	}
	cm := config.Default().Fleet.CostModel
	cost, err := sim.NewCostModel(cm.AMs, cm.BUsPerTok, cm.CNsPerTok2, cm.DUsPerCtxTok, cm.TDecodeMs)
	if err != nil {
		t.Fatal(err)
	}
	want := (cost.Prefill(584, 584) + cost.Decode(30)).Seconds()
	switch {
	case s.TurnsPerConversation != 1 || s.Requests != s.Conversations:
		t.Fatalf("one-turn conversations: %+v", s)
	case s.MeanPromptTokens != 584 || s.MedianPromptTokens != 584 || s.MeanOutputTokens != 30 || s.WindowS != 300:
		t.Fatalf("lengths: %+v", s)
	case math.Abs(s.MeanServiceS-want) > 1e-9:
		t.Fatalf("mean service %v s, want %v s", s.MeanServiceS, want)
	case s.RequestsPerS < 2.7 || s.RequestsPerS > 3.3: // Poisson at 3/s: 900 ± 30 in 300 s
		t.Fatalf("%v requests/s, want about 3", s.RequestsPerS)
	case math.Abs(s.OfferedLoad-s.RequestsPerS*want/8) > 1e-9:
		t.Fatalf("offered load %v, want %v", s.OfferedLoad, s.RequestsPerS*want/8)
	}
}

func TestWorkloadIsDeterministicAndRefusesWhatItCannotDescribe(t *testing.T) {
	_, a, _ := runCLI("workload", fixtures+"synthetic_config_conversations.yaml")
	code, b, errs := runCLI("workload", fixtures+"synthetic_config_conversations.yaml")
	if code != 0 || a != b || !strings.Contains(a, `"turns_per_conversation"`) {
		t.Fatalf("exit %d, %s\nfirst: %s\nsecond: %s", code, errs, a, b)
	}
	if code, _, errs := runCLI("workload", fixtures+"synthetic_config_mutations.yaml"); code != 1 || !strings.Contains(errs, "issues no requests") {
		t.Fatalf("mutations: exit %d, %s", code, errs)
	}
	if code, _, _ := runCLI("workload", "-point", "2", fixtures+"synthetic_config_conversations.yaml"); code != 2 {
		t.Fatalf("point beyond the sweep exited %d, want 2", code)
	}
	if code, _, _ := runCLI("workload"); code != 2 {
		t.Fatalf("no config exited %d, want 2", code)
	}
}
