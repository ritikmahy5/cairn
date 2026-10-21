package vllm

import (
	"strings"
	"testing"
)

// A /metrics page shaped like vLLM 0.32's (two engines of one model).
const scrape = `# HELP vllm:num_requests_running Number of requests in model execution batches.
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{engine="0",model_name="Qwen/Qwen3-0.6B"} 3.0
vllm:num_requests_running{engine="1",model_name="Qwen/Qwen3-0.6B"} 2.0
# TYPE vllm:num_requests_waiting gauge
vllm:num_requests_waiting{engine="0",model_name="Qwen/Qwen3-0.6B"} 7.0
vllm:num_requests_waiting{engine="1",model_name="Qwen/Qwen3-0.6B"} 0.0
# TYPE vllm:prompt_tokens counter
vllm:prompt_tokens_total{engine="0",model_name="Qwen/Qwen3-0.6B"} 123456.0
vllm:prompt_tokens_created{engine="0",model_name="Qwen/Qwen3-0.6B"} 1.79e+09
vllm:num_requests_running_other 99
`

func TestMetricsAreSummedOverEngines(t *testing.T) {
	m, err := ParseMetrics(strings.NewReader(scrape))
	if err != nil {
		t.Fatal(err)
	}
	if m.Running != 5 || m.Waiting != 7 || m.PromptTokens != 123456 {
		t.Fatalf("%+v, want running 5, waiting 7, 123456 prompt tokens", m)
	}
}

func TestMissingMetricIsNamed(t *testing.T) {
	_, err := ParseMetrics(strings.NewReader(strings.ReplaceAll(scrape, "vllm:num_requests_waiting", "vllm:requests_waiting")))
	if err == nil || !strings.Contains(err.Error(), "vllm:num_requests_waiting") {
		t.Fatalf("error %v, want it to name vllm:num_requests_waiting", err)
	}
}

func TestAPromptCounterGoingDownIsARestart(t *testing.T) {
	var d RestartDetector
	for i, c := range []struct {
		tokens  float64
		restart bool
	}{{100, false}, {150, false}, {150, false}, {20, true}, {40, false}} {
		if got := d.Observe(EngineMetrics{PromptTokens: c.tokens}); got != c.restart {
			t.Fatalf("scrape %d (%g tokens): restart %v, want %v", i, c.tokens, got, c.restart)
		}
	}
}
