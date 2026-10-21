package vllm

import (
	"bufio"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
)

// The vLLM metrics the agent reads, as vLLM v0.32.0 defines them
// (vllm/v1/metrics/loggers.py): two gauges and one counter, each labelled
// by model and engine. prometheus_client exposes a counter with a _total
// suffix.
const (
	metricRunning = "vllm:num_requests_running"
	metricWaiting = "vllm:num_requests_waiting"
	metricPrompt  = "vllm:prompt_tokens_total"
)

// EngineMetrics is what the agent learns from a scrape of vLLM's /metrics,
// summed over the engines the server reports.
type EngineMetrics struct {
	Running, Waiting int32
	// PromptTokens is the number of prefill tokens processed since the
	// engine started; it only goes down when the engine restarts.
	PromptTokens float64
}

// ParseMetrics reads a Prometheus text exposition. It fails, naming the
// metric, if one the agent relies on is missing, so a vLLM that renamed it
// is noticed instead of reporting an idle worker.
func ParseMetrics(r io.Reader) (EngineMetrics, error) {
	var m EngineMetrics
	var running, waiting, prompt float64
	seen := map[string]bool{}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		name, value, ok := sample(line)
		if !ok {
			continue
		}
		switch name {
		case metricRunning:
			running += value
		case metricWaiting:
			waiting += value
		case metricPrompt:
			prompt += value
		default:
			continue
		}
		seen[name] = true
	}
	if err := sc.Err(); err != nil {
		return m, fmt.Errorf("vllm: reading metrics: %w", err)
	}
	for _, name := range []string{metricRunning, metricWaiting, metricPrompt} {
		if !seen[name] {
			return m, fmt.Errorf("vllm: metrics have no %s (the agent expects vLLM 0.32's metric names)", name)
		}
	}
	if running < 0 || waiting < 0 || running > math.MaxInt32 || waiting > math.MaxInt32 {
		return m, fmt.Errorf("vllm: request counts out of range (running %g, waiting %g)", running, waiting)
	}
	m.Running, m.Waiting, m.PromptTokens = int32(running), int32(waiting), prompt
	return m, nil
}

// sample splits one exposition line into the metric name and value.
func sample(line string) (string, float64, bool) {
	name := line
	if i := strings.IndexAny(line, "{ "); i >= 0 {
		name = line[:i]
	}
	rest := line[len(name):]
	if strings.HasPrefix(rest, "{") {
		end := strings.LastIndexByte(rest, '}')
		if end < 0 {
			return "", 0, false
		}
		rest = rest[end+1:]
	}
	fields := strings.Fields(rest)
	if len(fields) == 0 {
		return "", 0, false
	}
	v, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return "", 0, false
	}
	return name, v, true
}

// RestartDetector tells, from successive scrapes, when the engine
// restarted: its prompt-token counter went down. An engine that restarts
// comes back with an empty cache, and its event numbering may not show it
// (a subscriber can miss a restarted engine's first batches), so the agent
// checks both.
type RestartDetector struct {
	last float64
	seen bool
}

// Observe reports whether m shows a restart since the previous scrape.
func (d *RestartDetector) Observe(m EngineMetrics) bool {
	restarted := d.seen && m.PromptTokens < d.last
	d.last, d.seen = m.PromptTokens, true
	return restarted
}
