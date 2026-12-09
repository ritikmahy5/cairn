package main

import (
	"container/heap"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"

	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/detrand"
	"github.com/ritikmahy5/cairn/internal/setup"
	"github.com/ritikmahy5/cairn/internal/sim"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// workloadStats describes a configuration's workload, for sizing
// experiments. Requests and Conversations count the whole run; the rest
// is over the measurement window, from the warm-up to the end.
type workloadStats struct {
	Requests int `json:"requests"`
	// Conversations counts first requests: conversations started, or trace
	// records (each its own).
	Conversations        int     `json:"conversations"`
	TurnsPerConversation float64 `json:"turns_per_conversation"`
	WindowS              float64 `json:"window_s"`
	RequestsPerS         float64 `json:"requests_per_s"`
	MeanPromptTokens     float64 `json:"mean_prompt_tokens"`
	MedianPromptTokens   float64 `json:"median_prompt_tokens"`
	MeanOutputTokens     float64 `json:"mean_output_tokens"`
	// MeanServiceS is the mean time to serve a request with nothing cached
	// under the configuration's cost model, and OfferedLoad the share of
	// the fleet's slots (workers × max_concurrency) that would keep busy:
	// an upper bound, since reuse only shortens prefill.
	MeanServiceS float64 `json:"mean_service_s_nothing_cached"`
	OfferedLoad  float64 `json:"offered_load_nothing_cached"`
}

// workloadCmd prints the workload statistics of one sweep point as JSON.
// Later turns of a conversation are generated as if each request were
// served in exactly its nothing-cached time, without queueing.
func workloadCmd(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("workload", flag.ContinueOnError)
	fs.SetOutput(stderr)
	point := fs.Int("point", 1, "the sweep point to describe (1-based)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 1 {
		_, _ = fmt.Fprintln(stderr, "usage: cairn-sim workload [-point N] <config.yaml>")
		return 2
	}
	cfg, err := config.Load(fs.Arg(0))
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "%s: invalid configuration: %v\n", fs.Arg(0), err)
		return 1
	}
	points, err := cfg.Expand()
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "workload: %v\n", err)
		return 1
	}
	if *point < 1 || *point > len(points) {
		_, _ = fmt.Fprintf(stderr, "workload: point %d out of range 1..%d\n", *point, len(points))
		return 2
	}
	stats, err := describeWorkload(&points[*point-1])
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "workload: %v\n", err)
		return 1
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(stats)
	return 0
}

func describeWorkload(c *config.Config) (*workloadStats, error) {
	if c.Workload.Kind == "mutations" {
		return nil, fmt.Errorf(`workload kind "mutations" issues no requests`)
	}
	var trace io.Reader
	if c.Workload.Kind == "mooncake" {
		f, err := os.Open(c.Workload.Path)
		if err != nil {
			return nil, err
		}
		defer func() { _ = f.Close() }()
		trace = f
	}
	src, err := setup.Workload(c, detrand.NewStreams(c.Seed), trace)
	if err != nil {
		return nil, err
	}
	cm := c.Fleet.CostModel
	cost, err := sim.NewCostModel(cm.AMs, cm.BUsPerTok, cm.CNsPerTok2, cm.DUsPerCtxTok, cm.TDecodeMs)
	if err != nil {
		return nil, err
	}
	fu, _ := src.(sim.FollowUps)
	warmup := sm.Time(0).Add(setup.S(c.WarmupS))
	s := &workloadStats{WindowS: c.DurationS - c.WarmupS}
	var prompts []int
	var outTokens, service float64

	// One queue of arrivals and completions in time order.
	var q events
	pull := func() {
		if r, ok := src.Next(); ok {
			s.Conversations++
			heap.Push(&q, event{at: r.Arrival, req: r, first: true})
		}
	}
	pull()
	for q.Len() > 0 {
		e := heap.Pop(&q).(event)
		if e.done {
			if fu != nil {
				if next, ok := fu.FollowUp(e.req.ID, e.at); ok {
					heap.Push(&q, event{at: next.Arrival, req: next})
				}
			}
			continue
		}
		if e.first {
			pull()
		}
		s.Requests++
		d := cost.Prefill(len(e.req.Prompt), len(e.req.Prompt)) + cost.Decode(len(e.req.Output))
		heap.Push(&q, event{at: e.at.Add(d), req: e.req, done: true})
		if e.at >= warmup {
			prompts = append(prompts, len(e.req.Prompt))
			outTokens += float64(len(e.req.Output))
			service += d.Seconds()
		}
	}
	if err := src.Err(); err != nil {
		return nil, err
	}
	if s.Conversations > 0 {
		s.TurnsPerConversation = float64(s.Requests) / float64(s.Conversations)
	}
	if n := len(prompts); n > 0 {
		slices.Sort(prompts)
		total := 0
		for _, p := range prompts {
			total += p
		}
		s.MeanPromptTokens, s.MeanOutputTokens, s.MeanServiceS = float64(total)/float64(n), outTokens/float64(n), service/float64(n)
		s.MedianPromptTokens = float64(prompts[n/2])
		if n%2 == 0 {
			s.MedianPromptTokens = float64(prompts[n/2-1]+prompts[n/2]) / 2
		}
		if s.WindowS > 0 {
			s.RequestsPerS = float64(n) / s.WindowS
			s.OfferedLoad = s.RequestsPerS * s.MeanServiceS / float64(c.Fleet.Workers*c.Fleet.MaxConcurrency)
		}
	}
	return s, nil
}

// event is an arrival (first: from the source's Next) or a completion.
type event struct {
	at          sm.Time
	req         *sim.Request
	first, done bool
}

type events []event

func (q events) Len() int { return len(q) }
func (q events) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].done && !q[j].done // a fixed order for ties: completions first
}
func (q events) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *events) Push(x any)   { *q = append(*q, x.(event)) }
func (q *events) Pop() any {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}
