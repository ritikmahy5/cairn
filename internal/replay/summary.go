package replay

import (
	"time"

	"github.com/ritikmahy5/cairn/internal/results"
)

// Summary describes a whole replay. Token sums and shares count only the
// requests that succeeded; times are in microseconds of wall-clock time.
type Summary struct {
	Requests int `json:"requests"`
	Failed   int `json:"failed"`
	// CutPrompts were longer than the model allows and sent shortened.
	CutPrompts int `json:"cut_prompts"`
	// PromptTokens and CachedTokens are the engines' own counts: the
	// prompt tokens they were sent and those they found in their prefix
	// caches. CachedShare is their ratio.
	PromptTokens int64    `json:"prompt_tokens"`
	CachedTokens int64    `json:"cached_tokens"`
	CachedShare  *float64 `json:"cached_share"`
	// ClaimedTokens is what the router believed the chosen engines held
	// (its claimed blocks times the block size). ClaimedMore and
	// ClaimedLess count the requests where that belief exceeded, or fell
	// short of, what the engine then reported.
	ClaimedTokens int64 `json:"claimed_tokens"`
	ClaimedMore   int   `json:"claimed_more"`
	ClaimedLess   int   `json:"claimed_less"`
	// TTFT runs from when a request was due to its first token (routing
	// included), EngineTTFT from when the engine was asked; E2E from due to
	// the last token.
	TTFTUs       results.Quantiles `json:"ttft_us"`
	EngineTTFTUs results.Quantiles `json:"engine_ttft_us"`
	RouteUs      results.Quantiles `json:"route_us"`
	E2EUs        results.Quantiles `json:"e2e_us"`
	// PerWorker counts the requests the router sent to each worker, those
	// that then failed at the engine too.
	PerWorker map[uint32]int `json:"per_worker"`
}

// Summarize totals the records of one replay; blockSize turns the router's
// claimed blocks into tokens.
func Summarize(recs []Record, blockSize uint32) Summary {
	s := Summary{Requests: len(recs), PerWorker: map[uint32]int{}}
	us := func(msec float64) int64 { return int64(msec * float64(time.Millisecond/time.Microsecond)) }
	var ttft, engine, route, e2e []int64
	for _, r := range recs {
		if r.Routed {
			s.PerWorker[r.Worker]++
		}
		if r.PromptTokens < r.TraceTokens {
			s.CutPrompts++
		}
		if r.Error != "" {
			s.Failed++
			continue
		}
		claimed := int64(r.ClaimedBlocks) * int64(blockSize)
		s.PromptTokens += int64(r.EnginePromptTokens)
		s.CachedTokens += int64(r.CachedTokens)
		s.ClaimedTokens += claimed
		switch {
		case claimed > int64(r.CachedTokens):
			s.ClaimedMore++
		case claimed < int64(r.CachedTokens):
			s.ClaimedLess++
		}
		ttft, engine = append(ttft, us(r.TTFTMs)), append(engine, us(r.EngineTTFTMs))
		route, e2e = append(route, us(r.RouteMs)), append(e2e, us(r.E2EMs))
	}
	if s.PromptTokens > 0 {
		v := float64(s.CachedTokens) / float64(s.PromptTokens)
		s.CachedShare = &v
	}
	s.TTFTUs, s.EngineTTFTUs = results.QuantilesOf(ttft), results.QuantilesOf(engine)
	s.RouteUs, s.E2EUs = results.QuantilesOf(route), results.QuantilesOf(e2e)
	return s
}
