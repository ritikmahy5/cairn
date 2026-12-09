package setup

import (
	"errors"
	"fmt"
	"io"

	"github.com/ritikmahy5/cairn/internal/config"
	"github.com/ritikmahy5/cairn/internal/detrand"
	"github.com/ritikmahy5/cairn/internal/sim"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// Workload returns the configured request source: the synthetic or
// conversations generator drawing from the run's workload stream, or the
// Mooncake trace read from trace.
//
// For one seed, the trace and the conversations generator issue the same
// requests however they are routed and in either mode; a later turn of a
// conversation arrives a fixed think time after the earlier one completes,
// so only its arrival time can differ. The synthetic generator draws start
// times, turn lengths and think times from one stream as requests
// complete, so with conversations of more than one turn two runs see
// workloads that are alike in distribution but not the same requests.
func Workload(c *config.Config, streams *detrand.Streams, trace io.Reader) (sim.Source, error) {
	bs, ns := int(c.Namespace.BlockSize), Namespace(c).ID()
	switch c.Workload.Kind {
	case "synthetic":
		syn := c.Workload.Synthetic
		gen, err := sim.NewSynthetic(sim.SyntheticParams{
			Rate: syn.Arrival.RatePerS, HighRate: syn.Arrival.HighRatePerS, MMPP: syn.Arrival.Process == "mmpp",
			MeanLow: S(syn.Arrival.MeanLowS), MeanHigh: S(syn.Arrival.MeanHighS),
			SystemPrompts: syn.SystemPrompts.Count, SystemPromptTokens: syn.SystemPrompts.Tokens, SystemPromptZipf: syn.SystemPrompts.ZipfS,
			Documents: syn.Documents.Count, DocumentTokens: syn.Documents.Tokens, DocumentZipf: syn.Documents.ZipfS,
			DocumentProbability: syn.Documents.Probability,
			MeanTurns:           syn.Conversations.MeanTurns,
			UserTokensMin:       syn.Conversations.UserTokensMin, UserTokensMax: syn.Conversations.UserTokensMax,
			OutputTokensMin: syn.Conversations.OutputTokensMin, OutputTokensMax: syn.Conversations.OutputTokensMax,
			ThinkTime: S(syn.Conversations.ThinkTimeS),
			// Generated in unscaled time, then scaled into the run's time.
			Duration: S(c.DurationS / c.Workload.TimeScale), BlockSize: bs, Namespace: ns,
		}, streams.Stream(detrand.StreamWorkload))
		if err != nil {
			return nil, err
		}
		return &scaled{src: gen, scale: c.Workload.TimeScale}, nil
	case "conversations":
		cv := c.Workload.Conversations
		gen, err := sim.NewConversations(sim.ConversationParams{
			Rate:          cv.RatePerS,
			SystemPrompts: cv.SystemPrompts.Count, SystemPromptTokens: cv.SystemPrompts.Tokens, SystemPromptZipf: cv.SystemPrompts.ZipfS,
			ContextTokensMin: cv.ContextTokensMin, ContextTokensMax: cv.ContextTokensMax,
			MeanTurns:     cv.MeanTurns,
			UserTokensMin: cv.UserTokensMin, UserTokensMax: cv.UserTokensMax,
			OutputTokensMin: cv.OutputTokensMin, OutputTokensMax: cv.OutputTokensMax,
			ThinkTime: S(cv.ThinkTimeS), MaxContextTokens: cv.MaxContextTokens,
			HistoryWithoutOutput: cv.HistoryWithoutOutput, TokenMin: cv.TokenMin, TokenMax: cv.TokenMax,
			// Content is keyed by the run's seed, so every policy run with
			// one seed sees the same conversations.
			Seed:     c.Seed,
			Duration: S(c.DurationS / c.Workload.TimeScale), BlockSize: bs, Namespace: ns,
		}, streams.Stream(detrand.StreamWorkload))
		if err != nil {
			return nil, err
		}
		return &scaled{src: gen, scale: c.Workload.TimeScale}, nil
	case "mooncake":
		if trace == nil {
			return nil, errors.New("setup: a Mooncake workload needs the trace")
		}
		return sim.NewMooncake(trace, c.Workload.TimeScale, c.Duration(), bs, ns), nil
	}
	return nil, fmt.Errorf("setup: unknown workload kind %q", c.Workload.Kind)
}

// scaled multiplies a generated workload's arrival times by the time scale
// so time_scale means the same for both workload kinds: below 1 replays the
// same requests faster. Follow-up turns are generated in unscaled time too.
type scaled struct {
	src   sim.Source
	scale float64
}

func (s *scaled) Next() (*sim.Request, bool) {
	r, ok := s.src.Next()
	if ok {
		r.Arrival = sm.Time(float64(r.Arrival) * s.scale)
	}
	return r, ok
}

func (s *scaled) Err() error { return s.src.Err() }

// FollowUp implements sim.FollowUps when the wrapped source does.
func (s *scaled) FollowUp(id uint64, done sm.Time) (*sim.Request, bool) {
	f, ok := s.src.(sim.FollowUps)
	if !ok {
		return nil, false
	}
	r, ok := f.FollowUp(id, sm.Time(float64(done)/s.scale))
	if ok {
		r.Arrival = max(sm.Time(float64(r.Arrival)*s.scale), done)
	}
	return r, ok
}
