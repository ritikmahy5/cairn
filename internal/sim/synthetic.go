package sim

import (
	"container/heap"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/ritikmahy5/cairn/internal/detrand"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// SyntheticParams configures the synthetic workload generator.
type SyntheticParams struct {
	// Conversations start as a Poisson process at Rate per second, or, if
	// MMPP is set, alternate between Rate and HighRate with exponentially
	// distributed periods of mean MeanLow and MeanHigh.
	Rate, HighRate    float64
	MMPP              bool
	MeanLow, MeanHigh time.Duration

	SystemPrompts, SystemPromptTokens int
	SystemPromptZipf                  float64
	Documents, DocumentTokens         int
	DocumentZipf, DocumentProbability float64

	MeanTurns                        float64
	UserTokensMin, UserTokensMax     int
	OutputTokensMin, OutputTokensMax int
	ThinkTime                        time.Duration

	// Duration ends the workload: no request arrives later.
	Duration  time.Duration
	BlockSize int
	Namespace keys.NamespaceID
}

type conversation struct {
	id        uint64
	history   []uint32 // the prompt so far: system prompt, document, earlier turns
	turn      uint64
	turnsLeft int
}

type arrival struct {
	at  sm.Time
	seq uint64
}

type arrivals []arrival

func (a arrivals) Len() int { return len(a) }
func (a arrivals) Less(i, j int) bool {
	if a[i].at != a[j].at {
		return a[i].at < a[j].at
	}
	return a[i].seq < a[j].seq
}
func (a arrivals) Swap(i, j int) { a[i], a[j] = a[j], a[i] }
func (a *arrivals) Push(x any)   { *a = append(*a, x.(arrival)) }
func (a *arrivals) Pop() any {
	old := *a
	x := old[len(old)-1]
	*a = old[:len(old)-1]
	return x
}

// Synthetic generates multi-turn conversations over shared system prompts
// and documents. Next yields the first turn of each conversation in arrival
// order; a later turn exists only once the previous one has been answered,
// so it is produced by FollowUp when that turn completes, and arrives a
// think time later. Every random choice comes from one seeded stream, drawn
// in simulation order, so a seed reproduces the workload exactly.
type Synthetic struct {
	p        SyntheticParams
	r        *rand.Rand
	sysZipf  *detrand.Zipf
	docZipf  *detrand.Zipf
	queue    arrivals
	seq      uint64
	nextID   uint64
	convs    uint64
	high     bool    // MMPP state
	switchAt sm.Time // next MMPP state change
	// open holds conversations whose last request awaits completion.
	open map[uint64]*conversation
}

// NewSynthetic returns a generator drawing from r.
func NewSynthetic(p SyntheticParams, r *rand.Rand) (*Synthetic, error) {
	if p.Rate <= 0 || p.BlockSize < 1 || p.SystemPrompts < 1 || p.Documents < 1 || p.MeanTurns < 1 ||
		p.UserTokensMin < 1 || p.UserTokensMax < p.UserTokensMin || p.OutputTokensMax < p.OutputTokensMin ||
		(p.MMPP && (p.HighRate <= 0 || p.MeanLow <= 0 || p.MeanHigh <= 0)) {
		return nil, fmt.Errorf("sim: invalid synthetic workload parameters %+v", p)
	}
	sysZipf, err := detrand.NewZipf(p.SystemPrompts, p.SystemPromptZipf)
	if err != nil {
		return nil, err
	}
	docZipf, err := detrand.NewZipf(p.Documents, p.DocumentZipf)
	if err != nil {
		return nil, err
	}
	s := &Synthetic{p: p, r: r, sysZipf: sysZipf, docZipf: docZipf, open: map[uint64]*conversation{}}
	if p.MMPP {
		s.switchAt = sm.Time(0).Add(s.exp(p.MeanLow))
	}
	s.push(sm.Time(0).Add(s.interArrival(0)))
	return s, nil
}

func (s *Synthetic) exp(mean time.Duration) time.Duration {
	return time.Duration(detrand.Exponential(s.r, float64(mean)))
}

// interArrival returns the time from now to the next conversation start.
func (s *Synthetic) interArrival(now sm.Time) time.Duration {
	if !s.p.MMPP {
		return s.exp(time.Duration(float64(time.Second) / s.p.Rate))
	}
	// The process is memoryless, so when a state change comes first the
	// draw restarts from it at the new rate.
	t := now
	for {
		rate, mean := s.p.Rate, s.p.MeanHigh
		if s.high {
			rate, mean = s.p.HighRate, s.p.MeanLow
		}
		next := t.Add(s.exp(time.Duration(float64(time.Second) / rate)))
		if next < s.switchAt {
			return next.Sub(now)
		}
		t, s.high = s.switchAt, !s.high
		s.switchAt = t.Add(s.exp(mean))
	}
}

func (s *Synthetic) push(at sm.Time) {
	s.seq++
	heap.Push(&s.queue, arrival{at: at, seq: s.seq})
}

func (s *Synthetic) uniform(lo, hi int) int { return lo + s.r.IntN(hi-lo+1) }

// Next returns the first turn of the next conversation.
func (s *Synthetic) Next() (*Request, bool) {
	if s.queue.Len() == 0 {
		return nil, false
	}
	a := heap.Pop(&s.queue).(arrival)
	if a.at > s.end() {
		s.queue = nil // everything else arrives even later
		return nil, false
	}
	s.push(a.at.Add(s.interArrival(a.at)))
	return s.turn(a.at, s.startConversation()), true
}

// FollowUp returns the next turn of the conversation whose request id
// completed at done, arriving a think time later, if the conversation
// continues within the workload's duration.
func (s *Synthetic) FollowUp(id uint64, done sm.Time) (*Request, bool) {
	c, ok := s.open[id]
	if !ok {
		return nil, false
	}
	delete(s.open, id)
	at := done.Add(s.exp(s.p.ThinkTime))
	if at > s.end() {
		return nil, false
	}
	return s.turn(at, c), true
}

func (s *Synthetic) end() sm.Time { return sm.Time(0).Add(s.p.Duration) }

func (s *Synthetic) startConversation() *conversation {
	s.convs++
	c := &conversation{id: s.convs, turnsLeft: 1}
	for c.turnsLeft < 1000 && s.r.Float64() < 1-1/s.p.MeanTurns {
		c.turnsLeft++
	}
	sys := uint64(s.sysZipf.Sample(s.r))
	c.history = appendTokens(nil, s.p.SystemPromptTokens, "cairn/synthetic/system/v1", sys)
	if s.r.Float64() < s.p.DocumentProbability {
		doc := uint64(s.docZipf.Sample(s.r))
		c.history = appendTokens(c.history, s.p.DocumentTokens, "cairn/synthetic/document/v1", doc)
	}
	return c
}

// turn builds the request for the conversation's next turn and, if the
// conversation continues, remembers it until the request completes.
func (s *Synthetic) turn(at sm.Time, c *conversation) *Request {
	c.turn++
	user := s.uniform(s.p.UserTokensMin, s.p.UserTokensMax)
	out := s.uniform(s.p.OutputTokensMin, s.p.OutputTokensMax)
	prompt := appendTokens(c.history, user, "cairn/synthetic/user/v1", c.id, c.turn)
	output := appendTokens(make([]uint32, 0, out), out, "cairn/synthetic/output/v1", c.id, c.turn)
	s.nextID++
	r := &Request{
		ID: s.nextID, Arrival: at, Prompt: prompt, Output: output,
		Keys: keys.DeriveChain(s.p.Namespace, uint32(s.p.BlockSize), prompt),
	}
	c.turnsLeft--
	if c.turnsLeft > 0 {
		// The next prompt contains this one and its response. The slice is
		// copied so later appends never alias this request's prompt.
		c.history = append(append(make([]uint32, 0, len(prompt)+len(output)), prompt...), output...)
		s.open[r.ID] = c
	}
	return r
}

// Err reports no errors; the generator cannot fail once constructed.
func (s *Synthetic) Err() error { return nil }
