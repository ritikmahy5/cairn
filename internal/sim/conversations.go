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

// ConversationParams configures the conversations workload.
type ConversationParams struct {
	// Rate is the number of conversations started per second (Poisson).
	Rate float64
	// A few short system prompts, shared by all conversations.
	SystemPrompts, SystemPromptTokens int
	SystemPromptZipf                  float64
	// Each conversation opens with a private context of between
	// ContextTokensMin and ContextTokensMax tokens that no other
	// conversation shares.
	ContextTokensMin, ContextTokensMax int

	MeanTurns                        float64
	UserTokensMin, UserTokensMax     int
	OutputTokensMin, OutputTokensMax int
	ThinkTime                        time.Duration
	// MaxContextTokens ends a conversation before a turn whose prompt plus
	// output would exceed it.
	MaxContextTokens int
	// HistoryWithoutOutput leaves each answer out of the next prompt, which
	// then holds the earlier prompts and the new user tokens only (for an
	// engine whose answers cannot be fixed in advance).
	HistoryWithoutOutput bool
	// TokenMin and TokenMax, if not both zero, keep every token ID in
	// [TokenMin, TokenMax] (a model's valid vocabulary); otherwise IDs use
	// the full 32-bit range.
	TokenMin, TokenMax uint32

	// Seed keys every conversation's plan and content.
	Seed uint64
	// Duration ends the workload: no request arrives later.
	Duration  time.Duration
	BlockSize int
	Namespace keys.NamespaceID
}

// plannedTurn is one turn of a conversation, drawn when it starts.
type plannedTurn struct {
	user, output int
	think        time.Duration // before this turn; unused for the first
}

type plannedConversation struct {
	id      uint64
	turns   []plannedTurn
	next    int      // index of the next turn to send
	history []uint32 // the next prompt's prefix
}

// Conversations generates many long conversations, each over its own
// private context, so that most reusable tokens belong to a single
// conversation: a router that does not know where a conversation's history
// lives loses most of the reuse. Turns are closed loop: a later turn is
// produced by FollowUp only once the previous one has been answered, and
// arrives a think time later.
//
// Everything about a conversation (system prompt, context, number of turns,
// each turn's lengths and think time, all content) is drawn when it starts
// from randomness keyed by the seed and the conversation's number. Only the
// start times come from the run's stream, and they do not depend on
// completions, so for one seed every routing policy, and a real engine, see
// the same conversations; only the arrival times of later turns differ.
type Conversations struct {
	p       ConversationParams
	r       *rand.Rand
	sysZipf *detrand.Zipf
	queue   arrivals
	seq     uint64
	nextID  uint64
	convs   uint64
	// open holds conversations whose last request awaits completion.
	open map[uint64]*plannedConversation
}

// NewConversations returns a generator whose start times are drawn from r.
func NewConversations(p ConversationParams, r *rand.Rand) (*Conversations, error) {
	firstTurn := p.SystemPromptTokens + p.ContextTokensMax + p.UserTokensMax + p.OutputTokensMax
	if p.Rate <= 0 || p.BlockSize < 1 || p.SystemPrompts < 1 || p.SystemPromptTokens < 0 || p.ContextTokensMin < 0 ||
		p.ContextTokensMax < p.ContextTokensMin || p.MeanTurns < 1 || p.UserTokensMin < 1 ||
		p.UserTokensMax < p.UserTokensMin || p.OutputTokensMin < 0 || p.OutputTokensMax < p.OutputTokensMin ||
		p.MaxContextTokens < firstTurn || p.TokenMax < p.TokenMin {
		return nil, fmt.Errorf("sim: invalid conversations workload parameters %+v", p)
	}
	sysZipf, err := detrand.NewZipf(p.SystemPrompts, p.SystemPromptZipf)
	if err != nil {
		return nil, err
	}
	c := &Conversations{p: p, r: r, sysZipf: sysZipf, open: map[uint64]*plannedConversation{}}
	c.push(sm.Time(0).Add(c.interArrival()))
	return c, nil
}

func (c *Conversations) interArrival() time.Duration {
	return time.Duration(detrand.Exponential(c.r, float64(time.Second)/c.p.Rate))
}

func (c *Conversations) push(at sm.Time) {
	c.seq++
	heap.Push(&c.queue, arrival{at: at, seq: c.seq})
}

func (c *Conversations) end() sm.Time { return sm.Time(0).Add(c.p.Duration) }

// Next returns the first turn of the next conversation.
func (c *Conversations) Next() (*Request, bool) {
	if c.queue.Len() == 0 {
		return nil, false
	}
	a := heap.Pop(&c.queue).(arrival)
	if a.at > c.end() {
		c.queue = nil // everything else arrives even later
		return nil, false
	}
	c.push(a.at.Add(c.interArrival()))
	c.convs++
	return c.turn(a.at, c.plan(c.convs)), true
}

// FollowUp returns the next turn of the conversation whose request id
// completed at done, arriving that turn's think time later, if the
// conversation continues within the workload's duration.
func (c *Conversations) FollowUp(id uint64, done sm.Time) (*Request, bool) {
	conv, ok := c.open[id]
	if !ok {
		return nil, false
	}
	delete(c.open, id)
	at := done.Add(conv.turns[conv.next].think)
	if at > c.end() {
		return nil, false
	}
	return c.turn(at, conv), true
}

// plan draws everything about conversation n.
func (c *Conversations) plan(n uint64) *plannedConversation {
	p := c.p
	r := tokenRand("cairn/conversations/plan/v1", p.Seed, n)
	uniform := func(lo, hi int) int { return lo + r.IntN(hi-lo+1) }
	turns := 1
	for turns < 1000 && r.Float64() < 1-1/p.MeanTurns {
		turns++
	}
	sys := uint64(c.sysZipf.Sample(r))
	ctx := uniform(p.ContextTokensMin, p.ContextTokensMax)
	conv := &plannedConversation{id: n}
	conv.history = c.tokens(nil, p.SystemPromptTokens, "cairn/conversations/system/v1", p.Seed, sys)
	conv.history = c.tokens(conv.history, ctx, "cairn/conversations/context/v1", p.Seed, n)
	// Keep turns while the prompt plus output fits: the first always does
	// (NewConversations checks it), later ones grow with the history.
	prompt := len(conv.history)
	for k := range turns {
		t := plannedTurn{user: uniform(p.UserTokensMin, p.UserTokensMax), output: uniform(p.OutputTokensMin, p.OutputTokensMax)}
		if k > 0 {
			t.think = time.Duration(detrand.Exponential(r, float64(p.ThinkTime)))
		}
		prompt += t.user
		if prompt+t.output > p.MaxContextTokens {
			break
		}
		conv.turns = append(conv.turns, t)
		if !p.HistoryWithoutOutput {
			prompt += t.output
		}
	}
	return conv
}

// tokens appends n tokens of the content named by domain and ids, in the
// configured token range.
func (c *Conversations) tokens(dst []uint32, n int, domain string, ids ...uint64) []uint32 {
	if c.p.TokenMin == 0 && c.p.TokenMax == 0 {
		return appendTokens(dst, n, domain, ids...)
	}
	r := tokenRand(domain, ids...)
	span := c.p.TokenMax - c.p.TokenMin + 1 // TokenMax ≥ TokenMin; 0 only if the range is all of uint32
	for range n {
		v := r.Uint32()
		if span != 0 {
			v = c.p.TokenMin + v%span
		}
		dst = append(dst, v)
	}
	return dst
}

// turn builds the request for the conversation's next turn and, if the
// conversation continues, remembers it until the request completes.
func (c *Conversations) turn(at sm.Time, conv *plannedConversation) *Request {
	k := conv.next
	t := conv.turns[k]
	turn := uint64(k + 1)
	prompt := c.tokens(conv.history, t.user, "cairn/conversations/user/v1", c.p.Seed, conv.id, turn)
	output := c.tokens(make([]uint32, 0, t.output), t.output, "cairn/conversations/output/v1", c.p.Seed, conv.id, turn)
	c.nextID++
	r := &Request{
		ID: c.nextID, Arrival: at, Prompt: prompt, Output: output,
		Keys: keys.DeriveChain(c.p.Namespace, uint32(c.p.BlockSize), prompt),
	}
	conv.next++
	if conv.next < len(conv.turns) {
		// The next prompt contains this one (and its answer, unless left
		// out). The slice is copied so later appends never alias this
		// request's prompt.
		h := append(make([]uint32, 0, len(prompt)+len(output)), prompt...)
		if !c.p.HistoryWithoutOutput {
			h = append(h, output...)
		}
		conv.history = h
		c.open[r.ID] = conv
	}
	return r
}

// Err reports no errors; the generator cannot fail once constructed.
func (c *Conversations) Err() error { return nil }
