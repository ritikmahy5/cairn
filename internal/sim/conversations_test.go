package sim

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

func conversationParams() ConversationParams {
	return ConversationParams{
		Rate: 2, SystemPrompts: 3, SystemPromptTokens: 64, SystemPromptZipf: 1,
		ContextTokensMin: 200, ContextTokensMax: 600, MeanTurns: 4,
		UserTokensMin: 8, UserTokensMax: 32, OutputTokensMin: 4, OutputTokensMax: 16,
		ThinkTime: 2 * time.Second, MaxContextTokens: 2000,
		Seed: 11, Duration: 60 * time.Second, BlockSize: 16, Namespace: testNS.ID(),
	}
}

func newConversations(t testing.TB, p ConversationParams, stream uint64) *Conversations {
	t.Helper()
	c, err := NewConversations(p, rand.New(rand.NewPCG(stream, 0)))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// turnRef names a request by its conversation (numbered in order of start,
// from 0) and turn (from 1).
type turnRef struct{ conv, turn int }

// played is every request of a run by conversation and turn, with the
// time each was answered.
type played struct {
	req  map[turnRef]*Request
	done map[turnRef]sm.Time
}

// play starts every conversation, then answers each request delay after it
// arrives, conversation by conversation, until none continues.
func play(c *Conversations, delay time.Duration) played {
	out := played{req: map[turnRef]*Request{}, done: map[turnRef]sm.Time{}}
	var queue []turnRef
	for n := 0; ; n++ {
		r, ok := c.Next()
		if !ok {
			break
		}
		ref := turnRef{n, 1}
		out.req[ref] = r
		queue = append(queue, ref)
	}
	for len(queue) > 0 {
		ref := queue[0]
		queue = queue[1:]
		r := out.req[ref]
		out.done[ref] = r.Arrival.Add(delay)
		if next, ok := c.FollowUp(r.ID, out.done[ref]); ok {
			nref := turnRef{ref.conv, ref.turn + 1}
			out.req[nref] = next
			queue = append(queue, nref)
		}
	}
	return out
}

func TestConversationsAreDeterministic(t *testing.T) {
	p := conversationParams()
	a, b := play(newConversations(t, p, 1), time.Second), play(newConversations(t, p, 1), time.Second)
	if len(a.req) != len(b.req) {
		t.Fatalf("same seed gave %d and %d requests", len(a.req), len(b.req))
	}
	for ref, r := range a.req {
		s := b.req[ref]
		if s == nil || s.ID != r.ID || s.Arrival != r.Arrival || !slices.Equal(s.Prompt, r.Prompt) || !slices.Equal(s.Output, r.Output) {
			t.Fatalf("same seed gave a different %+v", ref)
		}
	}
	// The stream only draws start times: with another stream, conversation
	// n starts at another time but is otherwise the same.
	other := play(newConversations(t, p, 2), time.Second)
	first, moved := 0, 0
	for ref, r := range other.req {
		if s := a.req[ref]; s != nil && ref.turn == 1 {
			first++
			if s.Arrival != r.Arrival {
				moved++
			}
			if !slices.Equal(s.Prompt, r.Prompt) || !slices.Equal(s.Output, r.Output) {
				t.Fatalf("another stream changed the content of %+v", ref)
			}
		}
	}
	if first == 0 || moved == 0 {
		t.Fatalf("%d first turns compared, %d moved; want some of each", first, moved)
	}
	// Another seed gives other content.
	p.Seed++
	if s := play(newConversations(t, p, 1), time.Second).req[turnRef{0, 1}]; slices.Equal(s.Prompt, a.req[turnRef{0, 1}].Prompt) {
		t.Fatal("another seed gave the same first prompt")
	}
}

// Whatever order requests are answered in, and however long each takes,
// every conversation has the same turns with the same content and think
// times: a routing policy changes when turns arrive, never what they are.
func TestConversationsDoNotDependOnCompletions(t *testing.T) {
	p := conversationParams()
	p.Duration = 20 * time.Second
	want := play(newConversations(t, p, 1), time.Second)
	rapid.Check(t, func(rt *rapid.T) {
		c, err := NewConversations(p, rand.New(rand.NewPCG(1, 0)))
		if err != nil {
			rt.Fatal(err)
		}
		got := played{req: map[turnRef]*Request{}, done: map[turnRef]sm.Time{}}
		refs := map[uint64]turnRef{}
		var outstanding []*Request
		starts, more := 0, true
		for more || len(outstanding) > 0 {
			if more && (len(outstanding) == 0 || rapid.Bool().Draw(rt, "start")) {
				r, ok := c.Next()
				if !ok {
					more = false
					continue
				}
				ref := turnRef{starts, 1}
				starts++
				refs[r.ID], got.req[ref] = ref, r
				outstanding = append(outstanding, r)
				continue
			}
			i := rapid.IntRange(0, len(outstanding)-1).Draw(rt, "answer")
			r := outstanding[i]
			outstanding = slices.Delete(outstanding, i, i+1)
			ref := refs[r.ID]
			got.done[ref] = r.Arrival.Add(time.Duration(rapid.Int64Range(0, int64(5*time.Second)).Draw(rt, "delay")))
			if next, ok := c.FollowUp(r.ID, got.done[ref]); ok {
				nref := turnRef{ref.conv, ref.turn + 1}
				refs[next.ID], got.req[nref] = nref, next
				outstanding = append(outstanding, next)
			}
		}
		compared := 0
		for ref, r := range got.req {
			w, ok := want.req[ref]
			if !ok {
				// Possible only for a turn the other run cut at the
				// workload's end.
				if ref.turn == 1 {
					rt.Fatalf("conversation %d started in one run only", ref.conv)
				}
				continue
			}
			compared++
			if !slices.Equal(r.Prompt, w.Prompt) || !slices.Equal(r.Output, w.Output) {
				rt.Fatalf("%+v has different content", ref)
			}
			if ref.turn == 1 && r.Arrival != w.Arrival {
				rt.Fatalf("conversation %d starts at %v, not %v", ref.conv, r.Arrival, w.Arrival)
			}
			if prev := (turnRef{ref.conv, ref.turn - 1}); ref.turn > 1 {
				think, wantThink := r.Arrival.Sub(got.done[prev]), w.Arrival.Sub(want.done[prev])
				if think != wantThink {
					rt.Fatalf("%+v follows a think time of %v, not %v", ref, think, wantThink)
				}
			}
		}
		if compared < len(want.req)/2 {
			rt.Fatalf("only %d of %d turns compared", compared, len(want.req))
		}
	})
}

func TestConversationTurnsExtendTheirHistory(t *testing.T) {
	for _, withoutOutput := range []bool{false, true} {
		p := conversationParams()
		p.HistoryWithoutOutput = withoutOutput
		run := play(newConversations(t, p, 3), time.Second)
		followUps := 0
		for ref, r := range run.req {
			if !slices.Equal(r.Keys, keys.DeriveChain(p.Namespace, uint32(p.BlockSize), r.Prompt)) {
				t.Fatalf("%+v: keys are not the prompt's", ref)
			}
			if len(r.Output) < p.OutputTokensMin || len(r.Output) > p.OutputTokensMax {
				t.Fatalf("%+v: %d output tokens", ref, len(r.Output))
			}
			prev, ok := run.req[turnRef{ref.conv, ref.turn - 1}]
			if !ok {
				continue
			}
			followUps++
			history := slices.Clone(prev.Prompt)
			if !withoutOutput {
				history = append(history, prev.Output...)
			}
			user := len(r.Prompt) - len(history)
			if user < p.UserTokensMin || user > p.UserTokensMax || !slices.Equal(r.Prompt[:len(history)], history) {
				t.Fatalf("history without output %v: %+v does not extend the previous turn by its user tokens", withoutOutput, ref)
			}
		}
		if followUps == 0 {
			t.Fatal("no conversation had a second turn")
		}
	}
}

// Conversations share at most a system prompt; everything after it is
// their own.
func TestConversationsShareOnlyTheirSystemPrompt(t *testing.T) {
	p := conversationParams()
	run := play(newConversations(t, p, 4), time.Second)
	var firsts []*Request
	for n := 0; ; n++ {
		r, ok := run.req[turnRef{n, 1}]
		if !ok {
			break
		}
		lo, hi := p.SystemPromptTokens+p.ContextTokensMin+p.UserTokensMin, p.SystemPromptTokens+p.ContextTokensMax+p.UserTokensMax
		if len(r.Prompt) < lo || len(r.Prompt) > hi {
			t.Fatalf("first prompt of conversation %d has %d tokens, want [%d, %d]", n, len(r.Prompt), lo, hi)
		}
		firsts = append(firsts, r)
	}
	shared := 0
	for i, a := range firsts {
		for _, b := range firsts[i+1:] {
			n := 0
			for n < min(len(a.Prompt), len(b.Prompt)) && a.Prompt[n] == b.Prompt[n] {
				n++
			}
			switch n {
			case p.SystemPromptTokens:
				shared++
			case 0:
			default:
				t.Fatalf("two conversations share %d leading tokens; want 0 or %d", n, p.SystemPromptTokens)
			}
		}
	}
	if shared == 0 {
		t.Fatal("no two conversations share a system prompt")
	}
}

func TestConversationsStayWithinTheContextLimit(t *testing.T) {
	for _, withoutOutput := range []bool{false, true} {
		p := conversationParams()
		p.MeanTurns, p.ThinkTime, p.MaxContextTokens, p.HistoryWithoutOutput = 50, time.Millisecond, 1200, withoutOutput
		longest := 0
		for _, r := range play(newConversations(t, p, 5), time.Millisecond).req {
			longest = max(longest, len(r.Prompt)+len(r.Output))
		}
		// The limit binds: some turn comes within one turn's length of it.
		if longest > p.MaxContextTokens || longest <= p.MaxContextTokens-p.UserTokensMax-p.OutputTokensMax {
			t.Fatalf("history without output %v: longest prompt plus output %d, limit %d", withoutOutput, longest, p.MaxContextTokens)
		}
	}
}

func TestConversationTokensStayInTheirRange(t *testing.T) {
	p := conversationParams()
	p.TokenMin, p.TokenMax = 1000, 1999
	seen := map[uint32]bool{}
	for _, r := range play(newConversations(t, p, 6), time.Second).req {
		for _, tok := range append(slices.Clone(r.Prompt), r.Output...) {
			if tok < p.TokenMin || tok > p.TokenMax {
				t.Fatalf("token %d outside [%d, %d]", tok, p.TokenMin, p.TokenMax)
			}
			seen[tok] = true
		}
	}
	if len(seen) < 900 {
		t.Fatalf("only %d distinct tokens of 1000", len(seen))
	}
}

func TestConversationStartsAndTurns(t *testing.T) {
	p := conversationParams()
	p.Duration, p.ThinkTime, p.MaxContextTokens = 1000*time.Second, time.Millisecond, 1<<30
	run := play(newConversations(t, p, 7), 0)
	convs := 0
	for ref := range run.req {
		if ref.turn == 1 {
			convs++
		}
	}
	// Poisson at 2/s for 1000 s: 2000 ± 45 conversations.
	if convs < 1800 || convs > 2200 {
		t.Fatalf("%d conversations started", convs)
	}
	// Geometric with mean 4 (standard error about 0.08 over 2000).
	if mean := float64(len(run.req)) / float64(convs); mean < 3.6 || mean > 4.4 {
		t.Fatalf("%.2f turns per conversation, want about 4", mean)
	}
}

func TestConversationsRejectBadParameters(t *testing.T) {
	for name, change := range map[string]func(*ConversationParams){
		"first turn over the limit": func(p *ConversationParams) { p.MaxContextTokens = 600 },
		"token range":               func(p *ConversationParams) { p.TokenMin, p.TokenMax = 10, 5 },
		"context range":             func(p *ConversationParams) { p.ContextTokensMin = 700 },
		"no rate":                   func(p *ConversationParams) { p.Rate = 0 },
	} {
		p := conversationParams()
		change(&p)
		if _, err := NewConversations(p, rand.New(rand.NewPCG(1, 1))); err == nil {
			t.Errorf("%s: accepted %+v", name, p)
		}
	}
}

func TestConversationFollowUpsEndWithTheConversation(t *testing.T) {
	p := conversationParams()
	p.MeanTurns = 1
	c := newConversations(t, p, 8)
	for r, ok := c.Next(); ok; r, ok = c.Next() {
		if _, more := c.FollowUp(r.ID, r.Arrival); more {
			t.Fatal("single-turn conversation produced a follow-up")
		}
	}
	if _, ok := c.FollowUp(999999, 0); ok {
		t.Fatal("unknown request produced a follow-up")
	}
}
