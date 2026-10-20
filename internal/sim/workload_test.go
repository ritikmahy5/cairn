package sim

import (
	"crypto/sha256"
	"encoding/binary"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

func syntheticParams() SyntheticParams {
	return SyntheticParams{
		Rate: 20, SystemPrompts: 3, SystemPromptTokens: 64, SystemPromptZipf: 1,
		Documents: 5, DocumentTokens: 48, DocumentZipf: 1, DocumentProbability: 0.5,
		MeanTurns: 3, UserTokensMin: 8, UserTokensMax: 32, OutputTokensMin: 4, OutputTokensMax: 16,
		ThinkTime: 2 * time.Second, Duration: 60 * time.Second, BlockSize: 16, Namespace: testNS.ID(),
	}
}

func drain(t *testing.T, s Source) []*Request {
	t.Helper()
	var out []*Request
	for {
		r, ok := s.Next()
		if !ok {
			break
		}
		out = append(out, r)
	}
	if err := s.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func fingerprint(rs []*Request) [32]byte {
	h := sha256.New()
	var b [8]byte
	for _, r := range rs {
		for _, v := range []uint64{r.ID, uint64(r.Arrival), uint64(len(r.Prompt)), uint64(len(r.Output))} {
			binary.LittleEndian.PutUint64(b[:], v)
			h.Write(b[:])
		}
		for _, tok := range append(slices.Clone(r.Prompt), r.Output...) {
			binary.LittleEndian.PutUint32(b[:4], tok)
			h.Write(b[:4])
		}
	}
	var sum [32]byte
	h.Sum(sum[:0])
	return sum
}

func TestSyntheticWorkloadIsDeterministicAndOrdered(t *testing.T) {
	gen := func(seed uint64) []*Request {
		s, err := NewSynthetic(syntheticParams(), rand.New(rand.NewPCG(seed, 0)))
		if err != nil {
			t.Fatal(err)
		}
		return drain(t, s)
	}
	a, b, c := gen(1), gen(1), gen(2)
	if fingerprint(a) != fingerprint(b) {
		t.Fatal("same seed gave different workloads")
	}
	if fingerprint(a) == fingerprint(c) {
		t.Fatal("different seeds gave the same workload")
	}
	for i, r := range a {
		if i > 0 && r.Arrival < a[i-1].Arrival {
			t.Fatalf("request %d arrives before request %d", i, i-1)
		}
		if r.Arrival > sm.Time(60*time.Second) {
			t.Fatalf("request after the duration: %v", r.Arrival)
		}
		if r.ID != uint64(i+1) || !slices.Equal(r.Keys, keys.DeriveChain(testNS.ID(), 16, r.Prompt)) {
			t.Fatalf("request %d: id %d or keys wrong", i, r.ID)
		}
	}
}

// drainConversations collects every turn, answering each request one
// second after it arrives so its follow-up can be generated.
func drainConversations(t *testing.T, s *Synthetic) []*Request {
	t.Helper()
	var out []*Request
	queue := drain(t, s)
	for len(queue) > 0 {
		r := queue[0]
		queue = queue[1:]
		out = append(out, r)
		if next, ok := s.FollowUp(r.ID, r.Arrival.Add(time.Second)); ok {
			if next.Arrival < r.Arrival.Add(time.Second) {
				t.Fatalf("follow-up of %d arrives at %v, before its predecessor was answered", r.ID, next.Arrival)
			}
			queue = append(queue, next)
		}
	}
	return out
}

func TestSyntheticTurnsExtendTheConversation(t *testing.T) {
	s, _ := NewSynthetic(syntheticParams(), rand.New(rand.NewPCG(3, 0)))
	rs := drainConversations(t, s)
	followUps := 0
	for i, r := range rs {
		history := append(slices.Clone(r.Prompt), r.Output...)
		for _, later := range rs[i+1:] {
			if len(later.Prompt) > len(history) && slices.Equal(later.Prompt[:len(history)], history) {
				followUps++
				break
			}
		}
	}
	// Mean three turns per conversation: about two of every three requests
	// have a follow-up (a little fewer, since late turns fall past the
	// workload's end).
	if frac := float64(followUps) / float64(len(rs)); frac < 0.5 || frac > 0.8 {
		t.Fatalf("%d of %d requests have a follow-up turn", followUps, len(rs))
	}
	// Every prompt starts with one of the three system prompts.
	starts := map[uint32]bool{}
	for _, r := range rs {
		starts[r.Prompt[0]] = true
	}
	if len(starts) > 3 {
		t.Fatalf("%d distinct prompt starts, want at most 3", len(starts))
	}
}

func TestSyntheticArrivalRates(t *testing.T) {
	p := syntheticParams()
	p.MeanTurns, p.Duration = 1, 500*time.Second
	s, _ := NewSynthetic(p, rand.New(rand.NewPCG(4, 0)))
	if n := len(drain(t, s)); n < 9500 || n > 10500 {
		t.Fatalf("Poisson at 20/s for 500 s gave %d conversations", n)
	}
	p.MMPP, p.HighRate, p.MeanLow, p.MeanHigh = true, 100, 10*time.Second, 10*time.Second
	s, _ = NewSynthetic(p, rand.New(rand.NewPCG(4, 0)))
	// Half the time at 20/s and half at 100/s: about 60/s on average.
	if n := len(drain(t, s)); n < 24000 || n > 36000 {
		t.Fatalf("MMPP gave %d conversations in 500 s", n)
	}
}

func TestSyntheticRejectsBadParameters(t *testing.T) {
	p := syntheticParams()
	p.UserTokensMax = 1
	if _, err := NewSynthetic(p, rand.New(rand.NewPCG(1, 1))); err == nil {
		t.Fatal("accepted user_tokens_max < user_tokens_min")
	}
}

func openMooncake(t *testing.T, data string, scale float64, d time.Duration) *Mooncake {
	t.Helper()
	return NewMooncake(strings.NewReader(data), scale, d, 16, testNS.ID())
}

func TestMooncakeExpandsHashIDsIntoSharedTokens(t *testing.T) {
	data, err := os.ReadFile("../../testdata/synthetic_mooncake_small.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	m := openMooncake(t, string(data), 2, time.Hour)
	rs := drain(t, m)
	if len(rs) != 4 || m.Stats().Records != 4 || m.Stats().PrefixViolations != 0 {
		t.Fatalf("%d requests, stats %+v", len(rs), m.Stats())
	}
	if rs[2].Arrival != sm.Time(14*time.Millisecond) {
		t.Fatalf("time scale not applied: %v", rs[2].Arrival)
	}
	// Identical records have identical prompts, including the partial last
	// block, and different outputs.
	if !slices.Equal(rs[0].Prompt, rs[1].Prompt) || slices.Equal(rs[0].Output, rs[1].Output[:10]) {
		t.Fatal("identical hash_ids did not give identical prompts, or outputs were shared")
	}
	// Records 0 and 2 share exactly their first id: 512 tokens.
	shared := 0
	for shared < len(rs[2].Prompt) && rs[0].Prompt[shared] == rs[2].Prompt[shared] {
		shared++
	}
	if shared != 512 || len(rs[2].Prompt) != 600 {
		t.Fatalf("records sharing one id share %d tokens (prompt %d)", shared, len(rs[2].Prompt))
	}
	// The last id contributes the leading tokens of its 512-token content.
	full := appendTokens(nil, 512, "cairn/mooncake/tokens/v1", 3)
	if !slices.Equal(rs[0].Prompt[1024:], full[:76]) {
		t.Fatal("partial last block is not the prefix of the id's content")
	}
	if len(rs[3].Output) != 0 || !slices.Equal(rs[0].Keys, keys.DeriveChain(testNS.ID(), 16, rs[0].Prompt)) {
		t.Fatal("output or keys wrong")
	}
}

func TestMooncakeStopsAtTheDuration(t *testing.T) {
	data, _ := os.ReadFile("../../testdata/synthetic_mooncake_small.jsonl")
	if rs := drain(t, openMooncake(t, string(data), 1, 6*time.Millisecond)); len(rs) != 2 {
		t.Fatalf("%d requests within 6 ms, want 2", len(rs))
	}
}

func TestMooncakeRejectsMalformedRecords(t *testing.T) {
	for name, line := range map[string]string{
		"unknown field": `{"timestamp": 0, "input_length": 10, "output_length": 1, "hash_ids": [1], "extra": 1}`,
		"missing field": `{"timestamp": 0, "input_length": 10, "hash_ids": [1]}`,
		"id count":      `{"timestamp": 0, "input_length": 600, "output_length": 1, "hash_ids": [1]}`,
		"float":         `{"timestamp": 0.5, "input_length": 10, "output_length": 1, "hash_ids": [1]}`,
	} {
		m := openMooncake(t, `{"timestamp": 0, "input_length": 10, "output_length": 1, "hash_ids": [9]}`+"\n"+line+"\n", 1, time.Hour)
		m.Next()
		if _, ok := m.Next(); ok || m.Err() == nil || !strings.Contains(m.Err().Error(), "line 2") {
			t.Errorf("%s: err %v", name, m.Err())
		}
	}
	m := openMooncake(t, `{"timestamp": 5, "input_length": 10, "output_length": 1, "hash_ids": [1]}`+"\n"+
		`{"timestamp": 4, "input_length": 10, "output_length": 1, "hash_ids": [2]}`+"\n", 1, time.Hour)
	drainUntilError(m)
	if m.Err() == nil || !strings.Contains(m.Err().Error(), "goes back") {
		t.Errorf("decreasing timestamp: err %v", m.Err())
	}
}

func drainUntilError(s Source) {
	for {
		if _, ok := s.Next(); !ok {
			return
		}
	}
}

func TestMooncakeCountsPrefixViolations(t *testing.T) {
	m := openMooncake(t, `{"timestamp": 0, "input_length": 1024, "output_length": 1, "hash_ids": [1, 2]}`+"\n"+
		`{"timestamp": 1, "input_length": 1024, "output_length": 1, "hash_ids": [3, 2]}`+"\n", 1, time.Hour)
	drain(t, m)
	if m.Stats().PrefixViolations != 1 {
		t.Fatalf("stats %+v, want one violation (id 2 after a different predecessor)", m.Stats())
	}
}

// TestRealMooncakeTrace runs only where scripts/fetch_traces.sh has
// downloaded the trace.
func TestRealMooncakeTrace(t *testing.T) {
	f, err := os.Open("../../traces/mooncake/conversation_trace.jsonl")
	if err != nil {
		t.Skip("trace not downloaded; run scripts/fetch_traces.sh")
	}
	defer func() { _ = f.Close() }()
	m := NewMooncake(f, 1, 10*time.Hour, 16, testNS.ID())
	n := 0
	for {
		if _, ok := m.Next(); !ok {
			break
		}
		n++
	}
	if m.Err() != nil || n != 12031 || m.Stats().PrefixViolations != 0 {
		t.Fatalf("read %d records, err %v, stats %+v", n, m.Err(), m.Stats())
	}
}

func TestFollowUpsExistOnlyForContinuingConversations(t *testing.T) {
	p := syntheticParams()
	p.MeanTurns = 1
	s, _ := NewSynthetic(p, rand.New(rand.NewPCG(5, 0)))
	for _, r := range drain(t, s) {
		if _, ok := s.FollowUp(r.ID, r.Arrival); ok {
			t.Fatal("single-turn conversation produced a follow-up")
		}
	}
	if _, ok := s.FollowUp(999999, 0); ok {
		t.Fatal("unknown request produced a follow-up")
	}
}
