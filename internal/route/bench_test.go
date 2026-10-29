package route

import (
	"fmt"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// BenchmarkScore256 measures one scoring decision over 256 workers.
func BenchmarkScore256(b *testing.B) {
	cands := make([]Candidate, 256)
	for i := range cands {
		cands[i] = Candidate{Worker: sm.WorkerID(i + 1), Matched: i % 17, Outstanding: int64(i % 9), QueuedTokens: int64(i * 37 % 1000)}
	}
	p := Score{Alpha: 1, Beta: 1, Epsilon: 0.25}
	b.ReportAllocs()
	for b.Loop() {
		p.Choose(Ask{InputTokens: 6000, BlockSize: 16, PrefixTie: 42, RequestTie: 7}, cands)
	}
}

// BenchmarkSubmitFullReplica measures routing a 4,096-token prompt with a
// local full replica: key derivation, lookup and scoring over 256 workers.
func BenchmarkSubmitFullReplica(b *testing.B) {
	r := New(Config{Namespace: ns, Workers: workers(256), Source: SourceFullReplica,
		Policy:  Score{Alpha: 1, Beta: 1, Epsilon: 0.25},
		Replica: index.Config{ReorderWindow: 4, ReplayRetry: time.Millisecond, TombstoneGrace: time.Second, MapEpoch: 1}})
	prompt := toks(0, 4096)
	b.ReportAllocs()
	id := uint64(0)
	for b.Loop() {
		id++
		r.Submit(0, Request{ID: id, Tokens: prompt})
	}
}

// BenchmarkIndexRouterUnderLoad drives one router as a live deployment
// does: requests of a 6,000-token prompt (24 segments of 16 blocks) arrive
// 931 µs apart (about 1,070 a second), every lookup is answered by a
// replica after the given delay with a full match, so each request walks
// all its segments 4 at a time, and after every message the router is asked
// for its next deadline and ticked when one has passed, as the live loop
// does. One operation is one request.
func BenchmarkIndexRouterUnderLoad(b *testing.B) {
	for _, delay := range []time.Duration{2 * time.Millisecond, 20 * time.Millisecond} {
		b.Run("answer_after="+delay.String(), func(b *testing.B) {
			m, err := shardmap.Uniform(1, 8, 2, 64, func(s, r int) sm.NodeID { return sm.NodeID(fmt.Sprintf("replica-%d-%d", s, r)) })
			if err != nil {
				b.Fatal(err)
			}
			const bsz = 16
			nsp := keys.Namespace{ModelID: "bench", BlockSize: bsz}
			r := New(Config{Namespace: nsp, Workers: workers(256), Source: SourceIndex, Policy: Score{Alpha: 1, Beta: 1, Epsilon: 0.25},
				SegmentLen: 16, Parallelism: 4, Timeout: 50 * time.Millisecond, HedgeQuantile: 0.95, Map: m})
			prompt := toks(0, 6000)
			type pendingAnswer struct {
				at sm.Time
				to sm.NodeID
				l  *sm.LookupRequest
			}
			var queue []pendingAnswer // answers in the order they are due (one fixed delay)
			now := sm.Time(0)
			deliver := func(envs []sm.Envelope) {
				for _, e := range envs {
					l := e.Msg.(*sm.LookupRequest)
					queue = append(queue, pendingAnswer{at: now.Add(delay), to: e.To, l: l})
				}
				r.NextTick()
			}
			step := sm.Time(931 * time.Microsecond)
			id := uint64(0)
			b.ReportAllocs()
			for b.Loop() {
				id++
				until := now + step
				// Everything due before the next arrival: answers and ticks.
				for {
					next, ok := r.NextTick()
					if len(queue) > 0 && queue[0].at < until && (!ok || queue[0].at <= next) {
						a := queue[0]
						queue = queue[1:]
						now = max(now, a.at)
						_, envs := r.Handle(now, a.to, &sm.LookupResponse{ID: a.l.ID, ServedMapEpoch: 1,
							Matches: []sm.WorkerMatch{{Worker: 1, Matched: uint32(len(a.l.Keys))}}})
						deliver(envs)
						continue
					}
					if ok && next < until {
						now = max(now, next)
						_, envs := r.Tick(now)
						deliver(envs)
						continue
					}
					break
				}
				now = until
				_, envs := r.Submit(now, Request{ID: id, Tokens: prompt})
				deliver(envs)
			}
		})
	}
}
