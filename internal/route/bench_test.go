package route

import (
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/index"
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
