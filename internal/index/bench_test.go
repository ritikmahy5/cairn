package index

import (
	"encoding/binary"
	"math/rand/v2"
	"testing"

	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

func randomChain(r *rand.Rand, n int) []keys.BlockKey {
	c := make([]keys.BlockKey, n)
	for i := range c {
		binary.LittleEndian.PutUint64(c[i][:8], r.Uint64())
		binary.LittleEndian.PutUint64(c[i][8:], r.Uint64())
	}
	return c
}

// BenchmarkApply measures applying one batch of 256 puts to a fresh part of
// the key space.
func BenchmarkApply(b *testing.B) {
	r := rand.New(rand.NewPCG(1, 1))
	rep := NewReplica(testConfig())
	id := streamOf(1, 1)
	chain := randomChain(r, 1<<20)
	ms := make([]sm.Mutation, 256)
	seq, version := uint64(1), uint64(1)
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		for j := range ms {
			ms[j] = put(chain[(i*256+j)%len(chain)], version)
			version++
		}
		rep.Handle(0, "agent", &sm.MutationBatch{Stream: id, FirstSeq: seq, Mutations: ms})
		seq += uint64(len(ms))
		i++
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(ms)), "ns/mutation")
}

// BenchmarkLongestPrefix measures a 16-key lookup against chains held by 8
// workers to random depths.
func BenchmarkLongestPrefix(b *testing.B) {
	r := rand.New(rand.NewPCG(2, 2))
	rep := NewReplica(testConfig())
	chains := make([][]keys.BlockKey, 1000)
	next := make([]uint64, 8) // next sequence number (and op version) per worker
	for c := range chains {
		chains[c] = randomChain(r, 16)
		for w := range sm.WorkerID(8) {
			depth := 1 + r.IntN(16)
			ms := make([]sm.Mutation, depth)
			for i := range ms {
				ms[i] = put(chains[c][i], next[w]+uint64(i)+1)
			}
			rep.Handle(0, "agent", &sm.MutationBatch{Stream: streamOf(w, 1), FirstSeq: next[w] + 1, Mutations: ms})
			next[w] += uint64(depth)
		}
	}
	if m := rep.LongestPrefix(chains[0]); len(m) != 8 {
		b.Fatalf("setup: %d workers match the first chain, want 8", len(m))
	}
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		rep.LongestPrefix(chains[i%len(chains)])
		i++
	}
}
