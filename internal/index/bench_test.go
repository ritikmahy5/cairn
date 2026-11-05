package index

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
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

// BenchmarkBatchAmongStreams measures what one batch costs a replica that
// holds a stream for each of many workers, as a shard does for every worker
// of the fleet: applying a 16-put batch on one stream, then the NextTick
// the live loop asks for before every message and a Tick, which runs
// whenever a deadline such as a tombstone's expiry passes. Streams without
// gaps should cost nothing here, so the time per batch should not grow
// with the number of streams.
func BenchmarkBatchAmongStreams(b *testing.B) {
	for _, workers := range []int{256, 4096} {
		b.Run(fmt.Sprintf("streams=%d", workers), func(b *testing.B) {
			r := rand.New(rand.NewPCG(3, 3))
			rep := NewReplica(testConfig())
			// Each worker writes its own keys, and the index holds the same
			// number of keys whatever the number of workers, so only the
			// streams vary.
			perWorker := (1 << 20) / workers
			chain := randomChain(r, workers*perWorker)
			next := make([]uint64, workers) // last sequence number (and op version) per worker
			batch := func(w int) {
				ms := make([]sm.Mutation, 16)
				for j := range ms {
					ms[j] = put(chain[w*perWorker+(int(next[w])+j)%perWorker], next[w]+uint64(j)+1)
				}
				rep.Handle(0, "agent", &sm.MutationBatch{Stream: streamOf(sm.WorkerID(w), 1), FirstSeq: next[w] + 1, Mutations: ms})
				next[w] += uint64(len(ms))
			}
			for w := range workers {
				batch(w)
			}
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				batch(i % workers)
				rep.NextTick()
				rep.Tick(0)
				i++
			}
		})
	}
}

// holderCounts are the numbers of workers the shared-key benchmarks run
// with: as many as a fleet whose workers all hold one popular prefix.
var holderCounts = []int{256, 1024, 4096}

// chainHolders returns a replica in which each of n workers holds the first
// depths[w] keys (1 to 16, seeded) of chains[w], a 16-key chain. If shared,
// every worker holds the same chain, so its keys have up to n entries each;
// otherwise each worker has a chain of its own and every key one entry.
func chainHolders(n int, shared bool) (rep *Replica, chains [][]keys.BlockKey, depths []int) {
	r := rand.New(rand.NewPCG(4, 4))
	rep = NewReplica(testConfig())
	chains, depths = make([][]keys.BlockKey, n), make([]int, n)
	for w := range n {
		if w == 0 || !shared {
			chains[w] = randomChain(r, 16)
		} else {
			chains[w] = chains[0]
		}
		depths[w] = 1 + r.IntN(16)
		ms := make([]sm.Mutation, depths[w])
		for i := range ms {
			ms[i] = put(chains[w][i], uint64(i)+1)
		}
		rep.Handle(0, "agent", &sm.MutationBatch{Stream: streamOf(sm.WorkerID(w), 1), FirstSeq: 1, Mutations: ms})
	}
	return rep, chains, depths
}

// wantMatches is what LongestPrefix(chains[w]) returns for chainHolders.
func wantMatches(chains [][]keys.BlockKey, depths []int, w int, shared bool) []sm.WorkerMatch {
	if !shared {
		return []sm.WorkerMatch{{Worker: sm.WorkerID(w), WorkerEpoch: 1, Matched: uint32(depths[w])}}
	}
	want := make([]sm.WorkerMatch, len(chains))
	for v := range want {
		want[v] = sm.WorkerMatch{Worker: sm.WorkerID(v), WorkerEpoch: 1, Matched: uint32(depths[v])}
	}
	return want
}

// keyHolders returns a replica in which each of n workers holds one key,
// keyOf[w]: the same key for all of them if shared, a key of its own
// otherwise. churn(w) has worker w delete its key and put it back in one
// batch, so between calls every worker still holds its key.
func keyHolders(n int, shared bool) (rep *Replica, keyOf []keys.BlockKey, churn func(w int)) {
	r := rand.New(rand.NewPCG(5, 5))
	rep = NewReplica(testConfig())
	keyOf = make([]keys.BlockKey, n)
	next := make([]uint64, n) // last sequence number (and op version) per worker
	for w := range n {
		if w == 0 || !shared {
			keyOf[w] = randomChain(r, 1)[0]
		} else {
			keyOf[w] = keyOf[0]
		}
		rep.Handle(0, "agent", &sm.MutationBatch{Stream: streamOf(sm.WorkerID(w), 1), FirstSeq: 1,
			Mutations: []sm.Mutation{put(keyOf[w], 1)}})
		next[w] = 1
	}
	ms := make([]sm.Mutation, 2)
	churn = func(w int) {
		ms[0], ms[1] = del(keyOf[w], next[w]+1), put(keyOf[w], next[w]+2)
		rep.Handle(0, "agent", &sm.MutationBatch{Stream: streamOf(sm.WorkerID(w), 1), FirstSeq: next[w] + 1, Mutations: ms})
		next[w] += 2
	}
	return rep, keyOf, churn
}

func keysName(shared bool) string {
	if shared {
		return "keys=shared"
	}
	return "keys=unique"
}

// BenchmarkLongestPrefixSharedChain measures a 16-key lookup when n workers
// hold the chain to varied depths, against the same number of workers and
// entries spread over a chain per worker (keys=unique), where each lookup
// matches one worker.
func BenchmarkLongestPrefixSharedChain(b *testing.B) {
	for _, shared := range []bool{true, false} {
		b.Run(keysName(shared), func(b *testing.B) {
			for _, n := range holderCounts {
				b.Run(fmt.Sprintf("workers=%d", n), func(b *testing.B) {
					rep, chains, depths := chainHolders(n, shared)
					for _, w := range []int{0, n - 1} {
						if got, want := rep.LongestPrefix(chains[w]), wantMatches(chains, depths, w, shared); !slices.Equal(got, want) {
							b.Fatalf("setup: chain of worker %d matches %d workers, want %d", w, len(got), len(want))
						}
					}
					b.ReportAllocs()
					i := 0
					for b.Loop() {
						rep.LongestPrefix(chains[i%n])
						i++
					}
				})
			}
		})
	}
}

// BenchmarkApplySharedKey measures one batch in which a worker deletes a
// key and puts it back, the workers taking turns, when all n workers hold
// that key, against n workers that each hold a key of their own
// (keys=unique).
func BenchmarkApplySharedKey(b *testing.B) {
	for _, shared := range []bool{true, false} {
		b.Run(keysName(shared), func(b *testing.B) {
			for _, n := range holderCounts {
				b.Run(fmt.Sprintf("workers=%d", n), func(b *testing.B) {
					rep, _, churn := keyHolders(n, shared)
					before := rep.Stats().Applied
					b.ReportAllocs()
					i := 0
					for b.Loop() {
						churn(i % n)
						// No tombstone expires at time 0, so they would pile
						// up, one per batch; appending one is still measured.
						rep.tombstones = rep.tombstones[:0]
						i++
					}
					if got, want := rep.Stats().Applied-before, 2*uint64(i); got != want {
						b.Fatalf("applied %d mutations, want %d", got, want)
					}
				})
			}
		})
	}
}

// TestHolderFixtures checks, on a few workers, that the shared-key
// benchmarks measure what they claim.
func TestHolderFixtures(t *testing.T) {
	for _, shared := range []bool{true, false} {
		rep, chains, depths := chainHolders(3, shared)
		for w := range 3 {
			if got, want := rep.LongestPrefix(chains[w]), wantMatches(chains, depths, w, shared); !slices.Equal(got, want) {
				t.Errorf("%s: chain of worker %d: got %v, want %v", keysName(shared), w, got, want)
			}
		}

		rep, keyOf, churn := keyHolders(3, shared)
		before := rep.Stats().Applied
		for w := range 3 {
			churn(w)
		}
		if got := rep.Stats().Applied - before; got != 6 {
			t.Errorf("%s: three churns applied %d mutations, want 6", keysName(shared), got)
		}
		for w := range 3 {
			holders := 1
			if shared {
				holders = 3
			}
			if got := rep.LongestPrefix(keyOf[w : w+1]); len(got) != holders {
				t.Errorf("%s: key of worker %d is held by %v, want %d workers", keysName(shared), w, got, holders)
			}
		}
	}
}
