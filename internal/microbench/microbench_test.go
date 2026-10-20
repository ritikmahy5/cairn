package microbench

import (
	"crypto/sha256"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/ritikmahy5/cairn/internal/keys"
)

// Both layouts must behave identically, or the benchmark compares different
// things.
func TestLayoutsAgreeOnRandomHistories(t *testing.T) {
	r := rand.New(rand.NewPCG(9, 9))
	ks := randomKeys(r, 50)
	slice, inline := newSliceLayout(), newInlineLayout()
	for range 20_000 {
		k := ks[r.IntN(len(ks))]
		worker, epoch, version := uint32(r.IntN(6)), uint32(1+r.IntN(2)), uint64(r.IntN(1000))
		live, tier := r.IntN(3) != 0, uint8(r.IntN(2))
		slice.apply(k, worker, epoch, version, tier, live)
		inline.apply(k, worker, epoch, version, tier, live)
	}
	for _, k := range ks {
		var a, b []entry
		slice.each(k, func(e *entry) { a = append(a, *e) })
		inline.each(k, func(e *entry) { b = append(b, *e) })
		sortEntries(a)
		sortEntries(b)
		if !slices.Equal(a, b) {
			t.Fatalf("layouts disagree for key %s:\n slice  %v\n inline %v", k, a, b)
		}
	}
	for g := 1; g <= 50; g += 7 {
		ma := slice.longestPrefix(ks[:g], nil)
		mb := inline.longestPrefix(ks[:g], nil)
		sortMatches(ma)
		sortMatches(mb)
		if !slices.Equal(ma, mb) {
			t.Fatalf("lookup of %d keys disagrees: %v vs %v", g, ma, mb)
		}
	}
}

func TestApplyIsLastWriterWinsPerWorker(t *testing.T) {
	for _, name := range []string{"slice", "inline"} {
		l := newLayout(name)
		k := keys.BlockKey{1}
		l.apply(k, 7, 1, 10, 0, true)
		l.apply(k, 7, 1, 5, 0, false) // older: ignored
		l.apply(k, 7, 1, 10, 0, false)
		var got []entry
		l.each(k, func(e *entry) { got = append(got, *e) })
		if len(got) != 1 || !got[0].live || got[0].opVersion != 10 {
			t.Fatalf("%s: got %v, want one live entry at version 10", name, got)
		}
		l.apply(k, 7, 2, 1, 1, false) // newer epoch wins despite lower op version
		got = got[:0]
		l.each(k, func(e *entry) { got = append(got, *e) })
		if got[0].live || got[0].epoch != 2 {
			t.Fatalf("%s: newer epoch did not win: %v", name, got)
		}
	}
}

func TestLongestPrefixCountsContiguousLiveKeys(t *testing.T) {
	ks := randomKeys(rand.New(rand.NewPCG(1, 1)), 5)
	for _, name := range []string{"slice", "inline"} {
		l := newLayout(name)
		for i, k := range ks {
			l.apply(k, 1, 1, uint64(i+1), 0, true) // worker 1 has all five
			if i < 3 {
				l.apply(k, 2, 1, uint64(i+1), 0, true) // worker 2 has three
			}
		}
		l.apply(ks[1], 3, 1, 1, 0, true)   // worker 3 lacks the first key: no match
		l.apply(ks[2], 1, 1, 99, 0, false) // worker 1 lost key 2
		got := l.longestPrefix(ks, nil)
		sortMatches(got)
		if want := []match{{1, 2}, {2, 3}}; !slices.Equal(got, want) {
			t.Fatalf("%s: got %v, want %v", name, got, want)
		}
	}
}

// The BLAKE3 candidate uses exactly the layout of keys.DeriveChain: with
// SHA-256 plugged in it reproduces it.
func TestDerivationCandidateUsesTheSameLayout(t *testing.T) {
	r := rand.New(rand.NewPCG(2, 2))
	tokens := make([]uint32, 160)
	for i := range tokens {
		tokens[i] = r.Uint32()
	}
	ns := keys.Namespace{ModelID: "bench", BlockSize: 16}.ID()
	if got, want := deriveChainWith(sha256.Sum256, ns, 16, tokens), keys.DeriveChain(ns, 16, tokens); !slices.Equal(got, want) {
		t.Fatal("deriveChainWith(sha256) differs from keys.DeriveChain")
	}
}

func TestWorkersMixMatchesPercentages(t *testing.T) {
	p := DefaultParams()
	counts := map[int]int{}
	for i := range 1000 {
		counts[workersFor(p.WorkersPerKey, i, 1000)]++
	}
	if counts[1] != 800 || counts[2] != 150 || counts[4] != 40 || counts[16] != 10 {
		t.Fatalf("mix %v", counts)
	}
}

func sortEntries(es []entry) {
	slices.SortFunc(es, func(a, b entry) int { return int(a.worker) - int(b.worker) })
}

func sortMatches(ms []match) {
	slices.SortFunc(ms, func(a, b match) int { return int(a.worker) - int(b.worker) })
}

// BenchmarkSuite runs the same suite as `cairn-sim microbench`, with a
// smaller memory load so `make bench` stays quick.
// Lookups must not allocate once the output slice has room, or the
// benchmark measures the allocator rather than the layout.
func TestLookupsDoNotAllocate(t *testing.T) {
	ks := randomKeys(rand.New(rand.NewPCG(3, 3)), 64)
	for _, name := range []string{"slice", "inline"} {
		l := newLayout(name)
		for i, k := range ks {
			for w := range 8 {
				l.apply(k, uint32(w), 1, uint64(i+1), 0, true)
			}
		}
		out := make([]match, 0, 64)
		if allocs := testing.AllocsPerRun(100, func() { out = l.longestPrefix(ks, out) }); allocs != 0 {
			t.Errorf("%s: lookup allocates %.0f times", name, allocs)
		}
	}
}

func BenchmarkSuite(b *testing.B) {
	p := DefaultParams()
	p.MemoryKeys = 100_000
	for _, bm := range Suite(p) {
		b.Run(bm.Name, bm.F)
	}
}
