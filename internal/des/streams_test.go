package des

import (
	"math/rand/v2"
	"testing"
)

func draw(r *rand.Rand, n int) []uint64 {
	out := make([]uint64, n)
	for i := range out {
		out[i] = r.Uint64()
	}
	return out
}

func equal(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestStreamIsReproducibleFromSeedAndName(t *testing.T) {
	a := draw(NewStreams(42).Stream(StreamNetwork), 16)
	b := draw(NewStreams(42).Stream(StreamNetwork), 16)
	if !equal(a, b) {
		t.Fatal("same seed and name produced different sequences")
	}
	s := NewStreams(42)
	first, again := s.Stream(StreamNetwork), s.Stream(StreamNetwork)
	if first != again {
		t.Fatal("repeated Stream calls returned different generators")
	}
}

// Consuming one stream, or creating streams in a different order, must not
// change what another stream produces.
func TestStreamsAreIndependentOfEachOther(t *testing.T) {
	alone := NewStreams(7)
	want := draw(alone.Stream(StreamWorkload), 8)

	busy := NewStreams(7)
	draw(busy.Stream(StreamNetwork), 1000)
	draw(busy.Stream(StreamFaults), 3)
	if got := draw(busy.Stream(StreamWorkload), 8); !equal(got, want) {
		t.Fatal("drawing from other streams changed the workload stream")
	}
}

func TestStreamsDifferBySeedAndByName(t *testing.T) {
	seen := map[uint64]string{}
	for _, seed := range []uint64{0, 1, 2} {
		s := NewStreams(seed)
		for _, name := range []string{StreamNetwork, StreamWorkload, StreamFaults, StreamCost} {
			first := s.Stream(name).Uint64()
			id := name + "/" + string(rune('0'+seed))
			if other, dup := seen[first]; dup {
				t.Fatalf("streams %s and %s start with the same value", id, other)
			}
			seen[first] = id
		}
	}
}

// The standard library does not promise that math/rand/v2's derived methods
// (IntN, Float64, ...) return the same values in every Go release. Recorded
// runs are only reproducible if they do, so pin a few outputs: if a toolchain
// upgrade changes them, this fails and old seeds must be treated as
// non-reproducible under the new toolchain.
func TestStreamOutputsArePinned(t *testing.T) {
	r := NewStreams(1234).Stream(StreamNetwork)
	got := []uint64{r.Uint64(), r.Uint64(), uint64(r.IntN(1_000_000)), uint64(r.Int64N(1 << 40)),
		uint64(r.Float64() * (1 << 53)), uint64(int64(r.NormFloat64() * (1 << 40)))}
	// Recorded with go1.27.3; identical on arm64 and amd64.
	want := []uint64{8341210765203162127, 9032440951003515467, 167217, 333219093186, 7286653039842621, 796054612570}
	if !equal(got, want) {
		t.Fatalf("seeded stream outputs changed: got %v, want %v; the Go toolchain's math/rand/v2 "+
			"behaviour differs from the one these seeds were recorded with", got, want)
	}
}
