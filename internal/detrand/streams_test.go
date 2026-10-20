package detrand

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"math"
	"math/rand/v2"
	"runtime"
	"testing"
	"time"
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

// Recorded runs are only reproducible if a seeded stream yields the same
// values on every toolchain and architecture we run on, and the standard
// library promises neither. This pins a hash of a million draws from each
// method the simulator may use. NormFloat64 and ExpFloat64 are deliberately
// absent: their slow paths call math.Exp and math.Log, and their output
// differs between arm64 and amd64. If this test fails after a toolchain
// upgrade or on a new platform, seeds recorded elsewhere do not reproduce
// there.
func TestStreamOutputsArePinned(t *testing.T) {
	// Recorded with go1.27.3; identical on darwin/arm64 and darwin/amd64.
	for _, pin := range []struct{ method, wantHash string }{
		{"Uint64", "a1abf00834c86420191a19957a88add8"},
		{"IntN", "1693deb2af1b522a0657e1e0e73bdf86"},
		{"Int64N", "29d377502bb0395ccd56bdfc7d04ceef"},
		{"Float64", "2bf053292e381d543d9f4c9225ec434b"},
	} {
		method, wantHash := pin.method, pin.wantHash
		r := NewStreams(1234).Stream(StreamNetwork)
		h := sha256.New()
		var b [8]byte
		for range 1_000_000 {
			var v uint64
			switch method {
			case "Uint64":
				v = r.Uint64()
			case "IntN":
				v = uint64(r.IntN(1_000_003))
			case "Int64N":
				v = uint64(r.Int64N(int64(450 * time.Microsecond)))
			case "Float64":
				v = math.Float64bits(r.Float64())
			}
			binary.LittleEndian.PutUint64(b[:], v)
			h.Write(b[:])
		}
		if got := hex.EncodeToString(h.Sum(nil)[:16]); got != wantHash {
			t.Errorf("%s: hash of 10^6 seeded draws is %s, want %s; this toolchain or architecture "+
				"(%s/%s) does not reproduce recorded seeds", method, got, wantHash, runtime.GOOS, runtime.GOARCH)
		}
	}
}
