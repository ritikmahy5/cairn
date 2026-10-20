package digest

import (
	"slices"
	"testing"

	"github.com/ritikmahy5/cairn/internal/keys"
)

func chain(n int) []keys.BlockKey {
	toks := make([]uint32, 4*n)
	for i := range toks {
		toks[i] = uint32(i)
	}
	return keys.DeriveChain(keys.Namespace{ModelID: "d", BlockSize: 4}.ID(), 4, toks)
}

func TestDigestIsOrderIndependentAndExact(t *testing.T) {
	ks := chain(500)
	var a, b Digest
	for i, k := range ks {
		a.Add(k, uint8(i%3))
	}
	for i := len(ks) - 1; i >= 0; i-- {
		b.Add(ks[i], uint8(i%3))
	}
	if a != b {
		t.Fatal("the same set added in another order has another digest")
	}
	// Removing everything returns to the empty digest.
	for i, k := range ks {
		a.Remove(k, uint8(i%3))
	}
	if a != (Digest{}) {
		t.Fatal("removing every pair did not empty the digest")
	}
}

func TestMismatchedNamesExactlyTheBucketsThatDiffer(t *testing.T) {
	ks := chain(300)
	var a, b Digest
	for _, k := range ks {
		a.Add(k, 0)
		b.Add(k, 0)
	}
	b.Remove(ks[7], 0) // missing on one side
	b.Add(ks[9], 1)    // tier changed...
	b.Remove(ks[9], 0) // ...on one side
	want := []uint32{uint32(Bucket(ks[7])), uint32(Bucket(ks[9]))}
	slices.Sort(want)
	want = slices.Compact(want)
	if got := a.Mismatched(&b); !slices.Equal(got, want) {
		t.Fatalf("mismatched %v, want %v", got, want)
	}
	// A pair counted twice shows, where XOR would hide it.
	var c Digest
	c.Add(ks[1], 0)
	c.Add(ks[1], 0)
	var once Digest
	once.Add(ks[1], 0)
	if c == once || c == (Digest{}) {
		t.Fatal("double counting is invisible")
	}
}

func TestTiersHashDifferently(t *testing.T) {
	k := chain(1)[0]
	if Hash(k, 0) == Hash(k, 1) {
		t.Fatal("tier does not enter the hash")
	}
}
