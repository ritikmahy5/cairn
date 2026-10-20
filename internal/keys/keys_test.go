package keys

import (
	"bytes"
	"strings"
	"testing"
)

func testNamespace() Namespace {
	return Namespace{ModelID: "sim-8b", ModelRevision: "v0", KVLayout: "bf16", BlockSize: 16}
}

// tokens returns n distinct, deterministic token IDs starting at start.
func tokens(start, n int) []uint32 {
	out := make([]uint32, n)
	for i := range out {
		out[i] = uint32(start+i) * 2654435761 // spread values over the full uint32 range
	}
	return out
}

func TestDeriveChainMatchesDeriveKey(t *testing.T) {
	ns := testNamespace().ID()
	toks := tokens(0, 5*16)
	chain := DeriveChain(ns, 16, toks)
	if len(chain) != 5 {
		t.Fatalf("got %d keys, want 5", len(chain))
	}
	var parent BlockKey
	for i := range chain {
		want := DeriveKey(ns, parent, toks[i*16:(i+1)*16], nil)
		if chain[i] != want {
			t.Fatalf("block %d: DeriveChain %s, DeriveKey %s", i, chain[i], want)
		}
		parent = want
	}
}

func TestDeriveChainIgnoresTrailingPartialBlock(t *testing.T) {
	ns := testNamespace().ID()
	for _, n := range []int{0, 1, 15} {
		if got := DeriveChain(ns, 16, tokens(0, n)); got != nil {
			t.Errorf("%d tokens: got %d keys, want none", n, len(got))
		}
	}
	full := DeriveChain(ns, 16, tokens(0, 32))
	partial := DeriveChain(ns, 16, tokens(0, 47))
	if len(partial) != 2 || partial[0] != full[0] || partial[1] != full[1] {
		t.Fatalf("47 tokens: got %v, want the 2 keys of the first 32 tokens %v", partial, full)
	}
}

// A key identifies its whole prefix: two sequences share keys exactly up to
// the first block in which they differ, and no key after it.
func TestChainsAgreeExactlyUpToFirstDifferentBlock(t *testing.T) {
	ns := testNamespace().ID()
	base := tokens(0, 8*16)
	baseChain := DeriveChain(ns, 16, base)
	for block := range 8 {
		changed := append([]uint32(nil), base...)
		changed[block*16+7]++
		chain := DeriveChain(ns, 16, changed)
		for i := range chain {
			same := chain[i] == baseChain[i]
			if i < block && !same {
				t.Fatalf("change in block %d altered earlier key %d", block, i)
			}
			if i >= block && same {
				t.Fatalf("change in block %d left key %d unchanged", block, i)
			}
		}
	}
}

func TestNamespaceFieldsSeparateKeySpaces(t *testing.T) {
	base := testNamespace()
	variants := map[string]Namespace{"base": base}
	add := func(name string, mutate func(*Namespace)) {
		n := base
		mutate(&n)
		variants[name] = n
	}
	add("model_id", func(n *Namespace) { n.ModelID = "sim-70b" })
	add("model_revision", func(n *Namespace) { n.ModelRevision = "v1" })
	add("kv_layout", func(n *Namespace) { n.KVLayout = "fp8" })
	add("block_size", func(n *Namespace) { n.BlockSize = 32 })
	add("lora_id", func(n *Namespace) { n.LoRAID = "adapter" })
	add("tenant_salt", func(n *Namespace) { n.TenantSalt = []byte{0} })

	seen := map[NamespaceID]string{}
	toks := tokens(0, 32)
	keysSeen := map[BlockKey]string{}
	for name, n := range variants {
		id := n.ID()
		if other, dup := seen[id]; dup {
			t.Fatalf("namespaces %q and %q share ID %d", name, other, id)
		}
		seen[id] = name
		for _, k := range DeriveChain(id, 16, toks) {
			if other, dup := keysSeen[k]; dup {
				t.Fatalf("namespaces %q and %q produced the same key %s", name, other, k)
			}
			keysSeen[k] = name
		}
	}
}

func TestCanonicalEncodingIsUnambiguous(t *testing.T) {
	a := Namespace{ModelID: "ab", ModelRevision: "c", BlockSize: 16}
	b := Namespace{ModelID: "a", ModelRevision: "bc", BlockSize: 16}
	if bytes.Equal(a.canonical(), b.canonical()) || a.ID() == b.ID() {
		t.Fatal(`("ab","c") and ("a","bc") must encode and hash differently`)
	}
}

func TestExtraKeyMaterialChangesKey(t *testing.T) {
	ns := testNamespace().ID()
	toks := tokens(0, 16)
	plain := DeriveKey(ns, BlockKey{}, toks, nil)
	if got := DeriveKey(ns, BlockKey{}, toks, []byte{}); got != plain {
		t.Fatalf("nil and empty extra must be the same key: %s vs %s", plain, got)
	}
	if got := DeriveKey(ns, BlockKey{}, toks, []byte("image:1234")); got == plain {
		t.Fatal("extra key material did not change the key")
	}
}

func TestValidateNamesOffendingFields(t *testing.T) {
	if err := testNamespace().Validate(); err != nil {
		t.Fatalf("valid namespace rejected: %v", err)
	}
	err := Namespace{}.Validate()
	if err == nil {
		t.Fatal("empty namespace accepted")
	}
	for _, field := range []string{"namespace.model_id", "namespace.block_size"} {
		if !strings.Contains(err.Error(), field) {
			t.Errorf("error %q does not name %s", err, field)
		}
	}
}

func TestDeriveChainPanicsOnZeroBlockSize(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("DeriveChain with block size 0 did not panic")
		}
	}()
	DeriveChain(testNamespace().ID(), 0, tokens(0, 16))
}

func BenchmarkDeriveChain(b *testing.B) {
	ns := testNamespace().ID()
	toks := tokens(0, 4096) // 256 blocks of 16 tokens
	b.ReportAllocs()
	b.SetBytes(int64(4 * len(toks)))
	for b.Loop() {
		DeriveChain(ns, 16, toks)
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(toks)), "ns/token")
}
