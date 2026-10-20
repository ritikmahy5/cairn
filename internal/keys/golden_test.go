package keys

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"strconv"
	"testing"
)

// goldenPath holds vectors written by scripts/keys_reference.py, an
// independent implementation of the same byte layout.
const goldenPath = "../../testdata/synthetic_key_vectors.json"

type goldenVectors struct {
	Hash        string `json:"hash"`
	BlockDomain string `json:"block_domain"`
	Namespaces  []struct {
		Name          string `json:"name"`
		ModelID       string `json:"model_id"`
		ModelRevision string `json:"model_revision"`
		KVLayout      string `json:"kv_layout"`
		BlockSize     uint32 `json:"block_size"`
		LoRAID        string `json:"lora_id"`
		TenantSaltHex string `json:"tenant_salt_hex"`
		CanonicalHex  string `json:"canonical_hex"`
		NamespaceID   string `json:"namespace_id"`
	} `json:"namespaces"`
	Chains []struct {
		Name      string   `json:"name"`
		Namespace string   `json:"namespace"`
		Tokens    []uint32 `json:"tokens"`
		ExtrasHex []string `json:"extras_hex"` // nil when the case has no extras
		Keys      []string `json:"keys"`
	} `json:"chains"`
}

func loadGolden(t *testing.T) goldenVectors {
	t.Helper()
	data, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read golden vectors: %v", err)
	}
	var v goldenVectors
	if err := json.Unmarshal(data, &v); err != nil {
		t.Fatalf("parse %s: %v", goldenPath, err)
	}
	if v.Hash != "sha256" || v.BlockDomain != blockDomain {
		t.Fatalf("vectors are for hash %q, domain %q; this code uses sha256, %q", v.Hash, v.BlockDomain, blockDomain)
	}
	if len(v.Namespaces) == 0 || len(v.Chains) == 0 {
		t.Fatalf("%s has no vectors", goldenPath)
	}
	return v
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("bad hex %q: %v", s, err)
	}
	return b
}

func TestGoldenNamespaceIDs(t *testing.T) {
	v := loadGolden(t)
	for _, g := range v.Namespaces {
		ns := Namespace{
			ModelID: g.ModelID, ModelRevision: g.ModelRevision, KVLayout: g.KVLayout,
			BlockSize: g.BlockSize, LoRAID: g.LoRAID, TenantSalt: mustHex(t, g.TenantSaltHex),
		}
		if got := hex.EncodeToString(ns.canonical()); got != g.CanonicalHex {
			t.Errorf("namespace %q: canonical encoding\n got %s\nwant %s", g.Name, got, g.CanonicalHex)
		}
		want, err := strconv.ParseUint(g.NamespaceID, 10, 64)
		if err != nil {
			t.Fatalf("namespace %q: bad namespace_id %q: %v", g.Name, g.NamespaceID, err)
		}
		if got := ns.ID(); got != NamespaceID(want) {
			t.Errorf("namespace %q: ID %d, want %d", g.Name, got, want)
		}
	}
}

func TestGoldenBlockKeys(t *testing.T) {
	v := loadGolden(t)
	ids := map[string]NamespaceID{}
	sizes := map[string]uint32{}
	for _, g := range v.Namespaces {
		id, err := strconv.ParseUint(g.NamespaceID, 10, 64)
		if err != nil {
			t.Fatalf("namespace %q: bad namespace_id: %v", g.Name, err)
		}
		ids[g.Name], sizes[g.Name] = NamespaceID(id), g.BlockSize
	}
	for _, c := range v.Chains {
		ns, ok := ids[c.Namespace]
		if !ok {
			t.Fatalf("chain %q: unknown namespace %q", c.Name, c.Namespace)
		}
		size := int(sizes[c.Namespace])

		// Block by block with DeriveKey, which also covers extra key material.
		var parent BlockKey
		var got []string
		for i := 0; (i+1)*size <= len(c.Tokens); i++ {
			var extra []byte
			if c.ExtrasHex != nil {
				extra = mustHex(t, c.ExtrasHex[i])
			}
			parent = DeriveKey(ns, parent, c.Tokens[i*size:(i+1)*size], extra)
			got = append(got, parent.String())
		}
		assertKeys(t, c.Name+" (DeriveKey)", got, c.Keys)

		if c.ExtrasHex == nil {
			got = got[:0]
			for _, k := range DeriveChain(ns, uint32(size), c.Tokens) {
				got = append(got, k.String())
			}
			assertKeys(t, c.Name+" (DeriveChain)", got, c.Keys)
		}
	}
}

func assertKeys(t *testing.T, name string, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("chain %s: %d keys, want %d", name, len(got), len(want))
		return
	}
	for i := range got {
		if got[i] != want[i] {
			t.Errorf("chain %s: key %d is %s, want %s", name, i, got[i], want[i])
			return
		}
	}
}
