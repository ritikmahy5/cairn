package vllm

import (
	"crypto/sha256"
	"encoding/binary"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/vmihailenco/msgpack/v5"
)

// The synthetic fixture is written by scripts/make_vllm_fixture.py with
// vLLM v0.32.0's own event types; see that script for what each batch is.
const syntheticFixture = "../../../testdata/synthetic_vllm_v0.32.0_events.msgpack"

func loadFixture(t *testing.T, path string) []Message {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	msgs, err := ReadRecording(f)
	if err != nil {
		t.Fatal(err)
	}
	return msgs
}

// h is the fixture's block hash for a name: the low 64 bits of its SHA-256.
func h(name string) uint64 {
	sum := sha256.Sum256([]byte(name))
	return binary.BigEndian.Uint64(sum[24:])
}

func span(start, n int) []uint32 {
	out := make([]uint32, n)
	for i := range out {
		out[i] = uint32(start + i)
	}
	return out
}

func TestFixtureDecodesWithNoUnknownFields(t *testing.T) {
	msgs := loadFixture(t, syntheticFixture)
	if len(msgs) != 15 {
		t.Fatalf("%d messages, want 15", len(msgs))
	}
	var batches []*Batch
	for i, m := range msgs {
		if m.Seq != uint64(i) || len(m.Topic) != 0 {
			t.Fatalf("message %d: seq %d topic %q", i, m.Seq, m.Topic)
		}
		b, unknown, err := Decode(m.Payload)
		if err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
		if len(unknown) > 0 {
			t.Fatalf("message %d: unknown %v", i, unknown)
		}
		if !b.HasDPRank || b.DPRank != 0 || b.TS != 1792500000.0+float64(i)/10 {
			t.Fatalf("message %d: batch header %+v", i, b)
		}
		batches = append(batches, b)
	}
	first := batches[0].Events[0]
	if first.Type != BlockStored || !slices.Equal(first.BlockHashes, []uint64{h("a0"), h("a1")}) || first.HasParent ||
		!slices.Equal(first.TokenIDs, span(1000, 32)) || first.BlockSize != 16 || first.Medium != "GPU" ||
		first.HasLoRA || first.ExtraKeys != nil || !first.HasGroup || first.GroupIdx != 0 || first.SpecKind != "full_attention" {
		t.Fatalf("first store %+v", first)
	}
	if e := batches[1].Events[0]; !e.HasParent || e.ParentHash != h("a1") || e.SessionID != "session-1" {
		t.Fatalf("child store %+v", e)
	}
	salt := batches[2].Events[0].ExtraKeys
	if len(salt) != 2 || len(salt[0].Items) != 1 || salt[0].Items[0] != (ExtraItem{Kind: ExtraString, Str: "tenant-acme"}) || salt[1].Items != nil {
		t.Fatalf("salted extra keys %+v", salt)
	}
	lora := batches[3].Events[0]
	if !lora.HasLoRA || lora.LoRAName != "sql-adapter" || len(lora.ExtraKeys[0].Items) != 2 || lora.ExtraKeys[0].Items[1].Str != "tenant-acme" {
		t.Fatalf("LoRA store %+v", lora)
	}
	if k := batches[4].Events[0].ExtraKeys[0].Items[0].Kind; k != ExtraArray {
		t.Fatalf("multimodal key kind %d", k)
	}
	if k := batches[6].Events[0].ExtraKeys[0].Items[0].Kind; k != ExtraBytes {
		t.Fatalf("prompt-embeds key kind %d", k)
	}
	if e := batches[7].Events[0]; e.GroupIdx != 1 || e.SpecKind != "sliding_window" {
		t.Fatalf("sliding-window store %+v", e)
	}
	if e := batches[9].Events[0]; e.Locality != "REMOTE" || e.Ownership != "tier-2" {
		t.Fatalf("remote store %+v", e)
	}
	digest := sha256.Sum256([]byte("b0"))
	if e := batches[11].Events[0]; e.BlockHashes[0] != binary.BigEndian.Uint64(digest[24:]) {
		t.Fatalf("a 32-byte hash folds to %x, want its low 64 bits", e.BlockHashes[0])
	}
	removed := batches[13].Events
	if len(removed) != 3 || removed[0].Type != BlockRemoved || removed[1].GroupIdx != 1 ||
		!slices.Equal(removed[2].BlockHashes, []uint64{h("s1"), h("s0")}) {
		t.Fatalf("removals %+v", removed)
	}
	if e := batches[14].Events; len(e) != 1 || e[0].Type != AllBlocksCleared {
		t.Fatalf("clear %+v", e)
	}
}

func encode(t *testing.T, v any) []byte {
	t.Helper()
	b, err := msgpack.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// storedMap is a minimal valid BlockStored as msgspec writes it.
func storedMap() map[string]any {
	return map[string]any{"type": "BlockStored", "block_hashes": []any{uint64(7)}, "parent_block_hash": nil,
		"token_ids": []any{1, 2}, "block_size": 2, "lora_id": nil, "medium": "GPU", "lora_name": nil}
}

func TestNewerFieldsAndEventTypesAreSkippedAndReported(t *testing.T) {
	e := storedMap()
	e["attention_sink"] = []any{1, 2}
	payload := encode(t, []any{1.0, []any{e, map[string]any{"type": "BlockMoved", "to": "CPU"}, e}, 0, "extra"})
	b, unknown, err := Decode(payload)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(unknown)
	if len(b.Events) != 2 || !slices.Equal(unknown, []string{"batch[3]", "event field attention_sink", "event field to", "event type BlockMoved"}) {
		t.Fatalf("events %d, unknown %v (each once)", len(b.Events), unknown)
	}
}

func TestMalformedEventsAreRejectedNamingTheField(t *testing.T) {
	for name, c := range map[string]struct {
		edit func(map[string]any)
		want string
	}{
		"hash of wrong type":    {func(e map[string]any) { e["block_hashes"] = []any{"x"} }, "block_hashes[0]"},
		"negative hash":         {func(e map[string]any) { e["block_hashes"] = []any{-1} }, "negative hash"},
		"short digest":          {func(e map[string]any) { e["parent_block_hash"] = []byte{1, 2} }, "parent_block_hash"},
		"token out of range":    {func(e map[string]any) { e["token_ids"] = []any{int64(1) << 33} }, "token_ids[0]"},
		"zero block size":       {func(e map[string]any) { e["block_size"] = 0 }, "block_size"},
		"missing token ids":     {func(e map[string]any) { delete(e, "token_ids") }, `without "token_ids"`},
		"field of another type": {func(e map[string]any) { e["type"] = "BlockRemoved" }, "does not belong"},
		"no type":               {func(e map[string]any) { delete(e, "type") }, "without a type"},
		"medium not a string":   {func(e map[string]any) { e["medium"] = 3 }, "medium"},
		"extra keys not a list": {func(e map[string]any) { e["extra_keys"] = "salt" }, "extra_keys"},
	} {
		e := storedMap()
		c.edit(e)
		_, _, err := Decode(encode(t, []any{1.0, []any{e}}))
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: error %v, want one mentioning %q", name, err, c.want)
		}
	}
	for name, payload := range map[string][]byte{
		"not an array":   encode(t, map[string]any{"ts": 1}),
		"no events":      encode(t, []any{1.0}),
		"trailing bytes": append(encode(t, []any{1.0, []any{}}), 0xc0),
		"huge array":     {0x92, 0xcb, 0, 0, 0, 0, 0, 0, 0, 0, 0xdd, 0xff, 0xff, 0xff, 0xff},
	} {
		if _, _, err := Decode(payload); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
