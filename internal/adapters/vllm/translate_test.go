package vllm

import (
	"maps"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/agent"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

var testNS = keys.Namespace{ModelID: "Qwen/Qwen3-0.6B", ModelRevision: "main", KVLayout: "bf16-tp1", BlockSize: 16}

func newAgent() *agent.Agent {
	return agent.New(agent.Config{
		Worker: 1, WorkerEpoch: 1, Namespace: testNS, SegmentLen: 4, Map: shardmap.Single(1, "replica"),
		MaxBatch: 64, BatchDelay: time.Millisecond, ReplayBuffer: 16, RetransmitAfter: time.Second,
	})
}

// feed runs messages through a translator into a, returning the translator.
func feed(t *testing.T, a *agent.Agent, msgs []Message) *Translator {
	t.Helper()
	tr := NewTranslator(testNS.BlockSize)
	for i, m := range msgs {
		b, _, err := Decode(m.Payload)
		if err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
		for _, ev := range tr.Translate(b) {
			a.OnEngineEvent(sm.Time(i), ev)
		}
	}
	return tr
}

func chain(ns keys.Namespace, start, blocks int) []keys.BlockKey {
	return keys.DeriveChain(ns.ID(), ns.BlockSize, span(start, blocks*int(ns.BlockSize)))
}

func TestFixtureBuildsTheExpectedResidentSet(t *testing.T) {
	msgs := loadFixture(t, syntheticFixture)
	a := newAgent()
	tr := feed(t, a, msgs[:len(msgs)-1]) // everything but the final clear

	tenant := testNS
	tenant.LoRAID, tenant.TenantSalt = "sql-adapter", []byte("tenant-acme")
	want := map[keys.BlockKey]uint8{}
	for _, k := range append(append(chain(testNS, 1000, 2), chain(tenant, 3000, 2)...), chain(testNS, 9000, 1)...) {
		want[k] = 0
	}
	// a2 and the salted sequence s0-s1 were stored and then removed; the
	// sliding-window removal of a0 did not touch the full-attention a0.
	if got := a.Resident(); !maps.Equal(got, want) {
		t.Fatalf("resident set has %d keys, want %d (a0 a1 l0 l1 b0)", len(got), len(want))
	}
	st := tr.Stats()
	if st.OtherGroup != 1 || st.NotText != 2 || st.UnderLeftOut != 1 || st.NotGPU != 2 || st.PartialBlock != 1 || st.Malformed != 0 {
		t.Fatalf("left out %+v; want 1 other-group, 2 not-text (m0 e0), 1 under them (m1), 2 not on GPU, 1 partial", st)
	}
	if s := a.Stats(); s.UnknownParent != 0 || s.UnknownBlock != 0 || s.InvalidEvents != 0 || s.EventGaps != 0 {
		t.Fatalf("agent could not follow the stream: %+v", s)
	}

	// The salted sequence was keyed in its tenant's namespace while it was
	// resident: replaying up to before its removal shows it.
	b := newAgent()
	feed(t, b, msgs[:3])
	salted := testNS
	salted.TenantSalt = []byte("tenant-acme")
	for _, k := range chain(salted, 2000, 2) {
		if _, ok := b.Resident()[k]; !ok {
			t.Fatalf("salted block %s missing: the salt did not reach the namespace", k)
		}
	}

	// The final clear empties the worker.
	for _, ev := range tr.Translate(mustDecode(t, msgs[len(msgs)-1].Payload)) {
		a.OnEngineEvent(99, ev)
	}
	if n := len(a.Resident()); n != 0 {
		t.Fatalf("%d keys resident after the cache was cleared", n)
	}
}

func mustDecode(t *testing.T, payload []byte) *Batch {
	t.Helper()
	b, _, err := Decode(payload)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// A loss the replay could not fill makes the numbering skip, which the agent
// takes as a reason to start a new incarnation.
func TestLostEventsMakeTheAgentStartOver(t *testing.T) {
	msgs := loadFixture(t, syntheticFixture)
	a := newAgent()
	tr := feed(t, a, msgs[:2])
	tr.Lost()
	for _, ev := range tr.Translate(mustDecode(t, msgs[2].Payload)) {
		a.OnEngineEvent(5, ev)
	}
	if s := a.Stats(); s.EventGaps != 1 || s.EpochBumps != 1 || a.WorkerEpoch() != 2 {
		t.Fatalf("agent stats %+v, epoch %d: want one gap and a new incarnation", s, a.WorkerEpoch())
	}
	if tr.Stats().Gaps != 1 {
		t.Fatalf("translator stats %+v", tr.Stats())
	}
}

// A LoRA store whose extra keys do not lead with the adapter's name is not
// what vLLM publishes; its blocks are left out rather than guessed at.
func TestUnexpectedExtraKeysAreLeftOut(t *testing.T) {
	tr := NewTranslator(2)
	e := Event{Type: BlockStored, BlockHashes: []uint64{1, 2}, TokenIDs: span(0, 4), BlockSize: 2, HasGroup: true,
		SpecKind: "full_attention", HasLoRA: true, LoRAName: "a",
		ExtraKeys: []BlockExtra{{Items: []ExtraItem{{Kind: ExtraString, Str: "a"}}}, {Items: []ExtraItem{{Kind: ExtraString, Str: "b"}}}}}
	evs := tr.Translate(&Batch{Events: []Event{e}})
	if len(evs) != 1 || len(evs[0].BlockHashes) != 1 || tr.Stats().Malformed != 1 || evs[0].Tenant == nil || evs[0].Tenant.LoRA != "a" {
		t.Fatalf("events %+v stats %+v; want block 1 kept (tenant a), block 2 left out", evs, tr.Stats())
	}
	// A salt anywhere but on the block that starts a sequence is unexpected.
	e.HasLoRA, e.HasParent, e.ParentHash = false, true, 9
	e.ExtraKeys = []BlockExtra{{Items: []ExtraItem{{Kind: ExtraString, Str: "salt"}}}, {}}
	if evs := tr.Translate(&Batch{Events: []Event{e}}); len(evs) != 0 || tr.Stats().Malformed != 3 {
		t.Fatalf("events %+v stats %+v", evs, tr.Stats())
	}
}
