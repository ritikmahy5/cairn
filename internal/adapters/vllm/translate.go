package vllm

import (
	"fmt"
	"slices"

	"github.com/ritikmahy5/cairn/internal/agent"
)

// Translator turns decoded batches into the agent's engine events. It keeps
// only what the index can use and the router can match:
//
//   - KV-cache groups of full attention (or MLA). A hybrid model reports
//     the same blocks again for its sliding-window or state groups, whose
//     evictions must not remove the full-attention entry.
//   - Blocks in GPU memory on this worker. The agent tracks one tier per
//     block, so offloaded copies, which can coexist with the GPU copy, are
//     left out rather than mistaken for it.
//   - Blocks keyed by token IDs alone. A router derives keys from a
//     request's tokens, so blocks whose hash also covers multimodal inputs
//     or prompt embeddings could never match; they and every block stored
//     under them are left out.
//   - Full blocks of the namespace's block size.
//
// Leaving a block out costs reuse, never correctness: the index then claims
// less than the worker holds. Every block left out is counted.
//
// Events are numbered for the agent, which starts a new incarnation of the
// worker when the numbers skip; Lost makes them skip.
//
// Translator is a deterministic state machine without I/O.
type Translator struct {
	blockSize uint32
	// groups records, per KV-cache group, whether its blocks are indexed,
	// learned from the kind stores report; removals carry only the index.
	groups map[int64]bool
	// left holds the blocks left out, so that blocks stored under them are
	// left out too and their removals are dropped.
	left  map[groupHash]bool
	seq   uint64
	stats TranslateStats
}

type groupHash struct {
	group int64
	hash  uint64
}

// TranslateStats counts what the translator left out, by reason.
type TranslateStats struct {
	Events, Batches uint64
	// Blocks left out because of their group, medium or locality, their
	// extra keys, their size, or because their parent was left out.
	OtherGroup, NotGPU, NotText, PartialBlock, UnderLeftOut uint64
	// Malformed counts stores whose extra keys did not have the layout
	// vLLM publishes (for example a LoRA name missing from them).
	Malformed uint64
	// Gaps counts the times Lost made the numbering skip.
	Gaps uint64
}

// NewTranslator returns a translator for a namespace of blockSize tokens
// per block.
func NewTranslator(blockSize uint32) *Translator {
	return &Translator{blockSize: blockSize, groups: map[int64]bool{}, left: map[groupHash]bool{}}
}

// Stats returns the translator's counters.
func (t *Translator) Stats() TranslateStats { return t.stats }

// Lost tells the translator that events were lost (or that the engine
// restarted): the next event's number skips one, so the agent stops
// trusting what it knows of the worker.
func (t *Translator) Lost() {
	t.seq++
	t.stats.Gaps++
	// Blocks left out before the loss mean nothing to a new incarnation.
	clear(t.left)
}

// Translate returns the engine events for one batch.
func (t *Translator) Translate(b *Batch) []agent.EngineEvent {
	t.stats.Batches++
	var out []agent.EngineEvent
	for i := range b.Events {
		e := &b.Events[i]
		var ev agent.EngineEvent
		var ok bool
		switch e.Type {
		case BlockStored:
			ev, ok = t.stored(e)
		case BlockRemoved:
			ev, ok = t.removed(e)
		case AllBlocksCleared:
			ev, ok = agent.EngineEvent{Kind: agent.AllCleared}, true
			clear(t.left)
		}
		if ok {
			t.seq++
			ev.Seq = t.seq
			t.stats.Events++
			out = append(out, ev)
		}
	}
	return out
}

// indexedGroup reports whether e's group is indexed, learning it from a
// store's kind.
func (t *Translator) indexedGroup(e *Event) bool {
	if !e.HasGroup {
		return false
	}
	if e.Type == BlockStored && e.SpecKind != "" {
		t.groups[e.GroupIdx] = e.SpecKind == "full_attention" || e.SpecKind == "mla_attention"
	}
	return t.groups[e.GroupIdx]
}

func onGPU(e *Event) bool { return (e.Medium == "" || e.Medium == "GPU") && e.Locality != "REMOTE" }

func (t *Translator) leaveOut(e *Event, from int) {
	for _, h := range e.BlockHashes[from:] {
		t.left[groupHash{e.GroupIdx, h}] = true
	}
}

func (t *Translator) stored(e *Event) (agent.EngineEvent, bool) {
	n := len(e.BlockHashes)
	switch {
	case !t.indexedGroup(e):
		t.stats.OtherGroup += uint64(n)
		return agent.EngineEvent{}, false // never removed from an indexed group either
	case !onGPU(e):
		t.stats.NotGPU += uint64(n)
		return agent.EngineEvent{}, false
	case e.HasParent && t.left[groupHash{e.GroupIdx, e.ParentHash}]:
		t.stats.UnderLeftOut += uint64(n)
		t.leaveOut(e, 0)
		return agent.EngineEvent{}, false
	case e.BlockSize != t.blockSize || len(e.TokenIDs) != n*int(t.blockSize):
		t.stats.PartialBlock += uint64(n)
		t.leaveOut(e, 0)
		return agent.EngineEvent{}, false
	}
	if e.ExtraKeys != nil && len(e.ExtraKeys) != n {
		t.stats.Malformed += uint64(n)
		t.leaveOut(e, 0)
		return agent.EngineEvent{}, false
	}
	// Keep blocks up to the first one that cannot be keyed by tokens.
	keep := n
	var salt []byte
	for i := 0; i < n && e.ExtraKeys != nil; i++ {
		items := e.ExtraKeys[i].Items
		if e.HasLoRA {
			// The adapter's name leads every block's keys.
			if len(items) == 0 || items[0] != (ExtraItem{Kind: ExtraString, Str: e.LoRAName}) {
				t.stats.Malformed += uint64(n - i)
				keep = i
				break
			}
			items = items[1:]
		}
		if slices.ContainsFunc(items, func(it ExtraItem) bool { return it.Kind == ExtraArray || it.Kind == ExtraBytes }) {
			t.stats.NotText += uint64(n - i)
			keep = i
			break
		}
		// What remains of a text block is nothing, or the cache salt on
		// the block that starts the sequence.
		switch {
		case len(items) == 0:
		case len(items) == 1 && items[0].Kind == ExtraString && i == 0 && !e.HasParent:
			salt = []byte(items[0].Str)
		default:
			t.stats.Malformed += uint64(n - i)
			keep = i
		}
		if keep < n {
			break
		}
	}
	if keep < n {
		t.leaveOut(e, keep)
	}
	if keep == 0 {
		return agent.EngineEvent{}, false
	}
	ev := agent.EngineEvent{
		Kind: agent.BlocksStored, BlockHashes: e.BlockHashes[:keep], ParentHash: e.ParentHash, HasParent: e.HasParent,
		TokenIDs: e.TokenIDs[:keep*int(t.blockSize)], BlockSize: t.blockSize,
	}
	if !e.HasParent && (e.HasLoRA || salt != nil) {
		ev.Tenant = &agent.Tenant{LoRA: e.LoRAName, Salt: salt}
	}
	return ev, true
}

func (t *Translator) removed(e *Event) (agent.EngineEvent, bool) {
	if !t.indexedGroup(e) {
		return agent.EngineEvent{}, false
	}
	if !onGPU(e) {
		return agent.EngineEvent{}, false // an offloaded copy going away says nothing of the GPU copy
	}
	var hashes []uint64
	for _, h := range e.BlockHashes {
		k := groupHash{e.GroupIdx, h}
		if t.left[k] {
			delete(t.left, k)
			continue
		}
		hashes = append(hashes, h)
	}
	if len(hashes) == 0 {
		return agent.EngineEvent{}, false
	}
	return agent.EngineEvent{Kind: agent.BlocksRemoved, BlockHashes: hashes}, true
}

// Feed decodes and translates one delivered message. unknown lists fields
// and event types the payload carries that this package does not know. A
// payload that cannot be decoded is treated as lost, since its events are:
// the error says why, and the agent hears of the loss with the next event.
func (t *Translator) Feed(d Delivery) (events []agent.EngineEvent, unknown []string, err error) {
	if d.Payload == nil {
		// A marker without a batch: the connection to the engine was lost,
		// and its cache may have been emptied by a restart. The agent
		// starts over at once.
		return t.Translate(&Batch{Events: []Event{{Type: AllBlocksCleared}}}), nil, nil
	}
	if d.Lost {
		t.Lost()
	}
	b, unknown, err := Decode(d.Payload)
	if err != nil {
		t.Lost()
		return nil, nil, fmt.Errorf("vllm: batch %d: %w", d.Seq, err)
	}
	return t.Translate(b), unknown, nil
}
