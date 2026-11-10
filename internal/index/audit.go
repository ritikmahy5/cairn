package index

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"github.com/ritikmahy5/cairn/internal/digest"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// compareStreams orders stream ids so iteration over streams is
// deterministic.
func compareStreams(a, b sm.StreamID) int {
	return cmp.Or(cmp.Compare(a.Worker, b.Worker), cmp.Compare(a.WorkerEpoch, b.WorkerEpoch),
		cmp.Compare(a.Shard, b.Shard), cmp.Compare(a.MapEpoch, b.MapEpoch))
}

// StreamState is a replica's view of one stream.
type StreamState struct {
	// Watermark is the highest sequence number up to which every mutation
	// has been applied.
	Watermark uint64
	// Applied counts mutations applied from the stream. Stream order holds
	// when it equals Watermark: sequence numbers 1..Watermark, each once.
	Applied uint64
	Held    int // early batches waiting for a gap to fill
}

// Stream returns the replica's state for one stream.
func (r *Replica) Stream(id sm.StreamID) (StreamState, bool) {
	st, ok := r.streams[id]
	if !ok {
		return StreamState{}, false
	}
	return StreamState{Watermark: st.watermark, Applied: st.applied, Held: len(st.early)}, true
}

// Entry reports the replica's entry for (k, w): whether it exists, whether it
// is live in the worker's current epoch, and its version.
func (r *Replica) Entry(k keys.BlockKey, w sm.WorkerID) (exists, live bool, epoch uint32, opVersion uint64) {
	for i := range r.entries[k] {
		e := &r.entries[k][i]
		if e.worker == w {
			return true, r.current(e), e.epoch, e.opVersion
		}
	}
	return false, false, 0, 0
}

// LiveKeys returns every key the replica reports live for worker w, with its
// tier. It is for audits and tests; it scans the whole replica.
func (r *Replica) LiveKeys(w sm.WorkerID) map[keys.BlockKey]uint8 {
	out := map[keys.BlockKey]uint8{}
	for k, es := range r.entries {
		for i := range es {
			if es[i].worker == w && r.current(&es[i]) {
				out[k] = es[i].tier
			}
		}
	}
	return out
}

// Size returns the number of keys and of entries, including tombstones.
func (r *Replica) Size() (keyCount, entryCount int) { return r.keyCount, r.entryCount }

// CheckSize recounts keys and entries and reports whether Size agrees. It
// is for audits and tests; it scans the whole replica.
func (r *Replica) CheckSize() error {
	keyCount, entryCount := 0, 0
	for _, es := range r.entries {
		keyCount++
		entryCount += len(es)
	}
	if keyCount != r.keyCount || entryCount != r.entryCount {
		return fmt.Errorf("index: shard %d: counted %d keys and %d entries, but Size reports %d and %d",
			r.cfg.Shard, keyCount, entryCount, r.keyCount, r.entryCount)
	}
	return nil
}

// Quiescent reports whether the replica is waiting for nothing: no stream
// has early batches held while a gap is filled.
func (r *Replica) Quiescent() bool {
	for _, st := range r.streams {
		if len(st.early) > 0 {
			return false
		}
	}
	return true
}

// CheckGaps reports whether the set of streams with early batches, which
// Tick and NextTick scan instead of every stream, is exactly that.
func (r *Replica) CheckGaps() error {
	held := 0
	for _, id := range slices.SortedFunc(maps.Keys(r.streams), compareStreams) {
		st := r.streams[id]
		g, in := r.gapped[id]
		switch {
		case len(st.early) > 0 && (!in || g != st):
			return fmt.Errorf("index: shard %d: stream %v holds %d early batches but is not in the set of streams with gaps",
				r.cfg.Shard, id, len(st.early))
		case len(st.early) == 0 && in:
			return fmt.Errorf("index: shard %d: stream %v holds no early batches but is in the set of streams with gaps",
				r.cfg.Shard, id)
		case in:
			held++
		}
	}
	if held != len(r.gapped) {
		return fmt.Errorf("index: shard %d: the set of streams with gaps has %d streams the replica does not have",
			r.cfg.Shard, len(r.gapped)-held)
	}
	return nil
}

// CheckEntries reports the first key whose entries are not in strictly
// increasing worker order, or carry a slot other than their worker's:
// lookups walk entries and matching workers side by side, and check
// epochs by slot, so either fault would make them answer wrongly. It is
// for audits and tests; it scans the whole replica.
func (r *Replica) CheckEntries() error {
	for _, k := range slices.SortedFunc(maps.Keys(r.entries), func(a, b keys.BlockKey) int { return slices.Compare(a[:], b[:]) }) {
		es := r.entries[k]
		for i := range es {
			if i > 0 && es[i-1].worker >= es[i].worker {
				return fmt.Errorf("index: shard %d: entries of key %x are not in increasing worker order: worker %d after %d",
					r.cfg.Shard, k, es[i].worker, es[i-1].worker)
			}
			if slot, ok := r.slots[es[i].worker]; !ok || slot != es[i].slot {
				return fmt.Errorf("index: shard %d: entry of key %x for worker %d has slot %d, the worker's is %d (known %v)",
					r.cfg.Shard, k, es[i].worker, es[i].slot, slot, ok)
			}
		}
	}
	return nil
}

// CheckDigests recomputes every worker's digest from the entries and
// reports the first worker whose kept digest differs: the incremental
// upkeep in apply must never drift from the entries themselves.
func (r *Replica) CheckDigests() error {
	want := map[sm.WorkerID]*digest.Digest{}
	for k, es := range r.entries {
		for i := range es {
			if r.current(&es[i]) {
				d := want[es[i].worker]
				if d == nil {
					d = &digest.Digest{}
					want[es[i].worker] = d
				}
				d.Add(k, es[i].tier)
			}
		}
	}
	for _, w := range slices.Sorted(maps.Keys(r.digests)) {
		got, exp := r.digests[w], want[w]
		if exp == nil {
			exp = &digest.Digest{}
		}
		if *got != *exp {
			return fmt.Errorf("index: shard %d: worker %d's digest differs from its entries in buckets %v", r.cfg.Shard, w, got.Mismatched(exp))
		}
	}
	for _, w := range slices.Sorted(maps.Keys(want)) {
		if r.digests[w] == nil {
			return fmt.Errorf("index: shard %d: worker %d has live entries but no digest", r.cfg.Shard, w)
		}
	}
	return nil
}
