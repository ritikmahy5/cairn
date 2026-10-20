package index

import (
	"cmp"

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
func (r *Replica) Size() (keyCount, entryCount int) {
	for _, es := range r.entries {
		keyCount++
		entryCount += len(es)
	}
	return keyCount, entryCount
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
