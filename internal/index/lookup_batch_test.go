package index

import (
	"slices"
	"testing"

	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// A batch answers each of its segments exactly as a single lookup of that
// segment would, and counts one lookup of several segments.
func TestBatchLookupAnswersEachSegmentAsASingleLookup(t *testing.T) {
	r := NewReplica(testConfig())
	chain := []keys.BlockKey{key(1), key(2), key(3), key(4), key(5), key(6)}
	r.Handle(0, "agent", batch(streamOf(1, 1), 1, put(chain[0], 1), put(chain[1], 2), put(chain[4], 3), put(chain[5], 4)))
	r.Handle(0, "agent", batch(streamOf(2, 1), 1, put(chain[2], 1), put(chain[4], 2)))
	segs := []sm.LookupSegment{{Keys: chain[0:2], FirstDepth: 0}, {Keys: chain[2:4], FirstDepth: 2}, {Keys: chain[4:6], FirstDepth: 4}}
	out := r.Handle(1, "router", &sm.LookupBatchRequest{ID: 9, Segments: segs, MapEpoch: 1})
	resp, ok := out[0].Msg.(*sm.LookupBatchResponse)
	if len(out) != 1 || out[0].To != "router" || !ok || resp.ID != 9 || resp.ServedMapEpoch != 1 || len(resp.Matches) != len(segs) {
		t.Fatalf("batch response %+v", out)
	}
	before := r.Stats()
	for i, s := range segs {
		single := r.Handle(2, "router", &sm.LookupRequest{ID: uint64(i), Keys: s.Keys, FirstDepth: s.FirstDepth, MapEpoch: 1})[0].Msg.(*sm.LookupResponse)
		if !slices.Equal(resp.Matches[i], single.Matches) {
			t.Fatalf("segment %d: batch answered %+v, a single lookup %+v", i, resp.Matches[i], single.Matches)
		}
	}
	if before.Lookups != 1 || before.LookupSegments != 3 {
		t.Fatalf("after the batch: %d lookups, %d segments; want 1 and 3", before.Lookups, before.LookupSegments)
	}
	if s := r.Stats(); s.Lookups != 4 || s.LookupSegments != 6 {
		t.Fatalf("after the single lookups: %d lookups, %d segments; want 4 and 6", s.Lookups, s.LookupSegments)
	}
}

func TestBatchLookupUnderAnotherShardMapGetsNoMatches(t *testing.T) {
	r := NewReplica(testConfig())
	r.Handle(0, "agent", batch(streamOf(1, 1), 1, put(key(1), 1)))
	segs := []sm.LookupSegment{{Keys: []keys.BlockKey{key(1)}}}
	resp := r.Handle(1, "router", &sm.LookupBatchRequest{ID: 1, Segments: segs, MapEpoch: 2})[0].Msg.(*sm.LookupBatchResponse)
	if len(resp.Matches) != 0 || resp.ServedMapEpoch != 1 || r.Stats().WrongShardOrEpoch != 1 || r.Stats().LookupSegments != 0 {
		t.Fatalf("response %+v, stats %+v", resp, r.Stats())
	}
}

func TestHostRefusesABatchForAnEpochItDoesNotServe(t *testing.T) {
	h := NewHost(NewReplica(testConfig()))
	h.Drop(1, 2)
	segs := []sm.LookupSegment{{Keys: []keys.BlockKey{key(1)}}}
	out := h.Handle(1, "router", &sm.LookupBatchRequest{ID: 7, Segments: segs, MapEpoch: 1})
	if len(out) != 1 {
		t.Fatalf("got %d replies, want 1", len(out))
	}
	resp := out[0].Msg.(*sm.LookupBatchResponse)
	if resp.ID != 7 || resp.ServedMapEpoch != 2 || len(resp.Matches) != 0 || h.Refused() != 1 {
		t.Fatalf("reply %+v, %d refused; want ID 7 refused under epoch 2 with no matches", resp, h.Refused())
	}
}
