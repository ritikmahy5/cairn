package index

import (
	"testing"

	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// A node the new shard map has no place for serves nothing once the old
// map is dropped, and refuses lookups under the old map with the new
// epoch, so a late router learns to switch.
func TestHostThatServesNothingRefusesWithTheEpochThatRetiredIt(t *testing.T) {
	h := NewHost(NewReplica(testConfig()))
	h.Drop(1, 2)
	if len(h.Epochs()) != 0 {
		t.Fatalf("host still serves epochs %v", h.Epochs())
	}
	out := h.Handle(1, "router", &sm.LookupRequest{ID: 7, Keys: []keys.BlockKey{key(1)}, MapEpoch: 1})
	if len(out) != 1 {
		t.Fatalf("got %d replies, want 1", len(out))
	}
	resp := out[0].Msg.(*sm.LookupResponse)
	if resp.ID != 7 || resp.ServedMapEpoch != 2 || len(resp.Matches) != 0 || h.Refused() != 1 {
		t.Fatalf("reply %+v, %d refused; want ID 7 refused under epoch 2 with no matches", resp, h.Refused())
	}
	if out := h.Handle(1, "agent", &sm.MutationBatch{Stream: sm.StreamID{MapEpoch: 1}}); len(out) != 0 {
		t.Fatalf("a batch for a dropped epoch got %d replies", len(out))
	}
}
