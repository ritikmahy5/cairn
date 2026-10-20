package index

import (
	"fmt"
	"maps"
	"slices"

	"github.com/ritikmahy5/cairn/internal/sm"
)

// Host is one index node: it holds a replica for each shard-map epoch it
// serves and hands every message to the replica of the message's epoch.
// During re-sharding it serves the old epoch and the new one side by
// side; the old one is dropped once nobody uses it.
//
// A message for an epoch the host does not serve is refused the way a
// replica refuses one: lookups are answered with the host's newest epoch
// and no matches, so the router refreshes its map, and mutations are
// dropped (the agent's own map change will resend them to the right
// owner).
type Host struct {
	replicas map[uint64]*Replica
	refused  uint64
}

// NewHost returns a host serving the given replica.
func NewHost(r *Replica) *Host {
	return &Host{replicas: map[uint64]*Replica{r.cfg.MapEpoch: r}}
}

// Adopt starts serving r's epoch alongside the others.
func (h *Host) Adopt(r *Replica) error {
	if _, ok := h.replicas[r.cfg.MapEpoch]; ok {
		return fmt.Errorf("index: host already serves shard-map epoch %d", r.cfg.MapEpoch)
	}
	h.replicas[r.cfg.MapEpoch] = r
	return nil
}

// Drop stops serving epoch; its entries are gone.
func (h *Host) Drop(epoch uint64) { delete(h.replicas, epoch) }

// Replica returns the replica serving epoch, if any.
func (h *Host) Replica(epoch uint64) (*Replica, bool) {
	r, ok := h.replicas[epoch]
	return r, ok
}

// Epochs returns the epochs served, oldest first.
func (h *Host) Epochs() []uint64 { return slices.Sorted(maps.Keys(h.replicas)) }

// Refused counts messages for epochs the host does not serve.
func (h *Host) Refused() uint64 { return h.refused }

// epochOf returns the shard-map epoch a message belongs to.
func epochOf(m sm.Message) uint64 {
	switch m := m.(type) {
	case *sm.MutationBatch:
		return m.Stream.MapEpoch
	case *sm.DigestOffer:
		return m.Stream.MapEpoch
	case *sm.Snapshot:
		return m.Stream.MapEpoch
	case *sm.LookupRequest:
		return m.MapEpoch
	}
	panic(fmt.Sprintf("index: host cannot handle %T", m))
}

// Handle passes m to the replica of its epoch.
func (h *Host) Handle(now sm.Time, from sm.NodeID, m sm.Message) []sm.Envelope {
	if r, ok := h.replicas[epochOf(m)]; ok {
		return r.Handle(now, from, m)
	}
	h.refused++
	if l, ok := m.(*sm.LookupRequest); ok {
		epochs := h.Epochs()
		return []sm.Envelope{{To: from, Msg: &sm.LookupResponse{ID: l.ID, ServedMapEpoch: epochs[len(epochs)-1]}}}
	}
	return nil
}

// Tick ticks every replica, oldest epoch first.
func (h *Host) Tick(now sm.Time) []sm.Envelope {
	var out []sm.Envelope
	for _, e := range h.Epochs() {
		out = append(out, h.replicas[e].Tick(now)...)
	}
	return out
}

// NextTick returns the earliest deadline of any replica.
func (h *Host) NextTick() (sm.Time, bool) {
	var next sm.Time
	ok := false
	for _, e := range h.Epochs() {
		if t, has := h.replicas[e].NextTick(); has && (!ok || t < next) {
			next, ok = t, true
		}
	}
	return next, ok
}

// Quiescent reports whether every replica is.
func (h *Host) Quiescent() bool {
	for _, r := range h.replicas {
		if !r.Quiescent() {
			return false
		}
	}
	return true
}
