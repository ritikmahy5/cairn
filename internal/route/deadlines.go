package route

import (
	"container/heap"

	"github.com/ritikmahy5/cairn/internal/sm"
)

// The router's timed work, kept in time order so that finding the next
// deadline, and the work due at a time, does not mean scanning every
// lookup in flight: with thousands in flight and a check after every
// message, the scan was most of a busy router's work.
//
// Each lookup adds its times once, when it is sent: when its outstanding
// entry expires, when its segment times out, and when it may be hedged.
// Entries are not removed when a lookup is answered or dropped; one that
// no longer applies is discarded when it reaches the front.

type deadlineKind uint8

const (
	expiry   deadlineKind = iota // an outstanding lookup's answer is no longer awaited
	timeout                      // a lookup's segment times out
	hedgeDue                     // a lookup may be hedged
)

type deadline struct {
	at   sm.Time
	id   uint64 // lookup id
	kind deadlineKind
}

type deadlineHeap []deadline

func (h deadlineHeap) Len() int { return len(h) }
func (h deadlineHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	if h[i].id != h[j].id {
		return h[i].id < h[j].id
	}
	return h[i].kind < h[j].kind
}
func (h deadlineHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *deadlineHeap) Push(x any)   { *h = append(*h, x.(deadline)) }
func (h *deadlineHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

// applies reports whether d still describes pending work.
func (r *Router) applies(d deadline) bool {
	switch d.kind {
	case expiry:
		_, ok := r.outstanding[d.id]
		return ok
	case timeout:
		_, ok := r.lookups[d.id]
		return ok
	default:
		l, ok := r.lookups[d.id]
		return ok && l.hedgeable
	}
}

// nextDeadline returns the earliest deadline that still applies,
// discarding those in front of it that no longer do.
func (r *Router) nextDeadline() (sm.Time, bool) {
	for r.deadlines.Len() > 0 {
		if d := r.deadlines[0]; r.applies(d) {
			return d.at, true
		}
		heap.Pop(&r.deadlines)
	}
	return 0, false
}

// due removes every deadline at or before now and returns the ids of the
// outstanding lookups that expired and of the lookups that timed out or
// may be hedged, each set once and in no particular order.
func (r *Router) due(now sm.Time) (expired, lookups map[uint64]bool) {
	expired, lookups = map[uint64]bool{}, map[uint64]bool{}
	for r.deadlines.Len() > 0 && r.deadlines[0].at <= now {
		d := heap.Pop(&r.deadlines).(deadline)
		if !r.applies(d) {
			continue
		}
		if d.kind == expiry {
			expired[d.id] = true
		} else {
			lookups[d.id] = true
		}
	}
	return expired, lookups
}
