// Package membership tracks which workers are alive.
//
// Every agent holds a lease for its worker and renews it periodically; a
// lease that is not renewed within its time-to-live expires, and the
// worker is then dead. Watchers (the routers) are told about every change.
// The leases are timed by the store, not by the worker, so a worker whose
// clock jumps cannot keep itself alive, and a partitioned worker is
// declared dead once its lease runs out.
//
// Registry is the store as a deterministic state machine, used by the
// simulator; the live deployment keeps the same leases in etcd and turns
// its watch events into the same MembershipUpdate messages.
package membership

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/ritikmahy5/cairn/internal/sm"
)

type lease struct {
	incarnation uint32
	expires     sm.Time
	alive       bool
}

// Registry holds worker leases.
type Registry struct {
	ttl       time.Duration
	heartbeat time.Duration
	nextBeat  sm.Time
	watchers  []sm.NodeID
	leases    map[sm.WorkerID]*lease
}

// NewRegistry returns a registry whose leases last ttl after each renewal
// and which reports changes to watchers, plus a heartbeat every heartbeat
// (zero for none) so they can tell an unchanged fleet from an unreachable
// registry.
func NewRegistry(ttl, heartbeat time.Duration, watchers []sm.NodeID) *Registry {
	if ttl <= 0 || heartbeat < 0 {
		panic(fmt.Sprintf("membership: lease time-to-live must be positive and heartbeat not negative, got %v and %v", ttl, heartbeat))
	}
	return &Registry{ttl: ttl, heartbeat: heartbeat, watchers: slices.Clone(watchers), leases: map[sm.WorkerID]*lease{}}
}

// Resume is called when the registry becomes reachable again after an
// outage: like etcd when it regains a leader, it extends every live lease
// by a full time-to-live, since no worker could renew while it was gone.
func (g *Registry) Resume(now sm.Time) {
	for _, l := range g.leases {
		if l.alive {
			l.expires = now.Add(g.ttl)
		}
	}
	g.nextBeat = now
}

// Handle processes a lease renewal.
func (g *Registry) Handle(now sm.Time, _ sm.NodeID, m sm.Message) []sm.Envelope {
	r, ok := m.(*sm.LeaseRenew)
	if !ok {
		panic(fmt.Sprintf("membership: registry cannot handle %T", m))
	}
	l := g.leases[r.Worker]
	switch {
	case l != nil && r.Incarnation < l.incarnation:
		return nil // a renewal from a replaced run
	case l != nil && l.alive && r.Incarnation == l.incarnation:
		l.expires = now.Add(g.ttl)
		return nil
	}
	// A new worker, a new run, or a worker coming back after expiry.
	g.leases[r.Worker] = &lease{incarnation: r.Incarnation, expires: now.Add(g.ttl), alive: true}
	return g.broadcast(&sm.MembershipUpdate{Worker: r.Worker, Incarnation: r.Incarnation, Alive: true})
}

// Tick expires leases that have run out and sends heartbeats when due.
func (g *Registry) Tick(now sm.Time) []sm.Envelope {
	var out []sm.Envelope
	if g.heartbeat > 0 && now >= g.nextBeat {
		g.nextBeat = now.Add(g.heartbeat)
		for _, w := range g.watchers {
			out = append(out, sm.Envelope{To: w, Msg: &sm.MembershipHeartbeat{}})
		}
	}
	for _, w := range slices.SortedFunc(maps.Keys(g.leases), cmp.Compare[sm.WorkerID]) {
		if l := g.leases[w]; l.alive && l.expires <= now {
			l.alive = false
			out = append(out, g.broadcast(&sm.MembershipUpdate{Worker: w, Incarnation: l.incarnation})...)
		}
	}
	return out
}

// NextTick returns the earliest lease expiry or heartbeat.
func (g *Registry) NextTick() (sm.Time, bool) {
	next, ok := g.nextBeat, g.heartbeat > 0
	for _, l := range g.leases {
		if l.alive && (!ok || l.expires < next) {
			next, ok = l.expires, true
		}
	}
	return next, ok
}

// ExpiredAt reports when worker w's lease expired, if it has.
func (g *Registry) ExpiredAt(w sm.WorkerID) (sm.Time, bool) {
	l := g.leases[w]
	if l == nil || l.alive {
		return 0, false
	}
	return l.expires, true
}

func (g *Registry) broadcast(u *sm.MembershipUpdate) []sm.Envelope {
	out := make([]sm.Envelope, 0, len(g.watchers))
	for _, w := range g.watchers {
		upd := *u
		out = append(out, sm.Envelope{To: w, Msg: &upd})
	}
	return out
}
