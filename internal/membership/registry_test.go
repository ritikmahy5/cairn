package membership

import (
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/sm"
)

const ms = sm.Time(time.Millisecond)

func updates(t *testing.T, out []sm.Envelope) []*sm.MembershipUpdate {
	t.Helper()
	var us []*sm.MembershipUpdate
	for _, e := range out {
		if e.To != "router" {
			t.Fatalf("update sent to %s", e.To)
		}
		us = append(us, e.Msg.(*sm.MembershipUpdate))
	}
	return us
}

func TestLeasesExpireUnlessRenewed(t *testing.T) {
	g := NewRegistry(30*time.Millisecond, 0, []sm.NodeID{"router"})
	if u := updates(t, g.Handle(0, "agent-1", &sm.LeaseRenew{Worker: 1, Incarnation: 1})); len(u) != 1 || !u[0].Alive {
		t.Fatalf("first renewal: %+v", u)
	}
	if out := g.Handle(20*ms, "agent-1", &sm.LeaseRenew{Worker: 1, Incarnation: 1}); out != nil {
		t.Fatal("a plain renewal was broadcast")
	}
	if next, ok := g.NextTick(); !ok || next != 50*ms {
		t.Fatalf("NextTick %v %v, want 50ms", next, ok)
	}
	if out := g.Tick(49 * ms); out != nil {
		t.Fatal("lease expired early")
	}
	u := updates(t, g.Tick(50*ms))
	if len(u) != 1 || u[0].Alive || u[0].Worker != 1 {
		t.Fatalf("expiry: %+v", u)
	}
	if at, ok := g.ExpiredAt(1); !ok || at != 50*ms {
		t.Fatalf("ExpiredAt %v %v", at, ok)
	}
	if _, ok := g.NextTick(); ok {
		t.Fatal("expired lease still scheduled")
	}
}

func TestNewIncarnationsReplaceOldOnes(t *testing.T) {
	g := NewRegistry(time.Second, 0, []sm.NodeID{"router"})
	g.Handle(0, "agent-1", &sm.LeaseRenew{Worker: 1, Incarnation: 1})
	if u := updates(t, g.Handle(1*ms, "agent-1", &sm.LeaseRenew{Worker: 1, Incarnation: 2})); len(u) != 1 || u[0].Incarnation != 2 {
		t.Fatalf("restart: %+v", u)
	}
	if out := g.Handle(2*ms, "agent-1", &sm.LeaseRenew{Worker: 1, Incarnation: 1}); out != nil {
		t.Fatal("renewal from a replaced run accepted")
	}
	// A worker that comes back after expiring is announced again.
	g.Tick(sm.Time(2 * time.Second))
	if u := updates(t, g.Handle(sm.Time(3*time.Second), "agent-1", &sm.LeaseRenew{Worker: 1, Incarnation: 2})); len(u) != 1 || !u[0].Alive {
		t.Fatalf("return after expiry: %+v", u)
	}
}

func TestRegistrySendsHeartbeatsAndExtendsLeasesOnResume(t *testing.T) {
	g := NewRegistry(3*time.Second, time.Second, []sm.NodeID{"router"})
	beats := func(out []sm.Envelope) int {
		n := 0
		for _, e := range out {
			if _, ok := e.Msg.(*sm.MembershipHeartbeat); ok {
				n++
			}
		}
		return n
	}
	if n := beats(g.Tick(0)); n != 1 {
		t.Fatalf("%d heartbeats at start", n)
	}
	if next, _ := g.NextTick(); next != sm.Time(time.Second) {
		t.Fatalf("next tick %v, want the next heartbeat at 1 s", next)
	}
	g.Handle(0, "agent-1", &sm.LeaseRenew{Worker: 1, Incarnation: 1})
	// Unreachable from 1 s to 10 s: nothing could renew. Coming back, the
	// lease gets a full time-to-live instead of expiring at once.
	g.Resume(sm.Time(10 * time.Second))
	for _, e := range g.Tick(sm.Time(10 * time.Second)) {
		if u, ok := e.Msg.(*sm.MembershipUpdate); ok && !u.Alive {
			t.Fatal("a lease expired on resume")
		}
	}
	if _, expired := g.ExpiredAt(1); expired {
		t.Fatal("lease expired on resume")
	}
	g.Tick(sm.Time(13 * time.Second))
	if at, expired := g.ExpiredAt(1); !expired || at != sm.Time(13*time.Second) {
		t.Fatalf("lease expiry %v %v, want 13 s", at, expired)
	}
}
