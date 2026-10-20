//go:build integration

package membership

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/ritikmahy5/cairn/internal/etcdtest"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// The tests run a real single-member etcd in-process. Its default
// heartbeat (100 ms) and election timeout (1 s) give a minimum lease
// time-to-live of 2 s, so the worker leases here last 2 s.
const testTTL = 2 * time.Second

type testEtcd struct {
	*etcdtest.Server
	t *testing.T
}

func startEtcd(t *testing.T) *testEtcd { return &testEtcd{Server: etcdtest.Start(t), t: t} }

func (e *testEtcd) membership(prefix string) *Etcd {
	e.t.Helper()
	return e.membershipAt(prefix, e.ClientURL())
}

// membershipAt connects through endpoint, which may be a proxy.
func (e *testEtcd) membershipAt(prefix, endpoint string) *Etcd {
	e.t.Helper()
	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{endpoint}, DialTimeout: 5 * time.Second})
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(func() { _ = cli.Close() })
	m, err := NewEtcd(cli, EtcdConfig{Prefix: prefix, WorkerTTL: testTTL, CallTimeout: 2 * time.Second}, slog.New(slog.DiscardHandler))
	if err != nil {
		e.t.Fatal(err)
	}
	return m
}

type timedUpdate struct {
	sm.MembershipUpdate
	at time.Time
}

// watch runs WatchWorkers in the background and collects its updates.
type watch struct {
	mu      sync.Mutex
	updates []timedUpdate
	done    chan error
}

func startWatch(t *testing.T, m *Etcd) *watch {
	ctx, cancel := context.WithCancel(context.Background())
	w := &watch{done: make(chan error, 1)}
	go func() {
		w.done <- m.WatchWorkers(ctx, func(u sm.MembershipUpdate) {
			w.mu.Lock()
			w.updates = append(w.updates, timedUpdate{u, time.Now()})
			w.mu.Unlock()
		})
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-w.done; !errors.Is(err, context.Canceled) {
			t.Errorf("WatchWorkers returned %v", err)
		}
	})
	return w
}

func (w *watch) snapshot() []timedUpdate {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]timedUpdate(nil), w.updates...)
}

// waitFor polls until n updates have arrived and returns them.
func (w *watch) waitFor(t *testing.T, n int, within time.Duration) []timedUpdate {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if u := w.snapshot(); len(u) >= n {
			return u
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("got %d membership updates within %v, want %d: %+v", len(w.snapshot()), within, n, w.snapshot())
	return nil
}

func renew(t *testing.T, m *Etcd, w sm.WorkerID, inc uint32) {
	t.Helper()
	if err := m.Renew(context.Background(), sm.LeaseRenew{Worker: w, Incarnation: inc}); err != nil {
		t.Fatal(err)
	}
}

func TestIntegrationEtcdWorkerLeaseLifecycle(t *testing.T) {
	e := startEtcd(t)
	agents, router := e.membership("/cairn"), e.membership("/cairn")
	w := startWatch(t, router)

	renew(t, agents, 7, 1)
	got := w.waitFor(t, 1, 5*time.Second)
	if got[0].MembershipUpdate != (sm.MembershipUpdate{Worker: 7, Incarnation: 1, Alive: true}) {
		t.Fatalf("first update %+v", got[0])
	}
	// Renewals of the same run, and of an older run, change nothing.
	for range 3 {
		time.Sleep(testTTL / 4)
		renew(t, agents, 7, 1)
		renew(t, agents, 7, 0)
	}
	// A restart moves the record to a new lease; revoking the old lease
	// must not delete it.
	renew(t, agents, 7, 2)
	got = w.waitFor(t, 2, 5*time.Second)
	if got[1].MembershipUpdate != (sm.MembershipUpdate{Worker: 7, Incarnation: 2, Alive: true}) {
		t.Fatalf("after restart %+v", got)
	}
	lastRenewal := time.Now()
	renew(t, agents, 7, 2)

	// With no more renewals the lease runs out and the worker is dead.
	got = w.waitFor(t, 3, testTTL+5*time.Second)
	if got[2].MembershipUpdate != (sm.MembershipUpdate{Worker: 7, Incarnation: 2}) {
		t.Fatalf("expiry update %+v", got)
	}
	lag := got[2].at.Sub(lastRenewal)
	t.Logf("lease expiry reported %v after the last renewal (lease %v)", lag, testTTL)
	if lag < testTTL-100*time.Millisecond {
		t.Fatalf("worker declared dead %v after its last renewal, before its %v lease could expire", lag, testTTL)
	}

	// The worker comes back: its old lease is gone, so renewing starts a new one.
	renew(t, agents, 7, 2)
	got = w.waitFor(t, 4, 5*time.Second)
	if got[3].MembershipUpdate != (sm.MembershipUpdate{Worker: 7, Incarnation: 2, Alive: true}) {
		t.Fatalf("after coming back %+v", got)
	}
	if n := len(w.snapshot()); n != 4 {
		t.Fatalf("%d updates, want exactly 4: %+v", n, w.snapshot())
	}
}

func TestIntegrationEtcdWatchStartsWithTheLiveWorkers(t *testing.T) {
	e := startEtcd(t)
	agents := e.membership("/cairn")
	for _, id := range []sm.WorkerID{2, 10, 1} {
		renew(t, agents, id, uint32(id)+100)
	}
	// Another deployment's workers under a different prefix are invisible.
	renew(t, e.membership("/other"), 3, 1)

	got := startWatch(t, e.membership("/cairn")).waitFor(t, 3, 5*time.Second)
	seen := map[sm.WorkerID]sm.MembershipUpdate{}
	for _, u := range got {
		seen[u.Worker] = u.MembershipUpdate
	}
	for _, id := range []sm.WorkerID{1, 2, 10} {
		if seen[id] != (sm.MembershipUpdate{Worker: id, Incarnation: uint32(id) + 100, Alive: true}) {
			t.Fatalf("initial updates %+v", got)
		}
	}
	if len(got) != 3 {
		t.Fatalf("initial updates %+v, want exactly workers 1, 2 and 10", got)
	}
	ws, err := agents.Workers(context.Background())
	if err != nil || len(ws) != 3 || ws[1] != 101 || ws[2] != 102 || ws[10] != 110 {
		t.Fatalf("Workers() = %v, %v", ws, err)
	}
}

// While etcd is unreachable no lease can be renewed and leases run out
// inside etcd, but the watcher must not guess at that: it reports nothing
// until etcd answers again, so routers keep routing with their last view,
// and then it reports what etcd says.
func TestIntegrationEtcdOutageKeepsTheLastView(t *testing.T) {
	e := startEtcd(t)
	p := etcdtest.StartProxy(t, e.ClientAddr())
	agents, router := e.membershipAt("/cairn", "http://"+p.Addr()), e.membershipAt("/cairn", "http://"+p.Addr())
	w := startWatch(t, router)
	renew(t, agents, 1, 1)
	w.waitFor(t, 1, 5*time.Second)

	p.Cut()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	if err := agents.Renew(ctx, sm.LeaseRenew{Worker: 1, Incarnation: 1}); err == nil {
		t.Fatal("renewal succeeded with etcd unreachable")
	}
	cancel()
	time.Sleep(2 * testTTL) // the lease expires inside etcd meanwhile
	if got := w.snapshot(); len(got) != 1 {
		t.Fatalf("updates while etcd was unreachable %+v, want none after the first", got)
	}
	healed := time.Now()
	p.Heal()

	// The agent keeps renewing; its old lease is gone, so it takes a new one.
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) && len(w.snapshot()) < 3 {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := agents.Renew(ctx, sm.LeaseRenew{Worker: 1, Incarnation: 1}); err != nil {
			t.Logf("renewal after the outage: %v", err)
		}
		cancel()
		time.Sleep(testTTL / 4)
	}
	got := w.snapshot()
	want := []sm.MembershipUpdate{{Worker: 1, Incarnation: 1, Alive: true}, {Worker: 1, Incarnation: 1}, {Worker: 1, Incarnation: 1, Alive: true}}
	if len(got) != len(want) {
		t.Fatalf("updates %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i].MembershipUpdate != want[i] {
			t.Fatalf("updates %+v, want %+v", got, want)
		}
	}
	if got[1].at.Before(healed) {
		t.Fatalf("expiry reported at %v, before etcd was reachable again at %v", got[1].at, healed)
	}
}

func TestIntegrationEtcdShardMapEpochsOnlyIncrease(t *testing.T) {
	e := startEtcd(t)
	m := e.membership("/cairn")
	ctx := context.Background()
	if err := m.PublishShardMap(ctx, testMap(t, 2)); err != nil {
		t.Fatal(err)
	}
	for _, epoch := range []uint64{1, 2} {
		var se *StaleEpochError
		if err := m.PublishShardMap(ctx, testMap(t, epoch)); !errors.As(err, &se) || se.Stored != 2 {
			t.Fatalf("publishing epoch %d over epoch 2: %v", epoch, err)
		}
	}

	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	epochs := make(chan uint64, 8)
	done := make(chan error, 1)
	go func() {
		done <- m.WatchShardMap(wctx, func(s ShardMap) { epochs <- s.Map.Epoch() })
	}()
	if got := <-epochs; got != 2 {
		t.Fatalf("watch began with epoch %d", got)
	}
	if err := m.PublishShardMap(ctx, testMap(t, 5)); err != nil {
		t.Fatal(err)
	}
	if got := <-epochs; got != 5 {
		t.Fatalf("next epoch %d", got)
	}

	// A record this build cannot read stops the watch with an error.
	if _, err := m.cli.Put(ctx, "/cairn/shardmap", `{"schema":"cairn.shardmap/v9","epoch":6}`); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil || errors.Is(err, context.Canceled) {
			t.Fatalf("watch ended with %v, want a schema error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("watch kept running after an unreadable shard map")
	}
}

func TestIntegrationEtcdAnnouncementsLastAsLongAsTheirOwner(t *testing.T) {
	e := startEtcd(t)
	m := e.membership("/cairn")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	a := Announcement{Kind: "replica", Node: "s0r1", Addr: "127.0.0.1:7001", MapEpoch: 3}
	go func() { done <- m.Announce(ctx, a, testTTL) }()

	waitAnnounced := func(want int) []Announcement {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
			got, err := m.Announcements(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if len(got) == want {
				return got
			}
		}
		t.Fatalf("announcements did not reach %d", want)
		return nil
	}
	if got := waitAnnounced(1); got[0] != a {
		t.Fatalf("announced %+v", got)
	}
	// Kept alive well past its time-to-live.
	time.Sleep(2 * testTTL)
	waitAnnounced(1)

	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Announce returned %v", err)
	}
	waitAnnounced(0) // revoked on the way out, not left to expire

	// etcd raises a 1 s lease to its 2 s minimum; that must be refused,
	// not silently accepted.
	err := m.Announce(context.Background(), a, time.Second)
	var te *LeaseTTLError
	if !errors.As(err, &te) || te.Granted != 2*time.Second {
		t.Fatalf("1 s announcement lease: %v", err)
	}
	t.Logf("etcd's answer to a 1 s lease: %v", err)
}

func TestIntegrationEtcdRefusesARaisedWorkerLease(t *testing.T) {
	e := startEtcd(t)
	cli := e.membership("/cairn").cli
	m, err := NewEtcd(cli, EtcdConfig{Prefix: "/cairn", WorkerTTL: time.Second, CallTimeout: 2 * time.Second}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	err = m.Renew(context.Background(), sm.LeaseRenew{Worker: 1, Incarnation: 1})
	if _, ok := errors.AsType[*LeaseTTLError](err); !ok {
		t.Fatalf("renewing with a 1 s lease: %v", err)
	}
	if resp, gerr := cli.Get(context.Background(), "/cairn/workers/", clientv3.WithPrefix()); gerr != nil || len(resp.Kvs) != 0 {
		t.Fatalf("worker registered despite the refused lease: %v %v", resp, gerr)
	}
}

// A worker record this build cannot read stops the watch at once, whether
// it is found by the first listing or arrives later.
func TestIntegrationEtcdUnreadableWorkerRecordStopsTheWatch(t *testing.T) {
	e := startEtcd(t)
	m := e.membership("/cairn")
	if _, err := m.cli.Put(context.Background(), "/cairn/workers/9", "{not json"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := m.WatchWorkers(ctx, func(sm.MembershipUpdate) {})
	if err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WatchWorkers returned %v, want an error naming the record", err)
	}
}

func TestIntegrationEtcdProbeFailsWhileUnreachable(t *testing.T) {
	e := startEtcd(t)
	p := etcdtest.StartProxy(t, e.ClientAddr())
	m := e.membershipAt("/cairn", "http://"+p.Addr())
	if err := m.Probe(context.Background()); err != nil {
		t.Fatalf("probe of a healthy etcd: %v", err)
	}
	p.Cut()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := m.Probe(ctx); err == nil {
		t.Fatal("probe succeeded with etcd unreachable")
	}
}
