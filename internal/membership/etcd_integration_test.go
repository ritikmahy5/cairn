//go:build integration

package membership

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"

	"github.com/ritikmahy5/cairn/internal/sm"
)

// The tests run a real single-member etcd in-process. Its default
// heartbeat (100 ms) and election timeout (1 s) give a minimum lease
// time-to-live of 2 s, so the worker leases here last 2 s.
const testTTL = 2 * time.Second

type testEtcd struct {
	t      *testing.T
	dir    string
	client string
	peer   string
	srv    *embed.Etcd
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().String()
}

func startEtcd(t *testing.T) *testEtcd {
	t.Helper()
	e := &testEtcd{t: t, dir: t.TempDir(), client: "http://" + freeAddr(t), peer: "http://" + freeAddr(t)}
	e.start()
	t.Cleanup(e.stop)
	return e
}

func (e *testEtcd) start() {
	e.t.Helper()
	cfg := embed.NewConfig()
	cfg.Dir = e.dir
	cfg.LogLevel = "error"
	cu, pu := mustURL(e.t, e.client), mustURL(e.t, e.peer)
	cfg.ListenClientUrls, cfg.AdvertiseClientUrls = []url.URL{cu}, []url.URL{cu}
	cfg.ListenPeerUrls, cfg.AdvertisePeerUrls = []url.URL{pu}, []url.URL{pu}
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)
	srv, err := embed.StartEtcd(cfg)
	if err != nil {
		e.t.Fatal(err)
	}
	select {
	case <-srv.Server.ReadyNotify():
	case <-time.After(30 * time.Second):
		srv.Close()
		e.t.Fatal("embedded etcd did not become ready in 30 s")
	}
	e.srv = srv
}

func (e *testEtcd) stop() {
	if e.srv != nil {
		e.srv.Close()
		e.srv = nil
	}
}

func mustURL(t *testing.T, s string) url.URL {
	t.Helper()
	u, err := url.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return *u
}

func (e *testEtcd) membership(prefix string) *Etcd {
	e.t.Helper()
	return e.membershipAt(prefix, e.client)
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
}

// proxy forwards TCP connections to etcd and can cut them all at once, so
// a test can make etcd unreachable abruptly. (Closing the embedded server
// is no outage: it drains open streams for seconds while it keeps
// expiring leases.)
type proxy struct {
	t      *testing.T
	addr   string
	target string
	mu     sync.Mutex
	l      net.Listener
	conns  []net.Conn
}

func startProxy(t *testing.T, target string) *proxy {
	t.Helper()
	p := &proxy{t: t, addr: freeAddr(t), target: target}
	p.heal()
	t.Cleanup(p.cut)
	return p
}

func (p *proxy) heal() {
	p.t.Helper()
	l, err := net.Listen("tcp", p.addr)
	if err != nil {
		p.t.Fatal(err)
	}
	p.mu.Lock()
	p.l = l
	p.mu.Unlock()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			u, err := net.Dial("tcp", p.target)
			if err != nil {
				_ = c.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, c, u)
			p.mu.Unlock()
			go func() { _, _ = io.Copy(u, c); _ = u.Close() }()
			go func() { _, _ = io.Copy(c, u); _ = c.Close() }()
		}
	}()
}

func (p *proxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.l != nil {
		_ = p.l.Close()
		p.l = nil
	}
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}

// While etcd is unreachable no lease can be renewed and leases run out
// inside etcd, but the watcher must not guess at that: it reports nothing
// until etcd answers again, so routers keep routing with their last view,
// and then it reports what etcd says.
func TestIntegrationEtcdOutageKeepsTheLastView(t *testing.T) {
	e := startEtcd(t)
	p := startProxy(t, strings.TrimPrefix(e.client, "http://"))
	agents, router := e.membershipAt("/cairn", "http://"+p.addr), e.membershipAt("/cairn", "http://"+p.addr)
	w := startWatch(t, router)
	renew(t, agents, 1, 1)
	w.waitFor(t, 1, 5*time.Second)

	p.cut()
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
	p.heal()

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
