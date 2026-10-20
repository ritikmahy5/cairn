package membership

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/ritikmahy5/cairn/internal/sm"
)

// Etcd keeps leases, the shard map and announcements in etcd. Only control
// metadata goes there: nothing on the path of a request or a cache event
// touches etcd, and components work from what they last saw when it is
// unavailable.
type Etcd struct {
	cli     *clientv3.Client
	prefix  string
	ttl     time.Duration // worker lease time-to-live
	timeout time.Duration // bound on each etcd call
	log     *slog.Logger
	owned   bool // the client was opened by Connect

	mu      sync.Mutex
	workers map[sm.WorkerID]*workerLease
}

type workerLease struct {
	incarnation uint32
	id          clientv3.LeaseID
}

// EtcdConfig configures an Etcd.
type EtcdConfig struct {
	Prefix      string        // key prefix, e.g. "/cairn"
	WorkerTTL   time.Duration // worker lease time-to-live; whole seconds
	CallTimeout time.Duration // bound on each etcd call
}

var _ Membership = (*Etcd)(nil)
var _ ShardMapSource = (*Etcd)(nil)

// NewEtcd returns membership stored through cli.
func NewEtcd(cli *clientv3.Client, cfg EtcdConfig, log *slog.Logger) (*Etcd, error) {
	switch {
	case cfg.Prefix == "" || cfg.Prefix[0] != '/' || cfg.Prefix[len(cfg.Prefix)-1] == '/':
		return nil, fmt.Errorf("membership: prefix %q must start with '/' and not end with one", cfg.Prefix)
	case cfg.CallTimeout <= 0:
		return nil, fmt.Errorf("membership: call timeout must be positive, got %v", cfg.CallTimeout)
	}
	if _, err := ttlSeconds(cfg.WorkerTTL); err != nil {
		return nil, err
	}
	return &Etcd{cli: cli, prefix: cfg.Prefix, ttl: cfg.WorkerTTL, timeout: cfg.CallTimeout, log: log,
		workers: map[sm.WorkerID]*workerLease{}}, nil
}

// LeaseTTLError reports a lease time-to-live that etcd cannot honour.
// Retrying does not help; the configuration must change.
type LeaseTTLError struct {
	Requested time.Duration
	Granted   time.Duration // zero if the request was never sent
}

func (e *LeaseTTLError) Error() string {
	if e.Granted == 0 {
		return fmt.Sprintf("membership: etcd lease time-to-live must be a whole number of seconds, got %v", e.Requested)
	}
	return fmt.Sprintf("membership: asked etcd for a %v lease and was granted %v; etcd's minimum lease "+
		"time-to-live is 1.5 election timeouts, so raise the lease time-to-live or lower etcd's election timeout",
		e.Requested, e.Granted)
}

// Connect returns membership kept in the etcd cluster at endpoints. Close
// releases the connection.
func Connect(endpoints []string, cfg EtcdConfig, log *slog.Logger) (*Etcd, error) {
	if len(endpoints) == 0 {
		return nil, fmt.Errorf("membership: no etcd endpoints")
	}
	cli, err := clientv3.New(clientv3.Config{Endpoints: endpoints, DialTimeout: cfg.CallTimeout})
	if err != nil {
		return nil, fmt.Errorf("membership: connect to etcd at %v: %w", endpoints, err)
	}
	e, err := NewEtcd(cli, cfg, log)
	if err != nil {
		_ = cli.Close()
		return nil, err
	}
	e.owned = true
	return e, nil
}

// Close closes the etcd connection if Connect opened it.
func (e *Etcd) Close() error {
	if e.owned {
		return e.cli.Close()
	}
	return nil
}

// Probe reads one key of the worker records, which succeeds only while
// etcd has a leader and is reachable.
func (e *Etcd) Probe(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(clientv3.WithRequireLeader(ctx), e.timeout)
	defer cancel()
	_, err := e.cli.Get(ctx, e.prefix+workersDir, clientv3.WithPrefix(), clientv3.WithLimit(1), clientv3.WithKeysOnly())
	return err
}

// Workers returns the live workers and their incarnations.
func (e *Etcd) Workers(ctx context.Context) (map[sm.WorkerID]uint32, error) {
	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	resp, err := e.cli.Get(ctx, e.prefix+workersDir, clientv3.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("membership: list workers: %w", err)
	}
	out := make(map[sm.WorkerID]uint32, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		w, rec, err := e.decodeWorkerKV(kv)
		if err != nil {
			return nil, err
		}
		out[w] = rec.Incarnation
	}
	return out, nil
}

// etcd grants leases in whole seconds.
func ttlSeconds(ttl time.Duration) (int64, error) {
	if ttl < time.Second || ttl%time.Second != 0 {
		return 0, &LeaseTTLError{Requested: ttl}
	}
	return int64(ttl / time.Second), nil
}

// grant creates a lease and checks that etcd kept the requested
// time-to-live: etcd silently raises any TTL below a minimum derived from
// its election timeout, which would make expiry slower than configured.
func (e *Etcd) grant(ctx context.Context, ttl time.Duration) (clientv3.LeaseID, error) {
	secs, err := ttlSeconds(ttl)
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	g, err := e.cli.Grant(ctx, secs)
	if err != nil {
		return 0, fmt.Errorf("membership: grant lease: %w", err)
	}
	if g.TTL != secs {
		e.revoke(g.ID)
		return 0, &LeaseTTLError{Requested: ttl, Granted: time.Duration(g.TTL) * time.Second}
	}
	return g.ID, nil
}

// revoke ends a lease, deleting the keys attached to it. Failure only
// delays their removal until the lease expires, so it is logged.
func (e *Etcd) revoke(id clientv3.LeaseID) {
	ctx, cancel := context.WithTimeout(context.Background(), e.timeout)
	defer cancel()
	if _, err := e.cli.Revoke(ctx, id); err != nil && !errors.Is(err, rpctypes.ErrLeaseNotFound) {
		e.log.Warn("could not revoke lease; its keys remain until it expires", "lease", int64(id), "err", err)
	}
}

// Renew renews a worker's lease, with the same rules as the simulator's
// Registry: a renewal from an older incarnation is ignored, and a new
// incarnation, or a renewal after the lease expired, starts a new lease.
func (e *Etcd) Renew(ctx context.Context, r sm.LeaseRenew) error {
	e.mu.Lock()
	l := e.workers[r.Worker]
	e.mu.Unlock()
	switch {
	case l != nil && r.Incarnation < l.incarnation:
		return nil
	case l != nil && r.Incarnation == l.incarnation:
		kctx, cancel := context.WithTimeout(ctx, e.timeout)
		_, err := e.cli.KeepAliveOnce(kctx, l.id)
		cancel()
		if err == nil {
			return nil
		}
		if !errors.Is(err, rpctypes.ErrLeaseNotFound) {
			return fmt.Errorf("membership: renew worker %d: %w", r.Worker, err)
		}
		// The lease expired and the worker was declared dead; it comes
		// back with a new lease.
	}
	id, err := e.grant(ctx, e.ttl)
	if err != nil {
		return fmt.Errorf("membership: worker %d: %w", r.Worker, err)
	}
	val, err := json.Marshal(workerRecord{Incarnation: r.Incarnation})
	if err != nil {
		return err
	}
	pctx, cancel := context.WithTimeout(ctx, e.timeout)
	_, err = e.cli.Put(pctx, workerKey(e.prefix, r.Worker), string(val), clientv3.WithLease(id))
	cancel()
	if err != nil {
		e.revoke(id)
		return fmt.Errorf("membership: register worker %d: %w", r.Worker, err)
	}
	e.mu.Lock()
	e.workers[r.Worker] = &workerLease{incarnation: r.Incarnation, id: id}
	e.mu.Unlock()
	// The key now belongs to the new lease, so ending the old one does not
	// delete it.
	if l != nil {
		e.revoke(l.id)
	}
	return nil
}

// WatchWorkers lists the live workers, then follows changes. When the
// watch breaks (etcd unreachable, history compacted) it lists again and
// reports only the differences, so watchers keep their last view while
// etcd is down instead of declaring everyone dead.
func (e *Etcd) WatchWorkers(ctx context.Context, fn func(sm.MembershipUpdate)) error {
	known := map[sm.WorkerID]uint32{} // live workers and their incarnations
	for {
		rev, err := e.listWorkers(ctx, known, fn)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if _, bad := errors.AsType[*recordError](err); bad {
				return err // retrying cannot make a record readable
			}
			e.log.Warn("cannot list workers; keeping the last known view", "err", err)
			if !sleep(ctx, time.Second) {
				return ctx.Err()
			}
			continue
		}
		wch := e.cli.Watch(clientv3.WithRequireLeader(ctx), e.prefix+workersDir,
			clientv3.WithPrefix(), clientv3.WithPrevKV(), clientv3.WithRev(rev+1))
		for resp := range wch {
			if err := resp.Err(); err != nil {
				if ctx.Err() == nil {
					e.log.Warn("worker watch ended; listing again", "err", err)
				}
				break
			}
			for _, ev := range resp.Events {
				if err := e.workerEvent(ev, known, fn); err != nil {
					return err
				}
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (e *Etcd) listWorkers(ctx context.Context, known map[sm.WorkerID]uint32, fn func(sm.MembershipUpdate)) (int64, error) {
	gctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	resp, err := e.cli.Get(gctx, e.prefix+workersDir, clientv3.WithPrefix())
	if err != nil {
		return 0, err
	}
	seen := map[sm.WorkerID]bool{}
	for _, kv := range resp.Kvs {
		w, rec, err := e.decodeWorkerKV(kv)
		if err != nil {
			return 0, err
		}
		seen[w] = true
		if inc, ok := known[w]; !ok || inc != rec.Incarnation {
			known[w] = rec.Incarnation
			fn(sm.MembershipUpdate{Worker: w, Incarnation: rec.Incarnation, Alive: true})
		}
	}
	for _, w := range sortedWorkers(known) {
		if !seen[w] {
			fn(sm.MembershipUpdate{Worker: w, Incarnation: known[w]})
			delete(known, w)
		}
	}
	return resp.Header.Revision, nil
}

func (e *Etcd) workerEvent(ev *clientv3.Event, known map[sm.WorkerID]uint32, fn func(sm.MembershipUpdate)) error {
	switch ev.Type {
	case mvccpb.PUT:
		w, rec, err := e.decodeWorkerKV(ev.Kv)
		if err != nil {
			return err
		}
		known[w] = rec.Incarnation
		fn(sm.MembershipUpdate{Worker: w, Incarnation: rec.Incarnation, Alive: true})
	case mvccpb.DELETE:
		w, err := parseWorkerKey(e.prefix, string(ev.Kv.Key))
		if err != nil {
			return err
		}
		inc, ok := known[w]
		if ev.PrevKv != nil {
			if _, rec, err := e.decodeWorkerKV(ev.PrevKv); err == nil {
				inc, ok = rec.Incarnation, true
			}
		}
		if ok {
			delete(known, w)
			fn(sm.MembershipUpdate{Worker: w, Incarnation: inc})
		}
	}
	return nil
}

func (e *Etcd) decodeWorkerKV(kv *mvccpb.KeyValue) (sm.WorkerID, workerRecord, error) {
	w, err := parseWorkerKey(e.prefix, string(kv.Key))
	if err != nil {
		return 0, workerRecord{}, &recordError{err}
	}
	rec, err := decodeWorker(string(kv.Key), kv.Value)
	if err != nil {
		return 0, workerRecord{}, &recordError{err}
	}
	return w, rec, nil
}

// recordError is a record in etcd this build cannot read.
type recordError struct{ err error }

func (e *recordError) Error() string { return e.err.Error() }
func (e *recordError) Unwrap() error { return e.err }

// StaleEpochError is returned when publishing a shard map whose epoch is
// not higher than the one already stored.
type StaleEpochError struct {
	Stored, Offered uint64
}

func (e *StaleEpochError) Error() string {
	return fmt.Sprintf("membership: shard map epoch %d is not newer than the stored epoch %d", e.Offered, e.Stored)
}

// PublishShardMap stores s if its epoch is higher than the stored map's.
// The check and the write are one transaction, so two publishers cannot
// both succeed with the same epoch.
func (e *Etcd) PublishShardMap(ctx context.Context, s ShardMap) error {
	val, err := EncodeShardMap(s)
	if err != nil {
		return err
	}
	key := e.prefix + shardMapAt
	for {
		cctx, cancel := context.WithTimeout(ctx, e.timeout)
		cur, err := e.cli.Get(cctx, key)
		cancel()
		if err != nil {
			return fmt.Errorf("membership: read shard map: %w", err)
		}
		cmp := clientv3.Compare(clientv3.Version(key), "=", 0)
		if len(cur.Kvs) == 1 {
			old, err := DecodeShardMap(cur.Kvs[0].Value)
			if err != nil {
				return err
			}
			if s.Map.Epoch() <= old.Map.Epoch() {
				return &StaleEpochError{Stored: old.Map.Epoch(), Offered: s.Map.Epoch()}
			}
			cmp = clientv3.Compare(clientv3.ModRevision(key), "=", cur.Kvs[0].ModRevision)
		}
		cctx, cancel = context.WithTimeout(ctx, e.timeout)
		txn, err := e.cli.Txn(cctx).If(cmp).Then(clientv3.OpPut(key, string(val))).Commit()
		cancel()
		if err != nil {
			return fmt.Errorf("membership: write shard map: %w", err)
		}
		if txn.Succeeded {
			return nil
		}
		// Another publisher wrote first; compare against its map.
	}
}

// WatchShardMap reports the stored shard map and each later one with a
// higher epoch. A record this build cannot read is an error: a component
// must not route with a map it does not understand.
func (e *Etcd) WatchShardMap(ctx context.Context, fn func(ShardMap)) error {
	key := e.prefix + shardMapAt
	var epoch uint64
	seen := false
	deliver := func(b []byte) error {
		s, err := DecodeShardMap(b)
		if err != nil {
			return err
		}
		if !seen || s.Map.Epoch() > epoch {
			seen, epoch = true, s.Map.Epoch()
			fn(s)
		}
		return nil
	}
	for {
		gctx, cancel := context.WithTimeout(ctx, e.timeout)
		resp, err := e.cli.Get(gctx, key)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			e.log.Warn("cannot read the shard map; keeping the last one", "err", err)
			if !sleep(ctx, time.Second) {
				return ctx.Err()
			}
			continue
		}
		if len(resp.Kvs) == 1 {
			if err := deliver(resp.Kvs[0].Value); err != nil {
				return err
			}
		}
		wch := e.cli.Watch(clientv3.WithRequireLeader(ctx), key, clientv3.WithRev(resp.Header.Revision+1))
		for wr := range wch {
			if err := wr.Err(); err != nil {
				if ctx.Err() == nil {
					e.log.Warn("shard map watch ended; reading again", "err", err)
				}
				break
			}
			for _, ev := range wr.Events {
				if ev.Type == mvccpb.PUT {
					if err := deliver(ev.Kv.Value); err != nil {
						return err
					}
				}
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

// Announce publishes a under a lease with the given time-to-live and keeps
// it alive until ctx ends, then removes it. If the lease is lost (etcd was
// unreachable for longer than ttl) it announces again. It returns only
// when ctx ends, or at once if a is invalid or etcd refuses the TTL.
func (e *Etcd) Announce(ctx context.Context, a Announcement, ttl time.Duration) error {
	if err := validAnnouncement(a); err != nil {
		return err
	}
	val, err := json.Marshal(a)
	if err != nil {
		return err
	}
	for {
		id, err := e.grant(ctx, ttl)
		if err == nil {
			pctx, cancel := context.WithTimeout(ctx, e.timeout)
			_, err = e.cli.Put(pctx, readyKey(e.prefix, a), string(val), clientv3.WithLease(id))
			cancel()
			if err == nil {
				err = e.keepAlive(ctx, id)
			}
			e.revoke(id)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if _, ok := errors.AsType[*LeaseTTLError](err); ok {
			return err
		}
		e.log.Warn("announcement lost; announcing again", "kind", a.Kind, "node", a.Node, "err", err)
		if !sleep(ctx, time.Second) {
			return ctx.Err()
		}
	}
}

func (e *Etcd) keepAlive(ctx context.Context, id clientv3.LeaseID) error {
	ch, err := e.cli.KeepAlive(ctx, id)
	if err != nil {
		return err
	}
	for range ch { // drained so the client never drops responses
	}
	if ctx.Err() != nil {
		return nil
	}
	return errors.New("lease keep-alive stopped")
}

// Announcements lists every component currently announced.
func (e *Etcd) Announcements(ctx context.Context) ([]Announcement, error) {
	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	resp, err := e.cli.Get(ctx, e.prefix+readyDir, clientv3.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("membership: list announcements: %w", err)
	}
	out := make([]Announcement, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		var a Announcement
		if err := json.Unmarshal(kv.Value, &a); err != nil {
			return nil, fmt.Errorf("membership: announcement %s: %w", kv.Key, err)
		}
		out = append(out, a)
	}
	sortAnnouncements(out)
	return out, nil
}

func sortedWorkers(m map[sm.WorkerID]uint32) []sm.WorkerID {
	return slices.Sorted(maps.Keys(m))
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
