// Package agent implements the agent that runs next to each serving worker.
//
// The agent consumes the worker's cache events, turns the engine's block
// hashes into canonical block keys (derived from token IDs, so they do not
// depend on the engine's hashing), keeps the worker's resident set, and
// ships the resulting mutations to the index replicas that own them:
//
//   - every mutation gets the next op version of this worker incarnation;
//   - mutations are grouped per owning shard into one stream, numbered
//     1, 2, 3, ... without gaps, and flushed as a batch when MaxBatch are
//     waiting or BatchDelay after the first, whichever comes first;
//   - each batch is sent to every replica of the shard and kept in a bounded
//     replay buffer until all of them acknowledge it. A replica that
//     reports a gap gets the missing batches again. A replica that stays
//     silent longer than its retransmission timeout is sent the newest
//     batch as a probe: a replica that lost earlier batches answers it with
//     a gap report, so even a lost final batch is recovered, while one that
//     is only busy gets one extra batch, not the whole buffer again. The
//     timeout follows the measured acknowledgement delay and doubles while
//     probes go unanswered (as TCP's does), so a replica that falls behind
//     is not buried under copies of what it has yet to read;
//   - what replay cannot repair, anti-entropy does: every AntiEntropyEvery,
//     and at once when a replica asks for batches already gone from the
//     buffer, the agent offers each replica bucket digests of the worker's
//     resident keys it owns, and answers with a snapshot of the buckets
//     the replica finds different.
//
// When the worker's cache is cleared, or the agent misses engine events
// and so can no longer trust its resident set, the agent starts a new
// incarnation of the worker: a higher worker epoch, empty streams and an
// empty resident set. It announces the new epoch to every replica at once
// (an empty digest offer), which makes the old incarnation's entries dead,
// and renews the lease under it, which tells routers to ignore them. Until
// the worker's cache refills the index knows less than the worker: lost
// reuse, never a false match.
//
// The agent is a sans-I/O state machine: it never reads a clock, starts
// goroutines or does I/O.
package agent

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/ritikmahy5/cairn/internal/digest"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// Config configures an agent.
type Config struct {
	Worker      sm.WorkerID
	WorkerEpoch uint32
	Namespace   keys.Namespace
	// SegmentLen is the number of consecutive blocks of a chain that live on
	// the shard of the segment's first key.
	SegmentLen int
	// Map is the shard map: which shard owns each segment, and the
	// replicas of each shard.
	Map *shardmap.Map
	// Routers receive load samples.
	Routers []sm.NodeID
	// Registry, if set, holds the worker's liveness lease, renewed every
	// RenewEvery with the worker epoch as its incarnation.
	Registry   sm.NodeID
	RenewEvery time.Duration

	MaxBatch     int
	BatchDelay   time.Duration
	ReplayBuffer int // batches kept per stream for replay
	// RetransmitAfter is the shortest wait for an acknowledgement before a
	// replica is probed, and RetransmitMax the longest; in between, the
	// wait follows the measured acknowledgement delay and doubles while
	// probes go unanswered. Zero RetransmitMax means 1 s, or RetransmitAfter
	// if that is longer.
	RetransmitAfter, RetransmitMax time.Duration
	// AntiEntropyEvery is how often digests are offered to every replica;
	// zero turns anti-entropy off, leaving replay as the only repair.
	AntiEntropyEvery time.Duration
}

// Validate reports invalid settings.
func (c Config) Validate() error {
	switch {
	case c.SegmentLen < 1:
		return fmt.Errorf("agent: segment length must be at least 1, got %d", c.SegmentLen)
	case c.Map == nil:
		return fmt.Errorf("agent: no shard map")
	case c.Registry != "" && c.RenewEvery <= 0:
		return fmt.Errorf("agent: lease renewal interval must be positive, got %v", c.RenewEvery)
	case c.AntiEntropyEvery < 0:
		return fmt.Errorf("agent: anti-entropy interval must not be negative, got %v", c.AntiEntropyEvery)
	case c.MaxBatch < 1 || c.BatchDelay < 0 || c.ReplayBuffer < 1 || c.RetransmitAfter <= 0:
		return fmt.Errorf("agent: max batch %d, batch delay %v, replay buffer %d, retransmit %v out of range",
			c.MaxBatch, c.BatchDelay, c.ReplayBuffer, c.RetransmitAfter)
	case c.RetransmitMax != 0 && c.RetransmitMax < c.RetransmitAfter:
		return fmt.Errorf("agent: maximum retransmission timeout %v is below the minimum %v", c.RetransmitMax, c.RetransmitAfter)
	}
	return c.Namespace.Validate()
}

// EventKind is the kind of an engine cache event.
type EventKind uint8

// Engine event kinds.
const (
	BlocksStored  EventKind = iota + 1 // full blocks became cached
	BlocksRemoved                      // cached blocks were evicted
	AllCleared                         // the whole cache was dropped
)

// EngineEvent is one cache event from the serving engine, in the engine's
// own terms: blocks are named by the engine's hashes.
type EngineEvent struct {
	Kind EventKind
	// BlockHashes are the engine's hashes of the blocks, in chain order for
	// BlocksStored.
	BlockHashes []uint64
	// ParentHash is the engine hash of the block before BlockHashes[0];
	// HasParent is false when the first block starts a sequence.
	ParentHash uint64
	HasParent  bool
	// TokenIDs are the tokens of the stored blocks, BlockSize per block.
	TokenIDs  []uint32
	BlockSize uint32
	Tier      uint8
	// Tenant, on a store that starts a sequence, is the LoRA adapter and
	// cache salt the engine hashed it with; nil means the agent's own
	// namespace. Later blocks of the sequence inherit their first block's.
	Tenant *Tenant
	// Seq numbers the engine's events 1, 2, 3, ... so the agent can tell
	// when it missed some; 0 means the engine does not number its events.
	Seq uint64
}

// Tenant is what, besides the model, separates one engine request's cache
// from another's. Blocks of different tenants never match, so each tenant
// gets its own namespace: the agent's with LoRAID and TenantSalt replaced.
type Tenant struct {
	LoRA string
	Salt []byte
}

type block struct {
	key   keys.BlockKey
	ns    keys.NamespaceID
	depth uint32
	head  keys.BlockKey // first key of the block's segment
	tier  uint8
}

type replicaState struct {
	acked    uint64  // highest acknowledged sequence number
	lastSent sm.Time // last send of an unacknowledged batch, or of an ack's progress
	// The retransmission timeout: smoothed acknowledgement delay and its
	// variation, measured only on batches sent once (an acknowledgement of
	// a resent batch could be for either copy); rto is the current timeout,
	// doubled by each probe until a fresh measurement.
	srtt, rttvar, rto time.Duration
	measured          bool
	resentThrough     uint64 // highest sequence number ever resent to this replica
}

type stream struct {
	epoch        uint64 // the shard map the stream belongs to
	shard        shardmap.Shard
	nextSeq      uint64
	pending      []sm.Mutation
	pendingSince sm.Time
	buffer       []*sm.MutationBatch // unacknowledged by at least one replica, in order
	sentAt       []sm.Time           // when each buffered batch was first sent
	replicas     map[sm.NodeID]*replicaState
}

// Stats counts what the agent has done.
type Stats struct {
	Events, Mutations, Batches, Retransmits, Replays uint64
	UnknownParent, UnknownBlock, InvalidEvents       uint64
	ReplayOutOfRange, BufferOverflow, StaleAcks      uint64
	DigestOffers, Snapshots, SnapshotKeys            uint64
	// EpochBumps counts new incarnations started, and EventGaps the times
	// engine events were found missing.
	EpochBumps, EventGaps uint64
}

// Plus returns the field-by-field sum of s and o.
func (s Stats) Plus(o Stats) Stats {
	return Stats{
		Events: s.Events + o.Events, Mutations: s.Mutations + o.Mutations, Batches: s.Batches + o.Batches,
		Retransmits: s.Retransmits + o.Retransmits, Replays: s.Replays + o.Replays,
		UnknownParent: s.UnknownParent + o.UnknownParent, UnknownBlock: s.UnknownBlock + o.UnknownBlock,
		InvalidEvents: s.InvalidEvents + o.InvalidEvents, ReplayOutOfRange: s.ReplayOutOfRange + o.ReplayOutOfRange,
		BufferOverflow: s.BufferOverflow + o.BufferOverflow, StaleAcks: s.StaleAcks + o.StaleAcks,
		DigestOffers: s.DigestOffers + o.DigestOffers, Snapshots: s.Snapshots + o.Snapshots,
		SnapshotKeys: s.SnapshotKeys + o.SnapshotKeys, EpochBumps: s.EpochBumps + o.EpochBumps,
		EventGaps: s.EventGaps + o.EventGaps,
	}
}

// Agent is the agent of one worker incarnation.
type Agent struct {
	cfg       Config
	ns        keys.NamespaceID
	tenants   map[string]keys.NamespaceID // by LoRA and salt
	blocks    map[uint64]block            // by engine hash
	resident  map[keys.BlockKey]uint8
	opVersion uint64
	// views holds the agent's state under each shard map it follows, oldest
	// first: one, or two while the fleet moves to a new map, when every
	// mutation goes to both.
	views     []*view
	nextRenew sm.Time // when the lease is next renewed; 0 renews at once
	nextOffer sm.Time // when digests are next offered; 0 offers at once
	engineSeq uint64  // the last engine event's sequence number
	stats     Stats
}

// view is the agent's streams and digests under one shard map.
type view struct {
	m        *shardmap.Map
	streams  map[uint32]*stream        // by shard
	digests  map[uint32]*digest.Digest // of the resident keys each shard owns
	announce bool                      // this incarnation is not yet announced to the map's replicas
}

func (a *Agent) newView(m *shardmap.Map) *view {
	v := &view{m: m, streams: map[uint32]*stream{}, digests: map[uint32]*digest.Digest{}, announce: true}
	for _, s := range m.Shards() {
		v.digests[s.ID] = &digest.Digest{}
		st := &stream{epoch: m.Epoch(), shard: s, nextSeq: 1, replicas: map[sm.NodeID]*replicaState{}}
		for _, r := range s.Replicas {
			st.replicas[r] = &replicaState{}
		}
		v.streams[s.ID] = st
	}
	// The digests start from the keys already resident, so the new map's
	// owners find them missing and ask for snapshots.
	seen := map[keys.BlockKey]bool{}
	for _, b := range a.blocks {
		if tier, ok := a.resident[b.key]; ok && !seen[b.key] {
			seen[b.key] = true
			v.digests[m.Owner(b.head).ID].Add(b.key, tier)
		}
	}
	return v
}

// view returns the view of map epoch, or nil.
func (a *Agent) view(epoch uint64) *view {
	for _, v := range a.views {
		if v.m.Epoch() == epoch {
			return v
		}
	}
	return nil
}

// eachStream calls f for every stream of every view, in map then shard
// order.
func (a *Agent) eachStream(f func(v *view, st *stream)) {
	for _, v := range a.views {
		for _, id := range slices.Sorted(maps.Keys(v.streams)) {
			f(v, v.streams[id])
		}
	}
}

// Follow starts following shard map m, whose epoch must be newer than
// every map followed: new mutations go to its owners too, and its replicas
// are offered digests at once, so each asks for the keys it now owns.
func (a *Agent) Follow(m *shardmap.Map) error {
	if newest := a.views[len(a.views)-1].m.Epoch(); m.Epoch() <= newest {
		return fmt.Errorf("agent: shard map epoch %d is not newer than %d", m.Epoch(), newest)
	}
	a.views = append(a.views, a.newView(m))
	return nil
}

// Retire stops following map epoch, once the fleet has moved off it. The
// newest map is always kept.
func (a *Agent) Retire(epoch uint64) {
	for i, v := range a.views {
		if v.m.Epoch() == epoch && i < len(a.views)-1 {
			a.views = slices.Delete(a.views, i, i+1)
			return
		}
	}
}

// Heads returns, for every resident key, the first key of its segment,
// which decides the shard that owns it. It is for audits.
func (a *Agent) Heads() map[keys.BlockKey]keys.BlockKey {
	out := map[keys.BlockKey]keys.BlockKey{}
	for _, b := range a.blocks {
		if _, ok := a.resident[b.key]; ok {
			out[b.key] = b.head
		}
	}
	return out
}

// MapEpochs returns the epochs of the maps followed, oldest first.
func (a *Agent) MapEpochs() []uint64 {
	out := make([]uint64, len(a.views))
	for i, v := range a.views {
		out[i] = v.m.Epoch()
	}
	return out
}

// New returns an agent with an empty resident set. It panics on an invalid
// config, which callers validate first.
func New(cfg Config) *Agent {
	if err := cfg.Validate(); err != nil {
		panic(err)
	}
	a := &Agent{cfg: cfg, ns: cfg.Namespace.ID(), tenants: map[string]keys.NamespaceID{}}
	a.reset()
	return a
}

// reset empties the agent for a new incarnation of the worker.
func (a *Agent) reset() {
	followed := []*shardmap.Map{a.cfg.Map}
	if len(a.views) > 0 {
		followed = followed[:0]
		for _, v := range a.views {
			followed = append(followed, v.m)
		}
	}
	a.blocks, a.resident = map[uint64]block{}, map[keys.BlockKey]uint8{}
	a.views = nil
	for _, m := range followed {
		a.views = append(a.views, a.newView(m))
	}
}

// bump starts a new incarnation of the worker with nothing resident: the
// index drops the old incarnation's entries as soon as it hears of the new
// one, which the next Tick announces at once and renews the lease under.
func (a *Agent) bump() {
	a.cfg.WorkerEpoch++
	a.stats.EpochBumps++
	a.reset()
	a.nextRenew = 0
}

// EngineSeq returns the sequence number of the last numbered engine event
// the agent processed.
func (a *Agent) EngineSeq() uint64 { return a.engineSeq }

// WorkerEpoch returns the worker incarnation the agent speaks for.
func (a *Agent) WorkerEpoch() uint32 { return a.cfg.WorkerEpoch }

// Stats returns the agent's counters.
func (a *Agent) Stats() Stats { return a.stats }

// Resident returns a copy of the worker's resident set as the agent knows it:
// canonical key to tier.
func (a *Agent) Resident() map[keys.BlockKey]uint8 { return maps.Clone(a.resident) }

func (a *Agent) streamID(st *stream) sm.StreamID {
	return sm.StreamID{Worker: a.cfg.Worker, WorkerEpoch: a.cfg.WorkerEpoch, Shard: st.shard.ID, MapEpoch: st.epoch}
}

// OnEngineEvent processes one cache event and returns the batches to send.
func (a *Agent) OnEngineEvent(now sm.Time, ev EngineEvent) []sm.Envelope {
	a.stats.Events++
	if ev.Seq != 0 {
		if ev.Seq != a.engineSeq+1 && a.engineSeq != 0 {
			// Events were lost: the resident set may be wrong in ways no
			// later event reveals, so start over cold.
			a.stats.EventGaps++
			a.bump()
		}
		a.engineSeq = ev.Seq
	}
	var out []sm.Envelope
	switch ev.Kind {
	case BlocksStored:
		out = a.stored(now, ev)
	case BlocksRemoved:
		for _, h := range ev.BlockHashes {
			b, ok := a.blocks[h]
			if !ok {
				a.stats.UnknownBlock++
				continue
			}
			delete(a.blocks, h)
			out = append(out, a.remove(now, b)...)
		}
	case AllCleared:
		// One new incarnation instead of a delete per block: replicas drop
		// the old incarnation's entries together, however many there were.
		a.bump()
	default:
		a.stats.InvalidEvents++
	}
	return out
}

func (a *Agent) stored(now sm.Time, ev EngineEvent) []sm.Envelope {
	bs := int(ev.BlockSize)
	if ev.BlockSize != a.cfg.Namespace.BlockSize || len(ev.TokenIDs) != bs*len(ev.BlockHashes) {
		a.stats.InvalidEvents++
		return nil
	}
	parent := block{ns: a.namespace(ev.Tenant)}
	if ev.HasParent {
		p, ok := a.blocks[ev.ParentHash]
		if !ok {
			// Without the parent's canonical key the chain cannot be
			// continued; the blocks are not indexed.
			a.stats.UnknownParent++
			return nil
		}
		parent = p
	}
	var out []sm.Envelope
	for i, h := range ev.BlockHashes {
		b := block{tier: ev.Tier, ns: parent.ns}
		b.key = keys.DeriveKey(b.ns, parent.key, ev.TokenIDs[i*bs:(i+1)*bs], nil)
		if ev.HasParent || i > 0 {
			b.depth = parent.depth + 1
		}
		b.head = parent.head
		if int(b.depth)%a.cfg.SegmentLen == 0 {
			b.head = b.key
		}
		a.blocks[h] = b
		if tier, ok := a.resident[b.key]; !ok || tier != b.tier {
			for _, v := range a.views {
				d := v.digests[v.m.Owner(b.head).ID]
				if ok {
					d.Remove(b.key, tier)
				}
				d.Add(b.key, b.tier)
			}
			a.resident[b.key] = b.tier
			out = append(out, a.add(now, b, sm.OpPut)...)
		}
		parent = b
	}
	return out
}

// namespace returns the namespace of a sequence stored for tenant t.
func (a *Agent) namespace(t *Tenant) keys.NamespaceID {
	if t == nil {
		return a.ns
	}
	k := strconv.Itoa(len(t.LoRA)) + ":" + t.LoRA + string(t.Salt)
	id, ok := a.tenants[k]
	if !ok {
		n := a.cfg.Namespace
		n.LoRAID, n.TenantSalt = t.LoRA, t.Salt
		id = n.ID()
		a.tenants[k] = id
	}
	return id
}

// remove deletes b from the resident set, if it is there, and queues the
// delete.
func (a *Agent) remove(now sm.Time, b block) []sm.Envelope {
	if tier, ok := a.resident[b.key]; ok {
		for _, v := range a.views {
			v.digests[v.m.Owner(b.head).ID].Remove(b.key, tier)
		}
		delete(a.resident, b.key)
	}
	return a.add(now, b, sm.OpDel)
}

// add queues one mutation for its owning shard under every map followed
// and flushes a shard's batch if it is full.
func (a *Agent) add(now sm.Time, b block, op sm.Op) []sm.Envelope {
	a.opVersion++
	a.stats.Mutations++
	var out []sm.Envelope
	for _, v := range a.views {
		st := v.streams[v.m.Owner(b.head).ID]
		if len(st.pending) == 0 {
			st.pendingSince = now
		}
		st.pending = append(st.pending, sm.Mutation{
			Key: b.key, Namespace: b.ns, Depth: b.depth, OpVersion: a.opVersion, Op: op, Tier: b.tier,
		})
		if len(st.pending) >= a.cfg.MaxBatch || a.cfg.BatchDelay == 0 {
			out = append(out, a.flush(now, st)...)
		}
	}
	return out
}

func (a *Agent) flush(now sm.Time, st *stream) []sm.Envelope {
	b := &sm.MutationBatch{Stream: a.streamID(st), FirstSeq: st.nextSeq, Mutations: st.pending}
	st.nextSeq += uint64(len(st.pending))
	st.pending = nil
	a.stats.Batches++
	st.buffer, st.sentAt = append(st.buffer, b), append(st.sentAt, now)
	if len(st.buffer) > a.cfg.ReplayBuffer {
		// A replica that still needs the oldest batch must recover by other
		// means (digest comparison and snapshots).
		st.buffer, st.sentAt = slices.Delete(st.buffer, 0, 1), slices.Delete(st.sentAt, 0, 1)
		a.stats.BufferOverflow++
	}
	out := make([]sm.Envelope, 0, len(st.shard.Replicas))
	for _, r := range st.shard.Replicas {
		rs := st.replicas[r]
		if rs.acked == b.FirstSeq-1 {
			rs.lastSent = now // the replica was fully caught up: restart its timer
		}
		out = append(out, sm.Envelope{To: r, Msg: b})
	}
	return out
}

// Handle processes a message from a replica.
func (a *Agent) Handle(now sm.Time, from sm.NodeID, m sm.Message) []sm.Envelope {
	switch m := m.(type) {
	case *sm.Ack:
		return a.acked(now, from, m)
	case *sm.SnapshotRequest:
		return a.snapshot(from, m)
	}
	panic(fmt.Sprintf("agent: cannot handle %T", m))
}

func (a *Agent) acked(now sm.Time, from sm.NodeID, ack *sm.Ack) []sm.Envelope {
	v := a.view(ack.Stream.MapEpoch)
	var st *stream
	if v != nil {
		st = v.streams[ack.Stream.Shard]
	}
	if st == nil || ack.Stream != a.streamID(st) {
		a.stats.StaleAcks++ // another incarnation's or a retired shard map's stream
		return nil
	}
	rs := st.replicas[from]
	if rs == nil {
		a.stats.StaleAcks++
		return nil
	}
	if ack.Watermark > rs.acked {
		a.measure(now, st, rs, ack.Watermark)
		rs.acked = ack.Watermark
		rs.lastSent = now
		a.trim(st)
	}
	if !ack.NeedsReplay {
		return nil
	}
	a.stats.Replays++
	rs.lastSent = now
	out := a.resend(st, from, ack.ReplayFrom)
	rs.resentThrough = st.nextSeq - 1
	oldest := st.nextSeq // the oldest sequence number still in the buffer
	if len(st.buffer) > 0 {
		oldest = st.buffer[0].FirstSeq
	}
	if ack.ReplayFrom < oldest {
		// Part of the gap has left the buffer: only a digest comparison and
		// snapshot can repair the replica now.
		a.stats.ReplayOutOfRange++
		if a.cfg.AntiEntropyEvery > 0 {
			if len(st.pending) > 0 {
				out = append(out, a.flush(now, st)...)
			}
			out = append(out, a.offer(v, st, from))
		}
	}
	return out
}

// offer returns a digest offer of stream st's keys to replica to. The
// digest already counts the stream's pending mutations, so the caller
// flushes them first: the offer must describe exactly the mutations up to
// its HighSeq, or a replica that has applied all of them still finds it
// different and asks for a snapshot it does not need.
func (a *Agent) offer(v *view, st *stream, to sm.NodeID) sm.Envelope {
	a.stats.DigestOffers++
	d := *v.digests[st.shard.ID]
	return sm.Envelope{To: to, Msg: &sm.DigestOffer{Stream: a.streamID(st), OpVersion: a.opVersion,
		HighSeq: st.nextSeq - 1, Buckets: &d}}
}

// snapshot answers a replica's request with the resident keys of the
// requested buckets that its shard owns, in key order.
func (a *Agent) snapshot(from sm.NodeID, req *sm.SnapshotRequest) []sm.Envelope {
	v := a.view(req.Stream.MapEpoch)
	if v == nil || v.streams[req.Stream.Shard] == nil || req.Stream != a.streamID(v.streams[req.Stream.Shard]) {
		a.stats.StaleAcks++ // asked about another incarnation's or a retired shard map's stream
		return nil
	}
	want := make(map[int]bool, len(req.Buckets))
	for _, b := range req.Buckets {
		want[int(b)] = true
	}
	seen := map[keys.BlockKey]bool{}
	var ms []sm.Mutation
	for _, b := range a.blocks {
		tier, resident := a.resident[b.key]
		if !resident || seen[b.key] || !want[digest.Bucket(b.key)] || v.m.Owner(b.head).ID != req.Stream.Shard {
			continue
		}
		seen[b.key] = true
		ms = append(ms, sm.Mutation{Key: b.key, Namespace: b.ns, Depth: b.depth, OpVersion: a.opVersion, Op: sm.OpPut, Tier: tier})
	}
	slices.SortFunc(ms, func(x, y sm.Mutation) int { return bytes.Compare(x.Key[:], y.Key[:]) })
	a.stats.Snapshots++
	a.stats.SnapshotKeys += uint64(len(ms))
	return []sm.Envelope{{To: from, Msg: &sm.Snapshot{Stream: req.Stream, OpVersion: a.opVersion, HighSeq: req.HighSeq,
		Buckets: slices.Clone(req.Buckets), Mutations: ms}}}
}

// Backlog reports the mutations not yet delivered: pending are waiting to
// be batched, and unacked have been sent but not yet acknowledged by every
// replica of their shard. A backlog that keeps growing means the index
// cannot keep up with this agent.
func (a *Agent) Backlog() (pending, unacked uint64) {
	a.eachStream(func(_ *view, st *stream) {
		pending += uint64(len(st.pending))
		low := st.nextSeq - 1
		for _, rs := range st.replicas {
			low = min(low, rs.acked)
		}
		unacked += st.nextSeq - 1 - low
	})
	return pending, unacked
}

// measure updates a replica's retransmission timeout from the delay of the
// acknowledgement of watermark, as TCP does (RFC 6298), if the batch
// holding it is still buffered and was sent to the replica only once.
func (a *Agent) measure(now sm.Time, st *stream, rs *replicaState, watermark uint64) {
	if watermark <= rs.resentThrough {
		return
	}
	i, found := slices.BinarySearchFunc(st.buffer, watermark, func(b *sm.MutationBatch, seq uint64) int {
		switch end := b.FirstSeq + uint64(len(b.Mutations)) - 1; {
		case end < seq:
			return -1
		case b.FirstSeq > seq:
			return 1
		}
		return 0
	})
	if !found {
		return
	}
	r := now.Sub(st.sentAt[i])
	if !rs.measured {
		rs.srtt, rs.rttvar, rs.measured = r, r/2, true
	} else {
		rs.rttvar = (3*rs.rttvar + (rs.srtt - r).Abs()) / 4
		rs.srtt = (7*rs.srtt + r) / 8
	}
	rs.rto = a.clampRTO(rs.srtt + 4*rs.rttvar)
}

func (a *Agent) clampRTO(d time.Duration) time.Duration {
	return min(max(d, a.cfg.RetransmitAfter), a.retransmitMax())
}

func (a *Agent) retransmitMax() time.Duration {
	if a.cfg.RetransmitMax > 0 {
		return a.cfg.RetransmitMax
	}
	return max(time.Second, a.cfg.RetransmitAfter)
}

// timeout is the replica's current retransmission timeout.
func (a *Agent) timeout(rs *replicaState) time.Duration {
	if rs.rto == 0 {
		return a.cfg.RetransmitAfter // nothing measured or backed off yet
	}
	return rs.rto
}

// trim drops buffered batches every replica has acknowledged.
func (a *Agent) trim(st *stream) {
	low := st.nextSeq - 1
	for _, rs := range st.replicas {
		low = min(low, rs.acked)
	}
	n := 0
	for n < len(st.buffer) && st.buffer[n].FirstSeq+uint64(len(st.buffer[n].Mutations))-1 <= low {
		n++
	}
	st.buffer, st.sentAt = slices.Delete(st.buffer, 0, n), slices.Delete(st.sentAt, 0, n)
}

// resend returns the buffered batches that contain sequence numbers from
// onwards, addressed to one replica.
func (a *Agent) resend(st *stream, to sm.NodeID, from uint64) []sm.Envelope {
	var out []sm.Envelope
	for _, b := range st.buffer {
		if b.FirstSeq+uint64(len(b.Mutations))-1 >= from {
			out = append(out, sm.Envelope{To: to, Msg: b})
		}
	}
	return out
}

// Tick renews the lease when due, flushes batches whose delay has passed or
// that a digest offer is about to describe, offers digests when due and
// probes replicas that have not acknowledged in time.
func (a *Agent) Tick(now sm.Time) []sm.Envelope {
	var out []sm.Envelope
	if a.cfg.Registry != "" && now >= a.nextRenew {
		out = append(out, sm.Envelope{To: a.cfg.Registry, Msg: &sm.LeaseRenew{Worker: a.cfg.Worker, Incarnation: a.cfg.WorkerEpoch}})
		a.nextRenew = now.Add(a.cfg.RenewEvery)
	}
	periodic := a.cfg.AntiEntropyEvery > 0 && now >= a.nextOffer
	if periodic {
		a.nextOffer = now.Add(a.cfg.AntiEntropyEvery)
	}
	offering := map[*view]bool{}
	for _, v := range a.views {
		offering[v] = periodic || v.announce
		v.announce = false
	}
	a.eachStream(func(v *view, st *stream) {
		if len(st.pending) > 0 && (offering[v] || now.Sub(st.pendingSince) >= a.cfg.BatchDelay) {
			out = append(out, a.flush(now, st)...)
		}
		for _, r := range st.shard.Replicas {
			if offering[v] {
				out = append(out, a.offer(v, st, r))
			}
			rs := st.replicas[r]
			if rs.acked < st.nextSeq-1 && now.Sub(rs.lastSent) >= a.timeout(rs) && len(st.buffer) > 0 {
				// Probe with the newest batch: a replica missing earlier
				// ones reports the gap and gets them through replay.
				newest := st.buffer[len(st.buffer)-1]
				out = append(out, sm.Envelope{To: r, Msg: newest})
				a.stats.Retransmits++
				rs.resentThrough = st.nextSeq - 1
				rs.rto = a.clampRTO(2 * a.timeout(rs))
				rs.lastSent = now
			}
		}
	})
	return out
}

// NextTick returns when Tick next has work to do.
func (a *Agent) NextTick() (sm.Time, bool) {
	var next sm.Time
	ok := false
	consider := func(t sm.Time) {
		if !ok || t < next {
			next, ok = t, true
		}
	}
	if a.cfg.Registry != "" {
		consider(a.nextRenew)
	}
	if a.cfg.AntiEntropyEvery > 0 {
		consider(a.nextOffer)
	}
	for _, v := range a.views {
		if v.announce {
			consider(0)
		}
	}
	a.eachStream(func(_ *view, st *stream) {
		if len(st.pending) > 0 {
			consider(st.pendingSince.Add(a.cfg.BatchDelay))
		}
		for _, rs := range st.replicas {
			if rs.acked < st.nextSeq-1 && len(st.buffer) > 0 {
				consider(rs.lastSent.Add(a.timeout(rs)))
			}
		}
	})
	return next, ok
}

// Load is a worker's current load.
type Load struct {
	QueuedTokens          int64
	Running, Queued, Used int32
}

// ReportLoad returns a load sample for every router. The driver calls it
// at the configured sample interval.
func (a *Agent) ReportLoad(now sm.Time, l Load) []sm.Envelope {
	out := make([]sm.Envelope, 0, len(a.cfg.Routers))
	for _, r := range a.cfg.Routers {
		out = append(out, sm.Envelope{To: r, Msg: &sm.LoadSample{
			Worker: a.cfg.Worker, WorkerEpoch: a.cfg.WorkerEpoch, At: now,
			QueuedTokens: l.QueuedTokens, Running: l.Running, Queued: l.Queued, KVUsedBlocks: l.Used,
		}})
	}
	return out
}

// Quiescent reports whether the agent has nothing left to deliver: no
// buffered mutations and every batch acknowledged by every replica.
func (a *Agent) Quiescent() bool {
	quiet := true
	a.eachStream(func(_ *view, st *stream) {
		if len(st.pending) > 0 {
			quiet = false
		}
		for _, rs := range st.replicas {
			if rs.acked < st.nextSeq-1 {
				quiet = false
			}
		}
	})
	return quiet
}
