// Package index implements an index replica: the state machine that holds,
// for the block keys of one shard, which workers have each block resident.
//
// A replica receives mutation batches from agents, one stream per worker
// incarnation, and applies them under two rules:
//
//   - Per-stream order: a mutation is applied only after every lower
//     sequence number of its stream. Batches that arrive early wait in a
//     small window while the replica asks the agent to resend the missing
//     ones; duplicates are recognised by sequence number and ignored.
//   - Last writer wins per (key, worker): an entry changes only if the
//     incoming version (worker epoch, op version) is newer. A delete leaves a
//     tombstone so that a delayed, older put cannot bring the entry back;
//     tombstones are collected after a grace period.
//
// Because each entry has a single writer and the merge is order-independent,
// replicas converge on the same state whatever order batches arrive in. The
// replica answers LongestPrefix lookups from this state.
//
// What replay cannot repair (a gap older than the agent's replay buffer, a
// replica that restarted empty) anti-entropy does: the replica keeps, per
// worker, bucket digests of the worker's live entries, compares them with
// the digests its agent offers, and asks for a snapshot of the buckets
// that differ. It is a sans-I/O state machine: it never reads a clock,
// starts goroutines or does I/O.
package index

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/ritikmahy5/cairn/internal/digest"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// Config configures a replica.
type Config struct {
	Shard    uint32
	MapEpoch uint64
	// ReorderWindow is how many early batches per stream are held while a
	// gap is being filled; batches beyond it are dropped and resent later.
	ReorderWindow int
	// ReplayRetry is the minimum time between two replay requests for the
	// same gap.
	ReplayRetry time.Duration
	// TombstoneGrace is how long a delete's tombstone is kept after it is
	// applied.
	TombstoneGrace time.Duration
	// Cold marks a replica that starts empty while workers already hold
	// blocks (a new shard-map epoch, a restart). It stays cold until
	// WarmFrom and until it has caught up, through a matching digest offer
	// or a snapshot, with every worker it has heard from; then it tells
	// Notify (the routers) that lookups may rely on it.
	Cold     bool
	WarmFrom sm.Time
	Notify   []sm.NodeID
}

// Validate reports invalid settings.
func (c Config) Validate() error {
	if c.ReorderWindow < 1 || c.ReplayRetry <= 0 || c.TombstoneGrace <= 0 {
		return fmt.Errorf("index: reorder window, replay retry and tombstone grace must be positive, got %d, %v, %v",
			c.ReorderWindow, c.ReplayRetry, c.TombstoneGrace)
	}
	return nil
}

// entry is one (key, worker) fact. Version order is (epoch, opVersion).
type entry struct {
	worker    sm.WorkerID
	epoch     uint32
	opVersion uint64
	slot      uint32 // the worker's slot (see Replica.slots)
	tier      uint8
	live      bool
}

func (e *entry) olderThan(epoch uint32, opVersion uint64) bool {
	return epoch > e.epoch || epoch == e.epoch && opVersion > e.opVersion
}

type stream struct {
	id        sm.StreamID
	agent     sm.NodeID // where acknowledgements go
	watermark uint64    // every seq <= watermark has been applied
	applied   uint64    // mutations applied; equals watermark unless order was broken
	early     map[uint64]*sm.MutationBatch
	askedAt   sm.Time // last replay request
	asked     bool
	// unanswered counts replay requests in a row that moved nothing:
	// each doubles the wait before the next, so a gap only anti-entropy
	// can close (the agent no longer holds the batches) is not asked for
	// every ReplayRetry forever.
	unanswered uint
	askedWM    uint64 // the watermark when the last replay was asked for
}

type forgotten struct {
	epoch   uint32
	version [digest.Buckets]uint64
}

type tombstone struct {
	expires   sm.Time
	key       keys.BlockKey
	worker    sm.WorkerID
	epoch     uint32
	opVersion uint64
}

// Stats counts what a replica has done. OutOfOrder must always be zero; it
// would mean a mutation was applied before a lower sequence number of its
// stream.
type Stats struct {
	Batches, Duplicates, Applied, EarlyHeld, EarlyDropped uint64
	ReplayRequests, StaleEpochBatches, WrongShardOrEpoch  uint64
	InvalidMutations, Tombstones, TombstonesCollected     uint64
	Lookups, OutOfOrder                                   uint64
	// LookupSegments counts the segments looked up under the replica's
	// shard map: one per LookupRequest, several per LookupBatchRequest
	// (Lookups counts the requests).
	LookupSegments uint64
	// Anti-entropy: offers received, offers that matched, snapshots
	// requested and applied, and the mismatched buckets they covered.
	DigestOffers, DigestMatches, SnapshotRequests, Snapshots, SnapshotBuckets uint64
	// BehindForgotten counts mutations ignored because they are older than
	// a delete in their digest bucket whose tombstone has been collected:
	// applied, they might undo it.
	BehindForgotten uint64
}

// Plus returns the field-by-field sum of s and o.
func (s Stats) Plus(o Stats) Stats {
	return Stats{
		Batches: s.Batches + o.Batches, Duplicates: s.Duplicates + o.Duplicates, Applied: s.Applied + o.Applied,
		EarlyHeld: s.EarlyHeld + o.EarlyHeld, EarlyDropped: s.EarlyDropped + o.EarlyDropped,
		ReplayRequests: s.ReplayRequests + o.ReplayRequests, StaleEpochBatches: s.StaleEpochBatches + o.StaleEpochBatches,
		WrongShardOrEpoch: s.WrongShardOrEpoch + o.WrongShardOrEpoch, InvalidMutations: s.InvalidMutations + o.InvalidMutations,
		Tombstones: s.Tombstones + o.Tombstones, TombstonesCollected: s.TombstonesCollected + o.TombstonesCollected,
		Lookups: s.Lookups + o.Lookups, OutOfOrder: s.OutOfOrder + o.OutOfOrder,
		LookupSegments: s.LookupSegments + o.LookupSegments,
		DigestOffers:   s.DigestOffers + o.DigestOffers, DigestMatches: s.DigestMatches + o.DigestMatches,
		SnapshotRequests: s.SnapshotRequests + o.SnapshotRequests, Snapshots: s.Snapshots + o.Snapshots,
		SnapshotBuckets: s.SnapshotBuckets + o.SnapshotBuckets, BehindForgotten: s.BehindForgotten + o.BehindForgotten,
	}
}

// Replica is an index replica for one shard.
type Replica struct {
	cfg Config
	// entries holds each key's entries, at most one per worker, in worker
	// order, so that a lookup can walk a key's entries and the workers
	// still matching side by side instead of searching one for each other.
	entries map[keys.BlockKey][]entry
	// keyCount and entryCount are len(entries) and the total length of
	// its slices, kept as entries change so that reading them (every
	// metrics scrape) does not walk an index of hundreds of millions.
	keyCount, entryCount int
	// slots numbers the workers the replica has heard from, densely, in
	// the order it first heard from them, and epochs[slot] is the
	// worker's current epoch. Entries carry their worker's slot, so
	// telling whether an entry is current, which a lookup does for every
	// entry it matches, reads a slice instead of hashing a worker ID.
	// Worker IDs themselves can be any number an agent is started with,
	// so they cannot index a slice directly.
	slots   map[sm.WorkerID]uint32
	epochs  []uint32
	digests map[sm.WorkerID]*digest.Digest // of each worker's live entries in its current epoch
	streams map[sm.StreamID]*stream
	// gapped holds the streams with early batches: the only ones Tick and
	// NextTick have anything to do for. A replica has a stream for every
	// worker that writes to it, which for a shard is every worker of the
	// fleet, and the loop asks for NextTick before every message, so
	// scanning all streams there would cost each message more as the fleet
	// grows.
	gapped     map[sm.StreamID]*stream
	tombstones []tombstone // in order of expiry
	stats      Stats
	// synced[w] is whether the replica has caught up with worker w's
	// current incarnation since it last saw a mismatch; cold until warm.
	synced map[sm.WorkerID]bool
	cold   bool
	// forgotten[w] holds, per digest bucket, the newest op version of worker
	// w whose tombstone has been collected: an older mutation of a key with
	// no entry may be one that delete (or a snapshot) already superseded.
	forgotten map[sm.WorkerID]*forgotten
	// warmFromPassed is set once a tick has run at or after WarmFrom; from
	// then on offers and snapshots alone can make the replica warm.
	warmFromPassed bool
}

// NewReplica returns an empty replica. It panics on an invalid config, which
// callers validate first.
func NewReplica(cfg Config) *Replica {
	if err := cfg.Validate(); err != nil {
		panic(err)
	}
	return &Replica{
		cfg:       cfg,
		entries:   map[keys.BlockKey][]entry{},
		slots:     map[sm.WorkerID]uint32{},
		digests:   map[sm.WorkerID]*digest.Digest{},
		streams:   map[sm.StreamID]*stream{},
		gapped:    map[sm.StreamID]*stream{},
		synced:    map[sm.WorkerID]bool{},
		forgotten: map[sm.WorkerID]*forgotten{},
		cold:      cfg.Cold,
	}
}

// Warm reports whether lookups may rely on the replica.
func (r *Replica) Warm() bool { return !r.cold }

// warmUp marks the replica warm once it has caught up with every worker it
// has heard from, and tells the routers.
func (r *Replica) warmUp(now sm.Time) []sm.Envelope {
	if !r.cold || now < r.cfg.WarmFrom {
		return nil
	}
	for _, ok := range r.synced {
		if !ok {
			return nil
		}
	}
	r.cold = false
	out := make([]sm.Envelope, 0, len(r.cfg.Notify))
	for _, n := range r.cfg.Notify {
		out = append(out, sm.Envelope{To: n, Msg: &sm.ReplicaWarm{Shard: r.cfg.Shard, MapEpoch: r.cfg.MapEpoch}})
	}
	return out
}

// Stats returns the replica's counters.
func (r *Replica) Stats() Stats { return r.stats }

// Handle processes one message and returns the messages to send.
func (r *Replica) Handle(now sm.Time, from sm.NodeID, m sm.Message) []sm.Envelope {
	switch m := m.(type) {
	case *sm.MutationBatch:
		return r.ingest(now, from, m)
	case *sm.DigestOffer:
		return r.offered(now, from, m)
	case *sm.Snapshot:
		return r.snapshot(now, from, m)
	case *sm.LookupRequest:
		r.stats.Lookups++
		resp := &sm.LookupResponse{ID: m.ID, ServedMapEpoch: r.cfg.MapEpoch, Cold: r.cold}
		if m.MapEpoch == r.cfg.MapEpoch {
			r.stats.LookupSegments++
			resp.Matches = r.LongestPrefix(m.Keys)
		} else {
			// Under another shard map these keys may not be ours: answer
			// with our epoch only, so the router refreshes its map.
			r.stats.WrongShardOrEpoch++
		}
		return []sm.Envelope{{To: from, Msg: resp}}
	case *sm.LookupBatchRequest:
		r.stats.Lookups++
		resp := &sm.LookupBatchResponse{ID: m.ID, ServedMapEpoch: r.cfg.MapEpoch, Cold: r.cold}
		if m.MapEpoch == r.cfg.MapEpoch {
			r.stats.LookupSegments += uint64(len(m.Segments))
			resp.Matches = make([][]sm.WorkerMatch, len(m.Segments))
			for i, s := range m.Segments {
				resp.Matches[i] = r.LongestPrefix(s.Keys)
			}
		} else {
			r.stats.WrongShardOrEpoch++ // as for a single lookup
		}
		return []sm.Envelope{{To: from, Msg: resp}}
	default:
		panic(fmt.Sprintf("index: replica cannot handle %T", m))
	}
}

func (r *Replica) ingest(now sm.Time, from sm.NodeID, b *sm.MutationBatch) []sm.Envelope {
	r.stats.Batches++
	id := b.Stream
	st := r.streamFor(from, id)
	if st == nil {
		return nil
	}

	end := b.FirstSeq + uint64(len(b.Mutations)) - 1
	switch {
	case len(b.Mutations) == 0 || end <= st.watermark:
		r.stats.Duplicates++
	case b.FirstSeq > st.watermark+1:
		if _, held := st.early[b.FirstSeq]; !held {
			if len(st.early) < r.cfg.ReorderWindow {
				st.early[b.FirstSeq] = b
				r.gapped[id] = st
				r.stats.EarlyHeld++
			} else {
				r.stats.EarlyDropped++
			}
		}
	default:
		r.applyBatch(now, st, b)
		r.drainEarly(now, st)
	}
	return []sm.Envelope{{To: from, Msg: r.ack(now, id, st)}}
}

// applyBatch applies the part of b above the watermark, in order.
func (r *Replica) applyBatch(now sm.Time, st *stream, b *sm.MutationBatch) {
	for i := range b.Mutations {
		seq := b.FirstSeq + uint64(i)
		if seq <= st.watermark {
			continue
		}
		if seq != st.watermark+1 {
			r.stats.OutOfOrder++
			return
		}
		r.apply(now, b.Stream.Worker, b.Stream.WorkerEpoch, &b.Mutations[i])
		st.watermark = seq
		st.applied++
	}
}

// drainEarly applies held batches that the watermark has reached, lowest
// first sequence number first.
func (r *Replica) drainEarly(now sm.Time, st *stream) {
	for len(st.early) > 0 {
		firsts := slices.Sorted(maps.Keys(st.early))
		first := firsts[0]
		if first > st.watermark+1 {
			break
		}
		b := st.early[first]
		delete(st.early, first)
		r.applyBatch(now, st, b) // skips whatever the watermark already covers
	}
	if len(st.early) == 0 {
		st.asked, st.unanswered = false, 0
		delete(r.gapped, st.id)
	}
}

// maxReplayBackoff bounds the doubling of the replay retry interval:
// 2^8 x ReplayRetry (about 5 s at the default 20 ms).
const maxReplayBackoff = 8

// replayWait is how long after its last replay request a stream asks again.
func (r *Replica) replayWait(st *stream) time.Duration {
	return r.cfg.ReplayRetry << min(st.unanswered, maxReplayBackoff)
}

// ack acknowledges the stream's watermark and, while a gap is open, asks
// for the missing batches: at most once per ReplayRetry, backing off while
// requests go unanswered.
func (r *Replica) ack(now sm.Time, id sm.StreamID, st *stream) *sm.Ack {
	a := &sm.Ack{Stream: id, Watermark: st.watermark}
	if len(st.early) > 0 && (!st.asked || now.Sub(st.askedAt) >= r.replayWait(st)) {
		a.NeedsReplay, a.ReplayFrom = true, st.watermark+1
		if st.asked && st.watermark == st.askedWM {
			st.unanswered++
		} else {
			st.unanswered = 0
		}
		st.asked, st.askedAt, st.askedWM = true, now, st.watermark
		r.stats.ReplayRequests++
	}
	return a
}

// streamFor returns the state of stream id after checking that it belongs
// to this replica and to a current incarnation, adopting a newer
// incarnation of the worker on the way. It returns nil for a message that
// must be ignored.
func (r *Replica) streamFor(from sm.NodeID, id sm.StreamID) *stream {
	if id.Shard != r.cfg.Shard || id.MapEpoch != r.cfg.MapEpoch {
		r.stats.WrongShardOrEpoch++
		return nil
	}
	slot := r.slotOf(id.Worker)
	if id.WorkerEpoch < r.epochs[slot] {
		r.stats.StaleEpochBatches++ // from an incarnation that has been replaced
		return nil
	}
	if id.WorkerEpoch > r.epochs[slot] || r.digests[id.Worker] == nil {
		// The worker restarted or cleared its cache: entries of older epochs
		// are now dead. They are ignored by lookups and removed lazily, and
		// the worker's digest starts again from nothing.
		r.epochs[slot] = id.WorkerEpoch
		r.digests[id.Worker] = &digest.Digest{}
		if r.cold {
			// A cold replica has not caught up with this incarnation until
			// an offer or snapshot says so, whatever batches it has seen.
			r.synced[id.Worker] = false
		}
	}
	st := r.streams[id]
	if st == nil {
		st = &stream{id: id, early: map[uint64]*sm.MutationBatch{}}
		r.streams[id] = st
	}
	st.agent = from
	return st
}

// slotOf returns w's slot, giving w the next one if the replica has not
// heard of it before.
func (r *Replica) slotOf(w sm.WorkerID) uint32 {
	slot, ok := r.slots[w]
	if !ok {
		slot = uint32(len(r.epochs))
		r.slots[w] = slot
		r.epochs = append(r.epochs, 0)
	}
	return slot
}

// apply is the last-writer-wins rule for one mutation.
func (r *Replica) apply(now sm.Time, worker sm.WorkerID, epoch uint32, m *sm.Mutation) {
	if m.Op != sm.OpPut && m.Op != sm.OpDel {
		r.stats.InvalidMutations++
		return
	}
	if f := r.forgotten[worker]; f != nil && f.epoch == epoch && m.OpVersion < f.version[digest.Bucket(m.Key)] &&
		!r.hasEntry(m.Key, worker, epoch) {
		// Last-writer-wins cannot judge a key whose newer entry has been
		// forgotten: a delayed snapshot, or a batch the snapshot already
		// reflects, would bring back a deleted key. Leave it out; if the
		// key is live, the next digest offer finds it missing.
		r.stats.BehindForgotten++
		return
	}
	live := m.Op == sm.OpPut
	es := r.dropDead(m.Key, r.entries[m.Key])
	d := r.digests[worker]
	if d == nil {
		d = &digest.Digest{}
		r.digests[worker] = d
	}
	slot := r.slotOf(worker)
	counts := epoch == r.epochs[slot] // only the current incarnation is in the digest
	i, found := slices.BinarySearchFunc(es, worker, func(e entry, w sm.WorkerID) int { return cmp.Compare(e.worker, w) })
	if found {
		if !es[i].olderThan(epoch, m.OpVersion) {
			return
		}
		if r.current(&es[i]) {
			d.Remove(m.Key, es[i].tier)
		}
		es[i] = entry{worker: worker, epoch: epoch, opVersion: m.OpVersion, slot: slot, tier: m.Tier, live: live}
		r.stats.Applied++
		if live && counts {
			d.Add(m.Key, m.Tier)
		}
		if !live {
			r.addTombstone(now, m.Key, &es[i])
		}
		return
	}
	if len(es) == 0 {
		r.keyCount++
	}
	es = slices.Insert(es, i, entry{worker: worker, epoch: epoch, opVersion: m.OpVersion, slot: slot, tier: m.Tier, live: live})
	r.entries[m.Key] = es
	r.entryCount++
	r.stats.Applied++
	if live && counts {
		d.Add(m.Key, m.Tier)
	}
	if !live {
		r.addTombstone(now, m.Key, &es[i])
	}
}

// offered compares an agent's digest with the worker's entries here. If
// they agree, every mutation up to the offer's high sequence number is
// reflected here, so a gap below it (one the agent can no longer replay)
// is closed by moving the watermark past it. If they differ, the replica
// asks for a snapshot of the buckets that differ.
func (r *Replica) offered(now sm.Time, from sm.NodeID, o *sm.DigestOffer) []sm.Envelope {
	r.stats.DigestOffers++
	st := r.streamFor(from, o.Stream)
	if st == nil {
		return nil
	}
	mismatched := r.digests[o.Stream.Worker].Mismatched(o.Buckets)
	if len(mismatched) > 0 {
		r.synced[o.Stream.Worker] = false
		r.stats.SnapshotRequests++
		return []sm.Envelope{{To: from, Msg: &sm.SnapshotRequest{Stream: o.Stream, HighSeq: o.HighSeq, Buckets: mismatched}}}
	}
	r.stats.DigestMatches++
	r.synced[o.Stream.Worker] = true
	r.catchUp(now, st, o.HighSeq)
	return append([]sm.Envelope{{To: from, Msg: r.ack(now, o.Stream, st)}}, r.warmUp(now)...)
}

// snapshot applies an agent's snapshot of some buckets: every key in it is
// written as a PUT at the snapshot's version, and every live key of the
// worker here in those buckets that the snapshot lacks is deleted at that
// version. Mutations newer than the snapshot win over it as usual, and
// older ones, which it already reflects, lose to it.
func (r *Replica) snapshot(now sm.Time, from sm.NodeID, s *sm.Snapshot) []sm.Envelope {
	st := r.streamFor(from, s.Stream)
	if st == nil {
		return nil
	}
	r.stats.Snapshots++
	r.stats.SnapshotBuckets += uint64(len(s.Buckets))
	w, epoch := s.Stream.Worker, s.Stream.WorkerEpoch
	inSnapshot := make(map[keys.BlockKey]bool, len(s.Mutations))
	for i := range s.Mutations {
		m := s.Mutations[i]
		m.OpVersion, m.Op = s.OpVersion, sm.OpPut
		inSnapshot[m.Key] = true
		r.apply(now, w, epoch, &m)
	}
	covered := make(map[int]bool, len(s.Buckets))
	for _, b := range s.Buckets {
		covered[int(b)] = true
	}
	var stale []sm.Mutation
	for k, es := range r.entries {
		if inSnapshot[k] || !covered[digest.Bucket(k)] {
			continue
		}
		for i := range es {
			if es[i].worker == w && r.current(&es[i]) {
				stale = append(stale, sm.Mutation{Key: k, OpVersion: s.OpVersion, Op: sm.OpDel, Tier: es[i].tier})
			}
		}
	}
	// Map order must not decide anything: apply the deletes in key order.
	slices.SortFunc(stale, func(a, b sm.Mutation) int { return bytes.Compare(a.Key[:], b.Key[:]) })
	for i := range stale {
		r.apply(now, w, epoch, &stale[i])
	}
	r.synced[w] = true
	r.catchUp(now, st, s.HighSeq)
	return append([]sm.Envelope{{To: from, Msg: r.ack(now, s.Stream, st)}}, r.warmUp(now)...)
}

// catchUp moves a stream's watermark to high, whose mutations the replica
// is known to reflect, and applies any held batches it now reaches.
func (r *Replica) catchUp(now sm.Time, st *stream, high uint64) {
	if high > st.watermark {
		st.watermark = high
		for first, b := range st.early {
			if first+uint64(len(b.Mutations))-1 <= high {
				delete(st.early, first)
			}
		}
	}
	r.drainEarly(now, st)
}

// Digest returns the digest of worker w's live entries in its current
// incarnation, or nil if the replica has heard nothing from w.
func (r *Replica) Digest(w sm.WorkerID) *digest.Digest { return r.digests[w] }

// dropDead removes entries of replaced worker incarnations from es, which
// is k's entry slice, and returns what is left.
func (r *Replica) dropDead(k keys.BlockKey, es []entry) []entry {
	kept := es[:0]
	for _, e := range es {
		if e.epoch >= r.epochs[e.slot] {
			kept = append(kept, e)
		}
	}
	if len(kept) != len(es) {
		r.entryCount -= len(es) - len(kept)
		clear(es[len(kept):])
		if len(kept) == 0 {
			r.keyCount--
			delete(r.entries, k)
		} else {
			r.entries[k] = kept
		}
	}
	return kept
}

func (r *Replica) addTombstone(now sm.Time, k keys.BlockKey, e *entry) {
	r.stats.Tombstones++
	r.tombstones = append(r.tombstones, tombstone{
		expires: now.Add(r.cfg.TombstoneGrace), key: k, worker: e.worker, epoch: e.epoch, opVersion: e.opVersion,
	})
}

// Tick collects expired tombstones, repeats replay requests for gaps that
// are still open, and declares a cold replica warm when it may.
func (r *Replica) Tick(now sm.Time) []sm.Envelope {
	if now >= r.cfg.WarmFrom {
		r.warmFromPassed = true
	}
	warm := r.warmUp(now)
	n := 0
	for ; n < len(r.tombstones) && r.tombstones[n].expires <= now; n++ {
		r.collect(&r.tombstones[n])
	}
	r.tombstones = r.tombstones[n:]

	var out []sm.Envelope
	for _, id := range slices.SortedFunc(maps.Keys(r.gapped), compareStreams) {
		if st := r.gapped[id]; now.Sub(st.askedAt) >= r.replayWait(st) {
			out = append(out, sm.Envelope{To: st.agent, Msg: r.ack(now, id, st)})
		}
	}
	return append(warm, out...)
}

// collect removes a tombstone's entry if it is still that tombstone.
func (r *Replica) collect(t *tombstone) {
	es := r.entries[t.key]
	for i := range es {
		e := &es[i]
		if e.worker == t.worker && !e.live && e.epoch == t.epoch && e.opVersion == t.opVersion {
			f := r.forgotten[t.worker]
			if f == nil || t.epoch > f.epoch {
				f = &forgotten{epoch: t.epoch}
				r.forgotten[t.worker] = f
			}
			if b := digest.Bucket(t.key); t.epoch == f.epoch && t.opVersion > f.version[b] {
				f.version[b] = t.opVersion
			}
			es = slices.Delete(es, i, i+1) // keeps the rest in worker order
			r.entryCount--
			if len(es) == 0 {
				r.keyCount--
				delete(r.entries, t.key)
			} else {
				r.entries[t.key] = es
			}
			r.stats.TombstonesCollected++
			return
		}
	}
}

// NextTick returns when Tick next has work to do.
func (r *Replica) NextTick() (sm.Time, bool) {
	var next sm.Time
	ok := false
	if r.cold && !r.warmFromPassed {
		next, ok = r.cfg.WarmFrom, true
	}
	if len(r.tombstones) > 0 && (!ok || r.tombstones[0].expires < next) {
		next, ok = r.tombstones[0].expires, true
	}
	for _, st := range r.gapped {
		if t := st.askedAt.Add(r.replayWait(st)); !ok || t < next {
			next, ok = t, true
		}
	}
	return next, ok
}

// LongestPrefix returns, for each worker holding chain[0], how many leading
// keys of chain it holds, in worker order. Only live entries of the
// worker's current epoch count.
//
// Each key's entries are in worker order, so the result, built from
// chain[0]'s, is too, and so is active, the positions in it of the workers
// that have held every key so far. Each further key is then one walk over
// active and that key's entries side by side, in time linear in the two,
// however many workers share the key. A worker that misses a key stops
// there but stays in the result with the keys it did hold.
func (r *Replica) LongestPrefix(chain []keys.BlockKey) []sm.WorkerMatch {
	if len(chain) == 0 {
		return nil
	}
	var out []sm.WorkerMatch
	for _, e := range r.entries[chain[0]] {
		if r.current(&e) {
			out = append(out, sm.WorkerMatch{Worker: e.worker, WorkerEpoch: e.epoch, Matched: 1})
		}
	}
	active := make([]int, len(out))
	for j := range active {
		active[j] = j
	}
	for i := 1; i < len(chain) && len(active) > 0; i++ {
		es := r.entries[chain[i]]
		next := active[:0] // filled no faster than active is read
		e := 0
		for _, j := range active {
			w := out[j].Worker
			for e < len(es) && es[e].worker < w {
				e++
			}
			if e == len(es) {
				break // no later worker holds this key
			}
			if es[e].worker == w && r.current(&es[e]) {
				out[j].Matched++
				next = append(next, j)
			}
		}
		active = next
	}
	return out
}

func (r *Replica) current(e *entry) bool {
	return e.live && e.epoch == r.epochs[e.slot]
}

// hasEntry reports whether the replica has an entry, live or a tombstone,
// of incarnation epoch of w for k.
func (r *Replica) hasEntry(k keys.BlockKey, w sm.WorkerID, epoch uint32) bool {
	for _, e := range r.entries[k] {
		if e.worker == w && e.epoch == epoch {
			return true
		}
	}
	return false
}
