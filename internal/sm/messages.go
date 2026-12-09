package sm

import (
	"github.com/ritikmahy5/cairn/internal/digest"
	"github.com/ritikmahy5/cairn/internal/keys"
)

// WorkerID identifies a serving worker (one engine instance).
type WorkerID uint32

// Op is the kind of change a Mutation makes. The zero value is not a valid
// operation.
type Op uint8

// Mutation operations. The values match the wire protocol.
const (
	OpPut Op = 1 // the block became resident on the worker
	OpDel Op = 2 // the block stopped being resident
)

// Mutation is one change to the index for one (block, worker) entry.
type Mutation struct {
	Key       keys.BlockKey
	Namespace keys.NamespaceID
	// Depth is the block's position in its chain; 0 is the first block.
	Depth uint32
	// OpVersion increases across all of a worker's mutations; for one
	// (key, worker) the higher (worker epoch, op version) wins.
	OpVersion uint64
	Op        Op
	Tier      uint8
}

// StreamID identifies one sequence of mutation batches: one worker
// incarnation's mutations for one shard under one shard map. Sequence
// numbers start at 1 for every stream.
type StreamID struct {
	Worker      WorkerID
	WorkerEpoch uint32
	Shard       uint32
	MapEpoch    uint64
}

// MutationBatch carries consecutive mutations of one stream; Mutations[i]
// has sequence number FirstSeq+i.
type MutationBatch struct {
	Stream    StreamID
	FirstSeq  uint64
	Mutations []Mutation
}

// Ack reports how far a replica has applied a stream. NeedsReplay asks the
// agent to resend from ReplayFrom because the replica saw a gap.
type Ack struct {
	Stream      StreamID
	Watermark   uint64
	NeedsReplay bool
	ReplayFrom  uint64
}

// LookupRequest asks a replica how many leading keys of Keys each worker
// holds. Keys are consecutive keys of one chain starting at FirstDepth.
type LookupRequest struct {
	ID         uint64 // chosen by the router to match the response
	Namespace  keys.NamespaceID
	Keys       []keys.BlockKey
	FirstDepth uint32
	MapEpoch   uint64
}

// WorkerMatch is one worker's match for a LookupRequest.
type WorkerMatch struct {
	Worker      WorkerID
	WorkerEpoch uint32
	// Matched counts keys from the start of the request's key list that are
	// all present on the worker.
	Matched uint32
}

// LookupResponse answers a LookupRequest. Workers with no matching key are
// omitted.
type LookupResponse struct {
	ID             uint64
	Matches        []WorkerMatch
	ServedMapEpoch uint64
	// Cold says the replica is still being rebuilt: its matches are true
	// but may be missing blocks, so a warm peer's answer is better.
	Cold bool
}

// LookupSegment is one segment of a LookupBatchRequest: consecutive keys of
// one chain starting at FirstDepth.
type LookupSegment struct {
	Keys       []keys.BlockKey
	FirstDepth uint32
}

// LookupBatchRequest asks a replica the question of a LookupRequest for
// several segments of one chain at once, all owned by the replica's shard:
// one call in place of one LookupRequest per segment.
type LookupBatchRequest struct {
	ID        uint64 // chosen by the router to match the response
	Namespace keys.NamespaceID
	Segments  []LookupSegment
	MapEpoch  uint64
}

// LookupBatchResponse answers a LookupBatchRequest: Matches[i] answers
// Segments[i] as a LookupResponse would. A replica serving another shard
// map answers with its epoch only and no Matches.
type LookupBatchResponse struct {
	ID             uint64
	Matches        [][]WorkerMatch
	ServedMapEpoch uint64
	// Cold is as in LookupResponse.
	Cold bool
}

// LoadSample is a worker's load as reported by its agent to the routers.
type LoadSample struct {
	Worker      WorkerID
	WorkerEpoch uint32
	At          Time // when the sample was taken
	// QueuedTokens is the prefill work waiting on the worker: prompt tokens
	// of queued requests plus the uncached prompt tokens of running ones.
	QueuedTokens int64
	Running      int32
	Queued       int32
	KVUsedBlocks int32
}

// LeaseRenew keeps a worker's liveness lease alive. Incarnation identifies
// the worker's current run; a higher one replaces the previous run.
type LeaseRenew struct {
	Worker      WorkerID
	Incarnation uint32
}

// MembershipUpdate tells a router that a worker became live or that its
// lease expired.
type MembershipUpdate struct {
	Worker      WorkerID
	Incarnation uint32
	Alive       bool
}

// DigestOffer is an agent's summary of the worker's resident keys owned
// by one shard, sent to each replica of the shard. A replica compares it
// with its own entries for the worker and asks for a snapshot of the
// buckets that differ. A new incarnation's first offer also tells
// replicas that the old incarnation's entries are dead.
type DigestOffer struct {
	Stream StreamID
	// OpVersion is the agent's op version when the digest was taken.
	OpVersion uint64
	// HighSeq is the highest sequence number sent on Stream by then; every
	// mutation up to it is reflected in the digest.
	HighSeq uint64
	Buckets *digest.Digest
}

// SnapshotRequest asks an agent for its resident keys in some buckets.
// HighSeq echoes the offer that showed the mismatch.
type SnapshotRequest struct {
	Stream  StreamID
	HighSeq uint64
	Buckets []uint32
}

// Snapshot answers a SnapshotRequest: every resident key of the worker in
// the requested buckets owned by the stream's shard, as PUTs at the
// agent's op version when it was taken. Keys the replica holds in those
// buckets and the snapshot lacks are deleted at that version too.
type Snapshot struct {
	Stream    StreamID
	OpVersion uint64
	HighSeq   uint64 // the request's
	Buckets   []uint32
	Mutations []Mutation
}

// ReplicaWarm tells routers that the sending replica of Shard under
// MapEpoch has caught up with every worker it has heard from, so lookups
// may rely on it.
type ReplicaWarm struct {
	Shard    uint32
	MapEpoch uint64
}

// MembershipHeartbeat tells a router that the membership store is
// reachable, so silence about workers means nothing changed.
type MembershipHeartbeat struct{}

func (*MutationBatch) isMessage()       {}
func (*MembershipHeartbeat) isMessage() {}
func (*ReplicaWarm) isMessage()         {}
func (*DigestOffer) isMessage()         {}
func (*SnapshotRequest) isMessage()     {}
func (*Snapshot) isMessage()            {}
func (*Ack) isMessage()                 {}
func (*LookupRequest) isMessage()       {}
func (*LookupResponse) isMessage()      {}
func (*LookupBatchRequest) isMessage()  {}
func (*LookupBatchResponse) isMessage() {}
func (*LoadSample) isMessage()          {}
func (*LeaseRenew) isMessage()          {}
func (*MembershipUpdate) isMessage()    {}
