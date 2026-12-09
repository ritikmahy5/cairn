package live

import (
	"fmt"
	"math"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/digest"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/route"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// Conversions between the state machines' messages and the wire protocol.
// Everything that arrives from the network is checked here, so the state
// machines only ever see well-formed messages.

func batchToWire(b *sm.MutationBatch) *cairnv1.MutationBatch {
	w := &cairnv1.MutationBatch{
		WorkerId: uint32(b.Stream.Worker), WorkerEpoch: b.Stream.WorkerEpoch, MapEpoch: b.Stream.MapEpoch,
		ShardId: b.Stream.Shard, FirstSeq: b.FirstSeq, Mutations: make([]*cairnv1.Mutation, len(b.Mutations)),
	}
	for i, m := range b.Mutations {
		w.Mutations[i] = &cairnv1.Mutation{
			Key: m.Key[:], NamespaceId: uint64(m.Namespace), Depth: m.Depth, OpVersion: m.OpVersion,
			Op: cairnv1.Mutation_Op(m.Op), Tier: uint32(m.Tier),
		}
	}
	return w
}

func batchFromWire(w *cairnv1.MutationBatch) (*sm.MutationBatch, error) {
	if w == nil {
		return nil, fmt.Errorf("batch is missing")
	}
	if w.FirstSeq == 0 {
		return nil, fmt.Errorf("batch first_seq is 0; sequence numbers start at 1")
	}
	b := &sm.MutationBatch{
		Stream:   sm.StreamID{Worker: sm.WorkerID(w.WorkerId), WorkerEpoch: w.WorkerEpoch, Shard: w.ShardId, MapEpoch: w.MapEpoch},
		FirstSeq: w.FirstSeq, Mutations: make([]sm.Mutation, len(w.Mutations)),
	}
	for i, m := range w.Mutations {
		if m == nil {
			return nil, fmt.Errorf("mutation %d is missing", i)
		}
		k, err := keyFromWire(m.Key)
		if err != nil {
			return nil, fmt.Errorf("mutation %d: %w", i, err)
		}
		if m.Op != cairnv1.Mutation_OP_PUT && m.Op != cairnv1.Mutation_OP_DEL {
			return nil, fmt.Errorf("mutation %d: op %v is neither OP_PUT nor OP_DEL", i, m.Op)
		}
		if m.Tier > math.MaxUint8 {
			return nil, fmt.Errorf("mutation %d: tier %d out of range", i, m.Tier)
		}
		b.Mutations[i] = sm.Mutation{Key: k, Namespace: keys.NamespaceID(m.NamespaceId), Depth: m.Depth,
			OpVersion: m.OpVersion, Op: sm.Op(m.Op), Tier: uint8(m.Tier)}
	}
	return b, nil
}

func keyFromWire(b []byte) (keys.BlockKey, error) {
	var k keys.BlockKey
	if len(b) != keys.KeySize {
		return k, fmt.Errorf("block key has %d bytes, want %d", len(b), keys.KeySize)
	}
	copy(k[:], b)
	return k, nil
}

func ackToWire(a *sm.Ack) *cairnv1.Ack {
	return &cairnv1.Ack{
		WorkerId: uint32(a.Stream.Worker), WorkerEpoch: a.Stream.WorkerEpoch, ShardId: a.Stream.Shard,
		MapEpoch: a.Stream.MapEpoch, Watermark: a.Watermark, NeedsReplay: a.NeedsReplay, ReplayFrom: a.ReplayFrom,
	}
}

func ackFromWire(w *cairnv1.Ack) (*sm.Ack, error) {
	if w == nil {
		return nil, fmt.Errorf("ack is missing")
	}
	return &sm.Ack{
		Stream:    sm.StreamID{Worker: sm.WorkerID(w.WorkerId), WorkerEpoch: w.WorkerEpoch, Shard: w.ShardId, MapEpoch: w.MapEpoch},
		Watermark: w.Watermark, NeedsReplay: w.NeedsReplay, ReplayFrom: w.ReplayFrom,
	}, nil
}

func lookupToWire(l *sm.LookupRequest) *cairnv1.LongestPrefixRequest {
	w := &cairnv1.LongestPrefixRequest{NamespaceId: uint64(l.Namespace), FirstDepth: l.FirstDepth, MapEpoch: l.MapEpoch,
		Keys: make([][]byte, len(l.Keys))}
	for i := range l.Keys {
		w.Keys[i] = l.Keys[i][:]
	}
	return w
}

// lookupFromWire converts a lookup; the wire carries no request id, so the
// server supplies one.
func lookupFromWire(w *cairnv1.LongestPrefixRequest, id uint64) (*sm.LookupRequest, error) {
	l := &sm.LookupRequest{ID: id, Namespace: keys.NamespaceID(w.NamespaceId), FirstDepth: w.FirstDepth,
		MapEpoch: w.MapEpoch, Keys: make([]keys.BlockKey, len(w.Keys))}
	for i, b := range w.Keys {
		k, err := keyFromWire(b)
		if err != nil {
			return nil, fmt.Errorf("key %d: %w", i, err)
		}
		l.Keys[i] = k
	}
	return l, nil
}

func lookupResponseToWire(r *sm.LookupResponse) *cairnv1.LongestPrefixResponse {
	return &cairnv1.LongestPrefixResponse{ServedMapEpoch: r.ServedMapEpoch, Matches: matchesToWire(r.Matches)}
}

func matchesToWire(ms []sm.WorkerMatch) []*cairnv1.LongestPrefixResponse_WorkerMatch {
	w := make([]*cairnv1.LongestPrefixResponse_WorkerMatch, len(ms))
	for i, m := range ms {
		w[i] = &cairnv1.LongestPrefixResponse_WorkerMatch{WorkerId: uint32(m.Worker), Matched: m.Matched, WorkerEpoch: m.WorkerEpoch}
	}
	return w
}

func lookupResponseFromWire(w *cairnv1.LongestPrefixResponse, id uint64, keysSent int) (*sm.LookupResponse, error) {
	ms, err := matchesFromWire(w.Matches, keysSent)
	if err != nil {
		return nil, err
	}
	return &sm.LookupResponse{ID: id, ServedMapEpoch: w.ServedMapEpoch, Matches: ms}, nil
}

// matchesFromWire converts the matches of a lookup of keysSent keys,
// refusing any that claims more keys than were asked about.
func matchesFromWire(w []*cairnv1.LongestPrefixResponse_WorkerMatch, keysSent int) ([]sm.WorkerMatch, error) {
	ms := make([]sm.WorkerMatch, len(w))
	for i, m := range w {
		if m == nil {
			return nil, fmt.Errorf("match %d is missing", i)
		}
		if int(m.Matched) > keysSent {
			return nil, fmt.Errorf("worker %d matched %d keys of the %d sent", m.WorkerId, m.Matched, keysSent)
		}
		ms[i] = sm.WorkerMatch{Worker: sm.WorkerID(m.WorkerId), WorkerEpoch: m.WorkerEpoch, Matched: m.Matched}
	}
	return ms, nil
}

func lookupBatchToWire(b *sm.LookupBatchRequest) *cairnv1.LongestPrefixBatchRequest {
	w := &cairnv1.LongestPrefixBatchRequest{NamespaceId: uint64(b.Namespace), MapEpoch: b.MapEpoch,
		Segments: make([]*cairnv1.LongestPrefixBatchRequest_Segment, len(b.Segments))}
	for i, s := range b.Segments {
		ws := &cairnv1.LongestPrefixBatchRequest_Segment{FirstDepth: s.FirstDepth, Keys: make([][]byte, len(s.Keys))}
		for j := range s.Keys {
			ws.Keys[j] = s.Keys[j][:]
		}
		w.Segments[i] = ws
	}
	return w
}

// lookupBatchFromWire converts a batch lookup; as with a single lookup,
// the server supplies the id.
func lookupBatchFromWire(w *cairnv1.LongestPrefixBatchRequest, id uint64) (*sm.LookupBatchRequest, error) {
	b := &sm.LookupBatchRequest{ID: id, Namespace: keys.NamespaceID(w.NamespaceId), MapEpoch: w.MapEpoch,
		Segments: make([]sm.LookupSegment, len(w.Segments))}
	for i, ws := range w.Segments {
		if ws == nil {
			return nil, fmt.Errorf("segment %d is missing", i)
		}
		s := sm.LookupSegment{FirstDepth: ws.FirstDepth, Keys: make([]keys.BlockKey, len(ws.Keys))}
		for j, k := range ws.Keys {
			bk, err := keyFromWire(k)
			if err != nil {
				return nil, fmt.Errorf("segment %d, key %d: %w", i, j, err)
			}
			s.Keys[j] = bk
		}
		b.Segments[i] = s
	}
	return b, nil
}

func lookupBatchResponseToWire(r *sm.LookupBatchResponse) *cairnv1.LongestPrefixBatchResponse {
	w := &cairnv1.LongestPrefixBatchResponse{ServedMapEpoch: r.ServedMapEpoch,
		Segments: make([]*cairnv1.LongestPrefixBatchResponse_SegmentMatches, len(r.Matches))}
	for i, ms := range r.Matches {
		w.Segments[i] = &cairnv1.LongestPrefixBatchResponse_SegmentMatches{Matches: matchesToWire(ms)}
	}
	return w
}

// lookupBatchResponseFromWire converts the answer to batch lookup b. It
// must answer every segment of b, in order, each within the keys sent.
func lookupBatchResponseFromWire(w *cairnv1.LongestPrefixBatchResponse, b *sm.LookupBatchRequest) (*sm.LookupBatchResponse, error) {
	if len(w.Segments) != len(b.Segments) {
		return nil, fmt.Errorf("answer has %d segments; %d were asked about", len(w.Segments), len(b.Segments))
	}
	r := &sm.LookupBatchResponse{ID: b.ID, ServedMapEpoch: w.ServedMapEpoch, Matches: make([][]sm.WorkerMatch, len(w.Segments))}
	for i, ws := range w.Segments {
		if ws == nil {
			return nil, fmt.Errorf("segment %d is missing", i)
		}
		ms, err := matchesFromWire(ws.Matches, len(b.Segments[i].Keys))
		if err != nil {
			return nil, fmt.Errorf("segment %d: %w", i, err)
		}
		r.Matches[i] = ms
	}
	return r, nil
}

func loadToWire(l *sm.LoadSample, clock *Clock) *cairnv1.LoadSample {
	return &cairnv1.LoadSample{WorkerId: uint32(l.Worker), WorkerEpoch: l.WorkerEpoch, AtUnixNs: clock.UnixNano(l.At),
		QueuedTokens: l.QueuedTokens, Running: l.Running, Queued: l.Queued, KvUsedBlocks: l.KVUsedBlocks}
}

func loadFromWire(w *cairnv1.LoadSample, clock *Clock) (*sm.LoadSample, error) {
	if w == nil {
		return nil, fmt.Errorf("load sample is missing")
	}
	if w.QueuedTokens < 0 || w.Running < 0 || w.Queued < 0 || w.KvUsedBlocks < 0 {
		return nil, fmt.Errorf("load sample of worker %d has a negative count", w.WorkerId)
	}
	return &sm.LoadSample{Worker: sm.WorkerID(w.WorkerId), WorkerEpoch: w.WorkerEpoch, At: clock.FromUnixNano(w.AtUnixNs),
		QueuedTokens: w.QueuedTokens, Running: w.Running, Queued: w.Queued, KVUsedBlocks: w.KvUsedBlocks}, nil
}

func decisionToWire(d route.Decision) *cairnv1.RouteResponse {
	return &cairnv1.RouteResponse{
		WorkerId: uint32(d.Worker), ClaimedBlocks: uint32(d.Claimed), NewPrefillTokens: uint32(d.NewPrefillTokens),
		Outstanding: d.Outstanding, QueuedTokens: d.QueuedTokens, Cost: d.Cost,
		SegmentsQueried: uint32(d.SegmentsQueried), SegmentsFailed: uint32(d.SegmentsFailed),
		HedgedLookups: uint32(d.Hedged), LookupNs: int64(d.Decided.Sub(d.Submitted)),
	}
}

func streamOfWire(worker, epoch, shard uint32, mapEpoch uint64) sm.StreamID {
	return sm.StreamID{Worker: sm.WorkerID(worker), WorkerEpoch: epoch, Shard: shard, MapEpoch: mapEpoch}
}

func offerToWire(o *sm.DigestOffer) *cairnv1.DigestOffer {
	return &cairnv1.DigestOffer{WorkerId: uint32(o.Stream.Worker), WorkerEpoch: o.Stream.WorkerEpoch, ShardId: o.Stream.Shard,
		MapEpoch: o.Stream.MapEpoch, OpVersion: o.OpVersion, HighSeq: o.HighSeq, Buckets: o.Buckets[:]}
}

func offerFromWire(w *cairnv1.DigestOffer) (*sm.DigestOffer, error) {
	if len(w.Buckets) != digest.Buckets {
		return nil, fmt.Errorf("digest offer has %d buckets, want %d", len(w.Buckets), digest.Buckets)
	}
	var d digest.Digest
	copy(d[:], w.Buckets)
	return &sm.DigestOffer{Stream: streamOfWire(w.WorkerId, w.WorkerEpoch, w.ShardId, w.MapEpoch), OpVersion: w.OpVersion,
		HighSeq: w.HighSeq, Buckets: &d}, nil
}

func checkBuckets(bs []uint32) error {
	for _, b := range bs {
		if b >= digest.Buckets {
			return fmt.Errorf("bucket %d out of range", b)
		}
	}
	return nil
}

func snapshotRequestToWire(r *sm.SnapshotRequest) *cairnv1.SnapshotRequest {
	return &cairnv1.SnapshotRequest{WorkerId: uint32(r.Stream.Worker), WorkerEpoch: r.Stream.WorkerEpoch, ShardId: r.Stream.Shard,
		MapEpoch: r.Stream.MapEpoch, HighSeq: r.HighSeq, Buckets: r.Buckets}
}

func snapshotRequestFromWire(w *cairnv1.SnapshotRequest) (*sm.SnapshotRequest, error) {
	if err := checkBuckets(w.Buckets); err != nil {
		return nil, fmt.Errorf("snapshot request: %w", err)
	}
	return &sm.SnapshotRequest{Stream: streamOfWire(w.WorkerId, w.WorkerEpoch, w.ShardId, w.MapEpoch), HighSeq: w.HighSeq,
		Buckets: w.Buckets}, nil
}

func snapshotToWire(s *sm.Snapshot) *cairnv1.Snapshot {
	b := batchToWire(&sm.MutationBatch{FirstSeq: 1, Mutations: s.Mutations})
	return &cairnv1.Snapshot{WorkerId: uint32(s.Stream.Worker), WorkerEpoch: s.Stream.WorkerEpoch, ShardId: s.Stream.Shard,
		MapEpoch: s.Stream.MapEpoch, OpVersion: s.OpVersion, HighSeq: s.HighSeq, Buckets: s.Buckets, Mutations: b.Mutations}
}

func snapshotFromWire(w *cairnv1.Snapshot) (*sm.Snapshot, error) {
	if err := checkBuckets(w.Buckets); err != nil {
		return nil, fmt.Errorf("snapshot: %w", err)
	}
	b, err := batchFromWire(&cairnv1.MutationBatch{FirstSeq: 1, Mutations: w.Mutations})
	if err != nil {
		return nil, fmt.Errorf("snapshot: %w", err)
	}
	return &sm.Snapshot{Stream: streamOfWire(w.WorkerId, w.WorkerEpoch, w.ShardId, w.MapEpoch), OpVersion: w.OpVersion,
		HighSeq: w.HighSeq, Buckets: w.Buckets, Mutations: b.Mutations}, nil
}

// ingestToWire converts a message an agent sends over Ingest.
func ingestToWire(m sm.Message) (*cairnv1.IngestRequest, error) {
	switch m := m.(type) {
	case *sm.MutationBatch:
		return &cairnv1.IngestRequest{Batch: batchToWire(m)}, nil
	case *sm.DigestOffer:
		return &cairnv1.IngestRequest{Digest: offerToWire(m)}, nil
	case *sm.Snapshot:
		return &cairnv1.IngestRequest{Snapshot: snapshotToWire(m)}, nil
	}
	return nil, fmt.Errorf("live: %T is not sent over Ingest", m)
}

// ingestFromWire converts a request received over Ingest; exactly one field
// must be set.
func ingestFromWire(req *cairnv1.IngestRequest) (sm.Message, error) {
	set := 0
	for _, ok := range []bool{req.Batch != nil, req.Digest != nil, req.Snapshot != nil} {
		if ok {
			set++
		}
	}
	if set != 1 {
		return nil, fmt.Errorf("ingest request sets %d of batch, digest and snapshot, want exactly one", set)
	}
	switch {
	case req.Batch != nil:
		return batchFromWire(req.Batch)
	case req.Digest != nil:
		return offerFromWire(req.Digest)
	default:
		return snapshotFromWire(req.Snapshot)
	}
}
