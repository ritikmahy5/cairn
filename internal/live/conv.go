package live

import (
	"fmt"
	"math"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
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
	w := &cairnv1.LongestPrefixResponse{ServedMapEpoch: r.ServedMapEpoch,
		Matches: make([]*cairnv1.LongestPrefixResponse_WorkerMatch, len(r.Matches))}
	for i, m := range r.Matches {
		w.Matches[i] = &cairnv1.LongestPrefixResponse_WorkerMatch{WorkerId: uint32(m.Worker), Matched: m.Matched,
			WorkerEpoch: m.WorkerEpoch}
	}
	return w
}

func lookupResponseFromWire(w *cairnv1.LongestPrefixResponse, id uint64, keysSent int) (*sm.LookupResponse, error) {
	r := &sm.LookupResponse{ID: id, ServedMapEpoch: w.ServedMapEpoch, Matches: make([]sm.WorkerMatch, len(w.Matches))}
	for i, m := range w.Matches {
		if m == nil {
			return nil, fmt.Errorf("match %d is missing", i)
		}
		if int(m.Matched) > keysSent {
			return nil, fmt.Errorf("worker %d matched %d keys of the %d sent", m.WorkerId, m.Matched, keysSent)
		}
		r.Matches[i] = sm.WorkerMatch{Worker: sm.WorkerID(m.WorkerId), WorkerEpoch: m.WorkerEpoch, Matched: m.Matched}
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
