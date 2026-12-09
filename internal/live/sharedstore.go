package live

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// StoreNode is the node name of the shared store: under the shared-store
// baseline every segment of every chain belongs to it.
const StoreNode sm.NodeID = "redis"

// StoreMap is the shard map of the shared-store baseline: one shard, held
// by the store.
func StoreMap() *shardmap.Map { return shardmap.Single(1, StoreNode) }

// SharedStore is the shared-store baseline: one Redis holding, for every
// block key, a hash from worker to the incarnation that holds it. Agents
// write to it and routers read from it through the same calls they use
// with index replicas, so the baseline differs from the index only in
// where the entries live: one central store instead of partitioned,
// replicated replicas.
//
// Each worker's mutations come from one agent over one stream, applied in
// sequence order, so the last write for a (key, worker) is the newest.
// The store keeps no tombstones: the order guarantee makes them
// unnecessary for a single writer per worker.
type SharedStore struct {
	rdb *redis.Client

	mu      sync.Mutex
	applied map[sm.StreamID]uint64 // highest sequence number applied, per stream
}

var _ cairnv1.IndexServiceClient = (*SharedStore)(nil)

// NewSharedStore returns the baseline backed by the Redis at addr.
func NewSharedStore(addr string) *SharedStore {
	return &SharedStore{rdb: redis.NewClient(&redis.Options{Addr: addr}), applied: map[sm.StreamID]uint64{}}
}

// Close closes the Redis connection.
func (s *SharedStore) Close() error { return s.rdb.Close() }

// Clients returns index clients that send every node's traffic to the store.
func (s *SharedStore) Clients() IndexClients {
	return func(n sm.NodeID) (cairnv1.IndexServiceClient, error) {
		if n != StoreNode {
			return nil, fmt.Errorf("live: shared-store baseline asked for node %q; it has only %q", n, StoreNode)
		}
		return s, nil
	}
}

func storeKey(ns keys.NamespaceID, k keys.BlockKey) string {
	return fmt.Sprintf("cairn:%016x:%x", uint64(ns), k[:])
}

// LongestPrefix reads the workers of every key in one pipeline and reports,
// for each worker, how many leading keys it holds.
func (s *SharedStore) LongestPrefix(ctx context.Context, in *cairnv1.LongestPrefixRequest, _ ...grpc.CallOption) (*cairnv1.LongestPrefixResponse, error) {
	req, err := lookupFromWire(in, 0)
	if err != nil {
		return nil, err
	}
	pipe := s.rdb.Pipeline()
	cmds := make([]*redis.MapStringStringCmd, len(req.Keys))
	for i, k := range req.Keys {
		cmds[i] = pipe.HGetAll(ctx, storeKey(req.Namespace, k))
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("shared store: %w", err)
	}
	type match struct {
		epoch   uint32
		matched uint32
	}
	ms := map[string]*match{}
	for i, cmd := range cmds {
		for w, v := range cmd.Val() {
			e, err := strconv.ParseUint(v, 10, 32)
			if err != nil {
				return nil, fmt.Errorf("shared store: worker %s holds key %d with incarnation %q", w, i, v)
			}
			m := ms[w]
			switch {
			case i == 0:
				ms[w] = &match{epoch: uint32(e), matched: 1}
			case m != nil && m.matched == uint32(i) && m.epoch == uint32(e):
				// Only blocks of the same run of the worker extend its match.
				m.matched++
			}
		}
	}
	resp := &cairnv1.LongestPrefixResponse{ServedMapEpoch: in.MapEpoch}
	for w, m := range ms {
		id, err := strconv.ParseUint(w, 10, 32)
		if err != nil {
			return nil, fmt.Errorf("shared store: field %q is not a worker id", w)
		}
		resp.Matches = append(resp.Matches, &cairnv1.LongestPrefixResponse_WorkerMatch{WorkerId: uint32(id), Matched: m.matched, WorkerEpoch: m.epoch})
	}
	return resp, nil
}

// LongestPrefixBatch answers each segment as LongestPrefix would, one
// pipeline per segment: the batch saves the router calls, not the store
// round trips.
func (s *SharedStore) LongestPrefixBatch(ctx context.Context, in *cairnv1.LongestPrefixBatchRequest, _ ...grpc.CallOption) (*cairnv1.LongestPrefixBatchResponse, error) {
	resp := &cairnv1.LongestPrefixBatchResponse{ServedMapEpoch: in.MapEpoch,
		Segments: make([]*cairnv1.LongestPrefixBatchResponse_SegmentMatches, len(in.Segments))}
	for i, seg := range in.Segments {
		if seg == nil {
			return nil, fmt.Errorf("shared store: segment %d is missing", i)
		}
		r, err := s.LongestPrefix(ctx, &cairnv1.LongestPrefixRequest{NamespaceId: in.NamespaceId, Keys: seg.Keys,
			FirstDepth: seg.FirstDepth, MapEpoch: in.MapEpoch})
		if err != nil {
			return nil, err
		}
		resp.Segments[i] = &cairnv1.LongestPrefixBatchResponse_SegmentMatches{Matches: r.Matches}
	}
	return resp, nil
}

// Ingest returns a stream that applies each batch to the store as it is
// sent and acknowledges it, with the same sequence rules as a replica: a
// batch past a gap asks for a replay, and one already applied is only
// acknowledged again.
func (s *SharedStore) Ingest(ctx context.Context, _ ...grpc.CallOption) (grpc.BidiStreamingClient[cairnv1.IngestRequest, cairnv1.IngestResponse], error) {
	return &storeStream{s: s, ctx: ctx, acks: make(chan *cairnv1.IngestResponse, sinkQueue)}, nil
}

func (s *SharedStore) apply(ctx context.Context, b *sm.MutationBatch) (*sm.Ack, error) {
	s.mu.Lock()
	done := s.applied[b.Stream]
	s.mu.Unlock()
	last := b.FirstSeq + uint64(len(b.Mutations)) - 1
	ack := &sm.Ack{Stream: b.Stream, Watermark: done}
	switch {
	case b.FirstSeq > done+1:
		ack.NeedsReplay, ack.ReplayFrom = true, done+1
		return ack, nil
	case last <= done:
		return ack, nil
	}
	pipe := s.rdb.Pipeline()
	worker := strconv.FormatUint(uint64(b.Stream.Worker), 10)
	epoch := strconv.FormatUint(uint64(b.Stream.WorkerEpoch), 10)
	for _, m := range b.Mutations[done+1-b.FirstSeq:] {
		k := storeKey(m.Namespace, m.Key)
		if m.Op == sm.OpPut {
			pipe.HSet(ctx, k, worker, epoch)
		} else {
			pipe.HDel(ctx, k, worker)
		}
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("shared store: %w", err)
	}
	s.mu.Lock()
	s.applied[b.Stream] = last
	s.mu.Unlock()
	ack.Watermark = last
	return ack, nil
}

// storeStream is an Ingest stream into the store, in the agent's process.
type storeStream struct {
	s    *SharedStore
	ctx  context.Context
	acks chan *cairnv1.IngestResponse
}

func (st *storeStream) Send(req *cairnv1.IngestRequest) error {
	if req.Batch == nil {
		// The baseline has no anti-entropy: a single ordered writer per
		// worker into one store leaves nothing to reconcile.
		return nil
	}
	b, err := batchFromWire(req.Batch)
	if err != nil {
		return err
	}
	ack, err := st.s.apply(st.ctx, b)
	if err != nil {
		return err
	}
	select {
	case st.acks <- &cairnv1.IngestResponse{Ack: ackToWire(ack)}:
	default: // the agent retransmits; a lost ack costs a resend
	}
	return nil
}

func (st *storeStream) Recv() (*cairnv1.IngestResponse, error) {
	select {
	case a := <-st.acks:
		return a, nil
	case <-st.ctx.Done():
		return nil, io.EOF
	}
}

func (st *storeStream) Header() (metadata.MD, error) { return nil, nil }
func (st *storeStream) Trailer() metadata.MD         { return nil }
func (st *storeStream) CloseSend() error             { return nil }
func (st *storeStream) Context() context.Context     { return st.ctx }
func (st *storeStream) SendMsg(m any) error {
	req, ok := m.(*cairnv1.IngestRequest)
	if !ok {
		return fmt.Errorf("shared store: cannot send %T", m)
	}
	return st.Send(req)
}
func (st *storeStream) RecvMsg(m any) error {
	resp, err := st.Recv()
	if err != nil {
		return err
	}
	out, ok := m.(*cairnv1.IngestResponse)
	if !ok {
		return fmt.Errorf("shared store: cannot receive into %T", m)
	}
	out.Ack = resp.Ack
	return nil
}
