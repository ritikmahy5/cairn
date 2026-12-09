package live

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// IndexServer serves one index replica over gRPC.
//
// Each Ingest stream and each lookup call gets its own node name, so the
// replica's replies (acknowledgements, lookup answers) find their way back
// to the right connection: the replica sends acknowledgements to whichever
// connection delivered a stream's latest batch, so an agent that
// reconnects gets them on its new stream.
type IndexServer struct {
	cairnv1.UnimplementedIndexServiceServer
	replySinks

	// mu is held for each call into the replica, so its metrics can be
	// read between calls without queueing behind a busy loop.
	mu      sync.Mutex
	replica *index.Replica
	loop    *Loop
}

// replySinks routes a machine's replies to the connections they answer:
// each connection registers under its own node name, and an envelope
// addressed to that name goes to its queue.
type replySinks struct {
	next atomic.Uint64 // connection and call numbers

	mu    sync.Mutex
	sinks map[sm.NodeID]chan sm.Message

	// Replies with nowhere to go: the connection closed or its queue was
	// full. Agents retransmit and routers time out, as after a lost packet.
	Dropped atomic.Uint64
}

// sinkQueue bounds the replies waiting to be written to one connection.
const sinkQueue = 1024

// NewIndexServer returns a server for replica, driven by a loop on clock.
// Run must be called for it to make progress.
func NewIndexServer(replica *index.Replica, clock *Clock) *IndexServer {
	s := &IndexServer{replica: replica, replySinks: replySinks{sinks: map[sm.NodeID]chan sm.Message{}}}
	s.loop = NewLoop(clock, s.tick, s.nextTick, s.route, 4096)
	return s
}

func (s *IndexServer) handle(now sm.Time, from sm.NodeID, m sm.Message) []sm.Envelope {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.replica.Handle(now, from, m)
}

func (s *IndexServer) tick(now sm.Time) []sm.Envelope {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.replica.Tick(now)
}

func (s *IndexServer) nextTick() (sm.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.replica.NextTick()
}

// Run drives the replica until ctx ends.
func (s *IndexServer) Run(ctx context.Context) { s.loop.Run(ctx) }

// Loop returns the loop driving the replica.
func (s *IndexServer) Loop() *Loop { return s.loop }

func (s *replySinks) route(envs []sm.Envelope) {
	for _, e := range envs {
		s.mu.Lock()
		ch := s.sinks[e.To]
		s.mu.Unlock()
		if ch == nil {
			s.Dropped.Add(1)
			continue
		}
		select {
		case ch <- e.Msg:
		default:
			s.Dropped.Add(1)
		}
	}
}

func (s *replySinks) register(prefix string, queue int) (sm.NodeID, chan sm.Message) {
	id := sm.NodeID(prefix + strconv.FormatUint(s.next.Add(1), 10))
	ch := make(chan sm.Message, queue)
	s.mu.Lock()
	s.sinks[id] = ch
	s.mu.Unlock()
	return id, ch
}

func (s *replySinks) unregister(id sm.NodeID) {
	s.mu.Lock()
	delete(s.sinks, id)
	s.mu.Unlock()
}

// Ingest implements IndexService.
func (s *IndexServer) Ingest(stream cairnv1.IndexService_IngestServer) error {
	return serveIngest(stream, &s.replySinks, func(ctx context.Context, from sm.NodeID, m sm.Message) error {
		return s.loop.Deliver(ctx, s.handle, from, m)
	})
}

// serveIngest carries one agent's Ingest stream: batches, digest offers
// and snapshots go to deliver, which hands them to whatever applies them,
// and the acknowledgements and snapshot requests addressed to the stream
// go back on it.
func serveIngest(stream cairnv1.IndexService_IngestServer, s *replySinks,
	deliver func(ctx context.Context, from sm.NodeID, m sm.Message) error) error {
	ctx := stream.Context()
	id, acks := s.register("ingest-", sinkQueue)
	defer s.unregister(id)
	errc := make(chan error, 1)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case m := <-acks:
				var resp *cairnv1.IngestResponse
				switch m := m.(type) {
				case *sm.Ack:
					resp = &cairnv1.IngestResponse{Ack: ackToWire(m)}
				case *sm.SnapshotRequest:
					resp = &cairnv1.IngestResponse{SnapshotRequest: snapshotRequestToWire(m)}
				default:
					errc <- fmt.Errorf("live: replica sent %T to an ingest stream", m)
					return
				}
				if err := stream.Send(resp); err != nil {
					errc <- err
					return
				}
			}
		}
	}()
	for {
		req, err := stream.Recv()
		if err != nil {
			return err // io.EOF when the agent closes its side: a clean end
		}
		m, err := ingestFromWire(req)
		if err != nil {
			return status.Errorf(codes.InvalidArgument, "ingest: %v", err)
		}
		if err := deliver(ctx, id, m); err != nil {
			return err
		}
		select {
		case err := <-errc:
			return err
		default:
		}
	}
}

// LongestPrefix implements IndexService.
func (s *IndexServer) LongestPrefix(ctx context.Context, req *cairnv1.LongestPrefixRequest) (*cairnv1.LongestPrefixResponse, error) {
	id, reply := s.register("lookup-", 1)
	defer s.unregister(id)
	l, err := lookupFromWire(req, 0)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "longest prefix: %v", err)
	}
	if err := s.loop.Deliver(ctx, s.handle, id, l); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	select {
	case m := <-reply:
		r, ok := m.(*sm.LookupResponse)
		if !ok {
			return nil, status.Errorf(codes.Internal, "replica answered a lookup with %T", m)
		}
		if r.ServedMapEpoch != req.MapEpoch {
			return nil, wrongEpoch(r.ServedMapEpoch)
		}
		return lookupResponseToWire(r), nil
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
}

// LongestPrefixBatch implements IndexService.
func (s *IndexServer) LongestPrefixBatch(ctx context.Context, req *cairnv1.LongestPrefixBatchRequest) (*cairnv1.LongestPrefixBatchResponse, error) {
	id, reply := s.register("lookup-", 1)
	defer s.unregister(id)
	b, err := lookupBatchFromWire(req, 0)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "longest prefix batch: %v", err)
	}
	if err := s.loop.Deliver(ctx, s.handle, id, b); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	select {
	case m := <-reply:
		r, ok := m.(*sm.LookupBatchResponse)
		if !ok {
			return nil, status.Errorf(codes.Internal, "replica answered a batch lookup with %T", m)
		}
		if r.ServedMapEpoch != req.MapEpoch {
			return nil, wrongEpoch(r.ServedMapEpoch)
		}
		return lookupBatchResponseToWire(r), nil
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
}

// wrongEpoch is the error for a request under a shard map the server has
// not adopted; the caller refreshes its map and retries.
func wrongEpoch(served uint64) error {
	st, err := status.New(codes.FailedPrecondition, fmt.Sprintf("server is at shard map epoch %d", served)).
		WithDetails(&cairnv1.WrongEpoch{ServerMapEpoch: served})
	if err != nil {
		return status.Errorf(codes.Internal, "attach epoch detail: %v", err)
	}
	return st.Err()
}

// servedEpoch extracts the server's epoch from a wrongEpoch error.
func servedEpoch(err error) (uint64, bool) {
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.FailedPrecondition {
		return 0, false
	}
	for _, d := range st.Details() {
		if w, ok := d.(*cairnv1.WrongEpoch); ok {
			return w.ServerMapEpoch, true
		}
	}
	return 0, false
}
