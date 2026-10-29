package live

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/membership"
	"github.com/ritikmahy5/cairn/internal/route"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// IndexClients returns the client for an index replica node.
type IndexClients func(node sm.NodeID) (cairnv1.IndexServiceClient, error)

// RouterServer serves one router over gRPC. It sends the router's segment
// lookups to replicas as LongestPrefix calls and feeds it membership
// changes and load samples. A full-replica router also takes agents'
// mutations, over the IndexService Ingest stream that Ingester serves, and
// applies them to its own copy of the index on its loop.
type RouterServer struct {
	cairnv1.UnimplementedRouterServiceServer
	ingest replySinks // the embedded replica's replies to Ingest streams

	router  *route.Router
	ns      keys.NamespaceID
	loop    *Loop
	clients IndexClients
	timeout time.Duration // bound on one lookup call
	nextID  atomic.Uint64

	mu      sync.Mutex
	waiting map[uint64]chan route.Decision

	// ctx bounds lookup calls started by the loop; set by Run.
	ctx context.Context

	// Lookups that failed in transport (replica down, call timed out). The
	// router counts the segment as unmatched when its own timeout fires.
	LookupErrors atomic.Uint64
}

// NewRouterServer returns a server for router, whose namespace is ns.
// timeout bounds each lookup call; it should equal the router's lookup
// timeout, after which the answer is useless anyway.
func NewRouterServer(router *route.Router, ns keys.NamespaceID, clock *Clock, clients IndexClients, timeout time.Duration) *RouterServer {
	s := &RouterServer{router: router, ns: ns, clients: clients, timeout: timeout, waiting: map[uint64]chan route.Decision{},
		ctx: context.Background(), ingest: replySinks{sinks: map[sm.NodeID]chan sm.Message{}}}
	s.loop = NewLoop(clock, s.tick, router.NextTick, s.send, 4096)
	return s
}

// Loop returns the loop driving the router.
func (s *RouterServer) Loop() *Loop { return s.loop }

// Run drives the router until ctx ends. If m is not nil it also follows
// worker membership from m, and stops early with an error if following
// fails (an unreadable membership record must not go unnoticed).
func (s *RouterServer) Run(ctx context.Context, m membership.Membership) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s.ctx = ctx
	errc := make(chan error, 1)
	if m != nil {
		go func() {
			err := m.WatchWorkers(ctx, func(u sm.MembershipUpdate) {
				_ = s.loop.Deliver(ctx, s.handle, "membership", &u)
			})
			cancel()
			errc <- err
		}()
	}
	if m != nil {
		go s.heartbeats(ctx, m)
	}
	s.loop.Run(ctx)
	if m != nil {
		if err := <-errc; err != nil && !errors.Is(err, context.Canceled) {
			return fmt.Errorf("live: following worker membership: %w", err)
		}
	}
	return nil
}

func (s *RouterServer) tick(now sm.Time) []sm.Envelope {
	ds, envs := s.router.Tick(now)
	s.decided(ds)
	return envs
}

func (s *RouterServer) handle(now sm.Time, from sm.NodeID, m sm.Message) []sm.Envelope {
	ds, envs := s.router.Handle(now, from, m)
	s.decided(ds)
	return envs
}

func (s *RouterServer) decided(ds []route.Decision) {
	if len(ds) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range ds {
		if ch := s.waiting[d.RequestID]; ch != nil {
			ch <- d // buffered; each request is decided once
			delete(s.waiting, d.RequestID)
		}
	}
}

// send starts a lookup call for every lookup the router emits. Calls run
// concurrently, and their answers re-enter the loop as messages from the
// replica, so a slow replica delays only its own segment. Anything else
// is a full-replica router's reply to an agent (an acknowledgement or a
// snapshot request) and goes back on that agent's Ingest stream.
func (s *RouterServer) send(envs []sm.Envelope) {
	var replies []sm.Envelope
	for _, e := range envs {
		if l, ok := e.Msg.(*sm.LookupRequest); ok {
			go s.lookup(e.To, l)
			continue
		}
		replies = append(replies, e)
	}
	if len(replies) > 0 {
		s.ingest.route(replies)
	}
}

// Ingester returns the IndexService of a full-replica router: agents'
// Ingest streams feed the router's own copy of the index. It answers no
// lookups (the router looks its copy up itself).
func (s *RouterServer) Ingester() cairnv1.IndexServiceServer { return routerIngest{s: s} }

type routerIngest struct {
	cairnv1.UnimplementedIndexServiceServer
	s *RouterServer
}

// Ingest implements IndexService.
func (r routerIngest) Ingest(stream cairnv1.IndexService_IngestServer) error {
	return serveIngest(stream, &r.s.ingest, r.s.loop, r.s.handle)
}

func (s *RouterServer) lookup(node sm.NodeID, l *sm.LookupRequest) {
	cli, err := s.clients(node)
	if err != nil {
		s.LookupErrors.Add(1)
		return
	}
	ctx, cancel := context.WithTimeout(s.ctx, s.timeout)
	resp, err := cli.LongestPrefix(ctx, lookupToWire(l))
	cancel()
	var r *sm.LookupResponse
	if err == nil {
		r, err = lookupResponseFromWire(resp, l.ID, len(l.Keys))
	} else if epoch, ok := servedEpoch(err); ok {
		// Answered under another shard map: the router treats it like the
		// simulator's epoch-mismatch reply.
		r, err = &sm.LookupResponse{ID: l.ID, ServedMapEpoch: epoch}, nil
	}
	if err != nil {
		s.LookupErrors.Add(1)
		return
	}
	_ = s.loop.Deliver(s.ctx, s.handle, node, r)
}

// Route implements RouterService.
func (s *RouterServer) Route(ctx context.Context, req *cairnv1.RouteRequest) (*cairnv1.RouteResponse, error) {
	if keys.NamespaceID(req.NamespaceId) != s.ns {
		return nil, status.Errorf(codes.InvalidArgument, "route: namespace %d is not this router's namespace %d", req.NamespaceId, s.ns)
	}
	if len(req.Tokens) == 0 {
		return nil, status.Error(codes.InvalidArgument, "route: request has no tokens")
	}
	id := s.nextID.Add(1)
	ch := make(chan route.Decision, 1)
	s.mu.Lock()
	s.waiting[id] = ch
	s.mu.Unlock()
	err := s.loop.Do(ctx, func(now sm.Time) []sm.Envelope {
		ds, envs := s.router.Submit(now, route.Request{ID: id, Tokens: req.Tokens})
		s.decided(ds)
		return envs
	})
	if err != nil {
		s.forget(id)
		return nil, status.FromContextError(err).Err()
	}
	select {
	case d := <-ch:
		if d.NoLiveWorker {
			return nil, status.Error(codes.Unavailable, "route: no worker holds a live lease")
		}
		return decisionToWire(d), nil
	case <-ctx.Done():
		// The router still decides the request; the decision is dropped.
		s.forget(id)
		return nil, status.FromContextError(ctx.Err()).Err()
	}
}

func (s *RouterServer) forget(id uint64) {
	s.mu.Lock()
	delete(s.waiting, id)
	s.mu.Unlock()
}

// ReportLoad implements RouterService.
func (s *RouterServer) ReportLoad(stream cairnv1.RouterService_ReportLoadServer) error {
	ctx := stream.Context()
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stream.SendAndClose(&cairnv1.ReportLoadResponse{})
		}
		if err != nil {
			return err
		}
		l, err := loadFromWire(req.Sample, s.loop.clock)
		if err != nil {
			return status.Errorf(codes.InvalidArgument, "report load: %v", err)
		}
		if err := s.loop.Deliver(ctx, s.handle, "load", l); err != nil {
			return status.FromContextError(err).Err()
		}
	}
}

// heartbeatEvery is how often the router checks that the membership store
// answers.
const heartbeatEvery = time.Second

// heartbeats feeds the router a membership heartbeat whenever the store
// answers a probe, so the router can tell an unchanged fleet from an
// unreachable store and stop trusting its view after the maximum freeze.
func (s *RouterServer) heartbeats(ctx context.Context, m membership.Membership) {
	t := time.NewTicker(heartbeatEvery)
	defer t.Stop()
	for {
		if m.Probe(ctx) == nil {
			_ = s.loop.Deliver(ctx, s.handle, "membership", &sm.MembershipHeartbeat{})
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
