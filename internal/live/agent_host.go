package live

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/agent"
	"github.com/ritikmahy5/cairn/internal/membership"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// RouterClients returns the client for a router node.
type RouterClients func(node sm.NodeID) (cairnv1.RouterServiceClient, error)

// AgentHost drives one agent: it sends the agent's mutation batches to
// replicas over Ingest streams, its load samples to routers over
// ReportLoad streams, and its lease renewals to membership.
//
// Each destination has one stream per kind of message (mutations, load
// samples) and a bounded queue for each: a full-replica router takes both
// from the same agent. A message that finds the queue full, or the stream
// down, is dropped and counted: the agent retransmits unacknowledged
// batches and sends fresh load samples, so a drop costs what a lost packet
// costs in simulation.
type AgentHost struct {
	// mu is held for each call into the agent; each call that can change
	// the agent's counters publishes them to published before releasing it.
	mu       sync.Mutex
	agent    *agent.Agent
	loop     *Loop
	clock    *Clock
	replicas IndexClients
	routers  RouterClients
	members  membership.Membership
	registry sm.NodeID
	log      *slog.Logger

	ctx     context.Context
	out     map[streamKey]chan sm.Message // used only on the loop goroutine
	renewal chan sm.LeaseRenew

	published struct{ offered, pending, unacked, overflow atomic.Uint64 }

	Dropped       atomic.Uint64 // messages dropped before reaching a stream
	StreamErrors  atomic.Uint64 // streams that broke and were reopened
	RenewalErrors atomic.Uint64
}

// streamKey names one outgoing stream: a destination and whether the
// stream carries load samples (to a router) or mutations (to a replica,
// or to a full-replica router).
type streamKey struct {
	node sm.NodeID
	load bool
}

// streamQueue bounds the messages waiting for one stream.
const streamQueue = 4096

// NewAgentHost returns a host for a, whose lease renewals are addressed to
// registry. members may be nil when no membership is kept.
func NewAgentHost(a *agent.Agent, clock *Clock, replicas IndexClients, routers RouterClients,
	members membership.Membership, registry sm.NodeID, log *slog.Logger) *AgentHost {
	h := &AgentHost{agent: a, clock: clock, replicas: replicas, routers: routers, members: members, registry: registry,
		log: log, out: map[streamKey]chan sm.Message{}, renewal: make(chan sm.LeaseRenew, 1), ctx: context.Background()}
	h.loop = NewLoop(clock, h.tick, h.nextTick, h.send, 4096)
	return h
}

// call runs f, a call into the agent, under the lock, and publishes the
// counters it may have changed.
func (h *AgentHost) call(f func() []sm.Envelope) []sm.Envelope {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := f()
	p, u := h.agent.Backlog()
	s := h.agent.Stats()
	h.published.offered.Store(s.Mutations)
	h.published.pending.Store(p)
	h.published.unacked.Store(u)
	h.published.overflow.Store(s.BufferOverflow)
	return out
}

func (h *AgentHost) handle(now sm.Time, from sm.NodeID, m sm.Message) []sm.Envelope {
	return h.call(func() []sm.Envelope { return h.agent.Handle(now, from, m) })
}

func (h *AgentHost) tick(now sm.Time) []sm.Envelope {
	return h.call(func() []sm.Envelope { return h.agent.Tick(now) })
}

func (h *AgentHost) nextTick() (sm.Time, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.agent.NextTick()
}

// AgentCounters is a reading of an agent's counters.
type AgentCounters struct {
	Stats   agent.Stats
	Pending uint64 // mutations waiting to be batched
	Unacked uint64 // mutations sent but not yet acknowledged by every replica
}

// Counters reads the agent's counters between two of its calls. It waits
// for a call in progress to finish; Load does not.
func (h *AgentHost) Counters() AgentCounters {
	h.mu.Lock()
	defer h.mu.Unlock()
	p, u := h.agent.Backlog()
	return AgentCounters{Stats: h.agent.Stats(), Pending: p, Unacked: u}
}

// LoadCounters are the counters a load generator samples.
type LoadCounters struct {
	Offered  uint64 // mutations the agent has generated
	Pending  uint64 // waiting to be batched
	Unacked  uint64 // sent but not yet acknowledged by every replica
	Overflow uint64 // dropped because the agent's buffer was full
}

// Load returns the counters as the last call into the agent left them.
// It never waits: in a process with many busy agents, waiting for each
// one in turn, even briefly, can take longer than the sampling interval.
func (h *AgentHost) Load() LoadCounters {
	return LoadCounters{
		Offered:  h.published.offered.Load(),
		Pending:  h.published.pending.Load(),
		Unacked:  h.published.unacked.Load(),
		Overflow: h.published.overflow.Load(),
	}
}

// Loop returns the loop driving the agent; engine events and load reports
// enter through it.
func (h *AgentHost) Loop() *Loop { return h.loop }

// Run drives the agent until ctx ends.
func (h *AgentHost) Run(ctx context.Context) {
	h.ctx = ctx
	if h.members != nil {
		go h.renewals(ctx)
	}
	h.loop.Run(ctx)
}

// OnEngineEvent passes one engine cache event to the agent.
func (h *AgentHost) OnEngineEvent(ctx context.Context, ev agent.EngineEvent) error {
	return h.loop.Do(ctx, func(now sm.Time) []sm.Envelope {
		return h.call(func() []sm.Envelope { return h.agent.OnEngineEvent(now, ev) })
	})
}

// ReportLoad sends the worker's load to every router.
func (h *AgentHost) ReportLoad(ctx context.Context, l agent.Load) error {
	return h.loop.Do(ctx, func(now sm.Time) []sm.Envelope {
		return h.call(func() []sm.Envelope { return h.agent.ReportLoad(now, l) })
	})
}

func (h *AgentHost) send(envs []sm.Envelope) {
	for _, e := range envs {
		if r, ok := e.Msg.(*sm.LeaseRenew); ok && e.To == h.registry {
			select {
			case h.renewal <- *r:
			default: // a renewal is still in flight; the next tick sends another
			}
			continue
		}
		var key streamKey
		switch e.Msg.(type) {
		case *sm.MutationBatch, *sm.DigestOffer, *sm.Snapshot:
			key = streamKey{node: e.To}
		case *sm.LoadSample:
			key = streamKey{node: e.To, load: true}
		default:
			h.log.Error("agent sent a message no stream carries", "to", e.To, "type", fmt.Sprintf("%T", e.Msg))
			continue
		}
		ch := h.out[key]
		if ch == nil {
			ch = make(chan sm.Message, streamQueue)
			if key.load {
				go h.reportLoad(e.To, ch)
			} else {
				go h.ingest(e.To, ch)
			}
			h.out[key] = ch
		}
		select {
		case ch <- e.Msg:
		default:
			h.Dropped.Add(1)
		}
	}
}

func (h *AgentHost) renewals(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case r := <-h.renewal:
			if err := h.members.Renew(ctx, r); err != nil && ctx.Err() == nil {
				h.RenewalErrors.Add(1)
				h.log.Warn("lease renewal failed", "worker", r.Worker, "err", err)
			}
		}
	}
}

// reconnectDelay is how long a broken stream waits before reopening.
const reconnectDelay = 200 * time.Millisecond

// ingest carries batches to one replica and its acknowledgements back.
func (h *AgentHost) ingest(node sm.NodeID, ch chan sm.Message) {
	ctx := h.ctx
	for ctx.Err() == nil {
		err := h.ingestOnce(ctx, node, ch)
		if ctx.Err() != nil {
			return
		}
		h.StreamErrors.Add(1)
		h.log.Debug("ingest stream broke; reopening", "replica", node, "err", err)
		h.drain(ctx, ch, reconnectDelay)
	}
}

func (h *AgentHost) ingestOnce(ctx context.Context, node sm.NodeID, ch chan sm.Message) error {
	cli, err := h.replicas(node)
	if err != nil {
		return err
	}
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := cli.Ingest(sctx)
	if err != nil {
		return err
	}
	recvErr := make(chan error, 1)
	go func() {
		for {
			resp, err := stream.Recv()
			if err != nil {
				recvErr <- err
				return
			}
			var m sm.Message
			switch {
			case resp.Ack != nil && resp.SnapshotRequest == nil:
				m, err = ackFromWire(resp.Ack)
			case resp.SnapshotRequest != nil && resp.Ack == nil:
				m, err = snapshotRequestFromWire(resp.SnapshotRequest)
			default:
				err = fmt.Errorf("live: ingest response from %s sets neither or both of ack and snapshot request", node)
			}
			if err != nil {
				recvErr <- err
				return
			}
			if err := h.loop.Deliver(ctx, h.handle, node, m); err != nil {
				recvErr <- err
				return
			}
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-recvErr:
			return err
		case m := <-ch:
			req, err := ingestToWire(m)
			if err != nil {
				return err
			}
			if err := stream.Send(req); err != nil {
				return err
			}
		}
	}
}

// reportLoad carries load samples to one router.
func (h *AgentHost) reportLoad(node sm.NodeID, ch chan sm.Message) {
	ctx := h.ctx
	for ctx.Err() == nil {
		err := h.reportLoadOnce(ctx, node, ch)
		if ctx.Err() != nil {
			return
		}
		h.StreamErrors.Add(1)
		h.log.Debug("load stream broke; reopening", "router", node, "err", err)
		h.drain(ctx, ch, reconnectDelay)
	}
}

func (h *AgentHost) reportLoadOnce(ctx context.Context, node sm.NodeID, ch chan sm.Message) error {
	cli, err := h.routers(node)
	if err != nil {
		return err
	}
	stream, err := cli.ReportLoad(ctx)
	if err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case m := <-ch:
			l, ok := m.(*sm.LoadSample)
			if !ok {
				return fmt.Errorf("live: %T queued for a load stream", m)
			}
			if err := stream.Send(&cairnv1.ReportLoadRequest{Sample: loadToWire(l, h.clock)}); err != nil {
				_, cerr := stream.CloseAndRecv() // the real error, rather than io.EOF
				return errors.Join(err, cerr)
			}
		}
	}
}

// drain waits d while discarding what arrives for a broken stream: the
// destination is unreachable, so queued messages would arrive stale.
func (h *AgentHost) drain(ctx context.Context, ch chan sm.Message, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			return
		case <-ch:
			h.Dropped.Add(1)
		}
	}
}
