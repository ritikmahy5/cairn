package live

import (
	"context"
	"fmt"
	"sync"

	"github.com/prometheus/client_golang/prometheus"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// FullCopy is a full-replica router's copy of the whole index, applied by
// several goroutines: it is split into partitions by worker, each an
// index replica with its own loop, so agents' mutations are applied on as
// many cores as there are partitions. A worker's streams always go to the
// same partition (worker mod partitions), so each partition sees whole
// streams and sequencing, acknowledgements, replay and repair work as for
// any replica. A lookup asks every partition, each of which answers for
// its own workers only, and joins the answers.
//
// Partitions are applied on their own loops and looked up from the
// router's loop, so each is guarded by a mutex held for one apply or one
// lookup at a time.
type FullCopy struct {
	parts []*copyPart
	sinks replySinks
}

type copyPart struct {
	mu      sync.Mutex
	replica *index.Replica
	loop    *Loop
}

// NewFullCopy returns a copy of n ≥ 1 partitions, each a replica with
// configuration cfg, driven on clock. Run must be called for it to apply
// anything.
func NewFullCopy(n int, cfg index.Config, clock *Clock) *FullCopy {
	c := &FullCopy{sinks: replySinks{sinks: map[sm.NodeID]chan sm.Message{}}}
	for range max(1, n) {
		p := &copyPart{replica: index.NewReplica(cfg)}
		p.loop = NewLoop(clock, p.tick, p.nextTick, c.sinks.route, 4096)
		c.parts = append(c.parts, p)
	}
	return c
}

func (p *copyPart) handle(now sm.Time, from sm.NodeID, m sm.Message) []sm.Envelope {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.replica.Handle(now, from, m)
}

func (p *copyPart) tick(now sm.Time) []sm.Envelope {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.replica.Tick(now)
}

func (p *copyPart) nextTick() (sm.Time, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.replica.NextTick()
}

// Run drives every partition until ctx ends.
func (c *FullCopy) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, p := range c.parts {
		wg.Go(func() { p.loop.Run(ctx) })
	}
	wg.Wait()
}

// Partitions returns the number of partitions.
func (c *FullCopy) Partitions() int { return len(c.parts) }

// Lookup returns every worker's longest match of chain; a router's
// FullLookup.
func (c *FullCopy) Lookup(chain []keys.BlockKey) []sm.WorkerMatch {
	var out []sm.WorkerMatch
	for _, p := range c.parts {
		p.mu.Lock()
		out = append(out, p.replica.LongestPrefix(chain)...)
		p.mu.Unlock()
	}
	return out
}

// partOf returns the partition that applies worker w's streams.
func (c *FullCopy) partOf(w sm.WorkerID) *copyPart {
	return c.parts[int(uint64(w)%uint64(len(c.parts)))]
}

// deliver hands one Ingest message to its worker's partition.
func (c *FullCopy) deliver(ctx context.Context, from sm.NodeID, m sm.Message) error {
	var w sm.WorkerID
	switch m := m.(type) {
	case *sm.MutationBatch:
		w = m.Stream.Worker
	case *sm.DigestOffer:
		w = m.Stream.Worker
	case *sm.Snapshot:
		w = m.Stream.Worker
	default:
		return fmt.Errorf("live: %T sent to a full copy of the index", m)
	}
	p := c.partOf(w)
	return p.loop.Deliver(ctx, p.handle, from, m)
}

// Ingester returns the IndexService through which agents feed the copy.
// It answers no lookups: the router looks its copy up itself.
func (c *FullCopy) Ingester() cairnv1.IndexServiceServer { return copyIngest{c: c} }

type copyIngest struct {
	cairnv1.UnimplementedIndexServiceServer
	c *FullCopy
}

// Ingest implements IndexService.
func (i copyIngest) Ingest(stream cairnv1.IndexService_IngestServer) error {
	return serveIngest(stream, &i.c.sinks, i.c.deliver)
}

// Collector exports the copy's counters and sizes, summed over its
// partitions, under the replica metric names, so a full-replica router's
// ingest is measured as a replica's is.
func (c *FullCopy) Collector(labels prometheus.Labels) prometheus.Collector {
	var snap replicaSnapshot
	col := &collector{read: func(context.Context) error {
		var sum replicaSnapshot
		for _, p := range c.parts {
			p.mu.Lock()
			s := snapshotOf(p.replica)
			p.mu.Unlock()
			sum.st = sum.st.Plus(s.st)
			sum.keys += s.keys
			sum.entries += s.entries
		}
		snap = sum
		return nil
	}}
	col.metrics = replicaMetrics(labels, &snap, c.sinks.Dropped.Load)
	return col
}
