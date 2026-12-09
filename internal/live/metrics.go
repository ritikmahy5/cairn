package live

import (
	"context"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/route"
)

// Metrics are read from the state machines at scrape time, so exporting
// them costs nothing between scrapes. A router's are read on its loop. A
// replica's are read under the lock its server holds for each call into
// it, never through its loop: a replica that cannot keep up has a full
// queue, and a scrape waiting behind it would lose the very counters that
// show how far behind it is.

// scrapeTimeout bounds how long a scrape waits for a busy loop.
const scrapeTimeout = 2 * time.Second

type metric struct {
	desc  *prometheus.Desc
	kind  prometheus.ValueType
	value func() float64
}

type collector struct {
	mu      sync.Mutex // concurrent scrapes share the values read
	metrics []metric
	read    func(ctx context.Context) error // refreshes the values the metrics read
}

func (c *collector) Describe(ch chan<- *prometheus.Desc) {
	for _, m := range c.metrics {
		ch <- m.desc
	}
}

func (c *collector) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), scrapeTimeout)
	defer cancel()
	if err := c.read(ctx); err != nil {
		for _, m := range c.metrics {
			ch <- prometheus.NewInvalidMetric(m.desc, err)
		}
		return
	}
	for _, m := range c.metrics {
		ch <- prometheus.MustNewConstMetric(m.desc, m.kind, m.value())
	}
}

func counter(name, help string, labels prometheus.Labels, v func() float64) metric {
	return metric{desc: prometheus.NewDesc(name, help, nil, labels), kind: prometheus.CounterValue, value: v}
}

func gauge(name, help string, labels prometheus.Labels, v func() float64) metric {
	return metric{desc: prometheus.NewDesc(name, help, nil, labels), kind: prometheus.GaugeValue, value: v}
}

// replicaSnapshot is what a replica's metrics read, taken on its loop.
type replicaSnapshot struct {
	st            index.Stats
	keys, entries int
}

func snapshotOf(r *index.Replica) replicaSnapshot {
	k, e := r.Size()
	return replicaSnapshot{r.Stats(), k, e}
}

// replicaMetrics are a replica's counters and sizes, read from *snap, and
// dropped counts its replies that had nowhere to go.
func replicaMetrics(labels prometheus.Labels, snap *replicaSnapshot, dropped func() uint64) []metric {
	u := func(f func() uint64) func() float64 { return func() float64 { return float64(f()) } }
	return []metric{
		counter("cairn_replica_batches_total", "Mutation batches received.", labels, u(func() uint64 { return snap.st.Batches })),
		counter("cairn_replica_duplicate_batches_total", "Batches already applied when they arrived.", labels, u(func() uint64 { return snap.st.Duplicates })),
		counter("cairn_replica_mutations_applied_total", "Mutations applied.", labels, u(func() uint64 { return snap.st.Applied })),
		counter("cairn_replica_early_batches_total", "Batches held because an earlier batch of their stream was missing.", labels, u(func() uint64 { return snap.st.EarlyHeld })),
		counter("cairn_replica_replay_requests_total", "Requests to agents to resend a stream from a gap.", labels, u(func() uint64 { return snap.st.ReplayRequests })),
		counter("cairn_replica_wrong_epoch_total", "Batches and lookups under a shard map this replica does not serve.", labels, u(func() uint64 { return snap.st.WrongShardOrEpoch })),
		counter("cairn_replica_lookups_total", "Lookup calls answered (a batched call counts once).", labels, u(func() uint64 { return snap.st.Lookups })),
		counter("cairn_replica_lookup_segments_total", "Segments looked up under this replica's shard map (a batched call carries several).", labels, u(func() uint64 { return snap.st.LookupSegments })),
		counter("cairn_replica_digest_offers_total", "Digest offers received from agents.", labels, u(func() uint64 { return snap.st.DigestOffers })),
		counter("cairn_replica_snapshots_total", "Snapshots applied to repair mismatched buckets.", labels, u(func() uint64 { return snap.st.Snapshots })),
		counter("cairn_replica_snapshot_buckets_total", "Mismatched buckets repaired by snapshots.", labels, u(func() uint64 { return snap.st.SnapshotBuckets })),
		counter("cairn_replica_replies_dropped_total", "Acknowledgements and lookup answers whose connection was gone or full.", labels, u(dropped)),
		gauge("cairn_replica_keys", "Distinct block keys held.", labels, func() float64 { return float64(snap.keys) }),
		gauge("cairn_replica_entries", "Block-on-worker entries held, including tombstones.", labels, func() float64 { return float64(snap.entries) }),
	}
}

// ReplicaCollector exports a replica's counters and sizes.
func (s *IndexServer) ReplicaCollector(labels prometheus.Labels) prometheus.Collector {
	var snap replicaSnapshot
	c := &collector{read: func(context.Context) error {
		s.mu.Lock()
		snap = snapshotOf(s.replica)
		s.mu.Unlock()
		return nil
	}}
	c.metrics = replicaMetrics(labels, &snap, s.Dropped.Load)
	return c
}

// RouterCollector exports a router's counters and, for a router keeping
// its own replica (as in simulation), that replica's under the replica
// metric names; a live full-replica router's copy is a FullCopy, with its
// own Collector.
func (s *RouterServer) RouterCollector(labels prometheus.Labels) prometheus.Collector {
	type snapshot struct {
		st      route.Stats
		replica replicaSnapshot
	}
	var snap snapshot
	full := s.router.Replica() != nil
	c := &collector{read: func(ctx context.Context) error {
		v, err := Query(ctx, s.loop, func() snapshot {
			out := snapshot{st: s.router.Stats()}
			if full {
				out.replica = snapshotOf(s.router.Replica())
			}
			return out
		})
		snap = v
		return err
	}}
	st := &snap.st
	u := func(f func() uint64) func() float64 { return func() float64 { return float64(f()) } }
	c.metrics = []metric{
		counter("cairn_router_decisions_total", "Requests routed.", labels, u(func() uint64 { return st.Decisions })),
		counter("cairn_router_lookups_sent_total", "Lookup calls sent to replicas, hedges included: one per segment, or one per shard when batched.", labels, u(func() uint64 { return st.LookupsSent })),
		counter("cairn_router_lookup_segments_sent_total", "Segments carried by the lookup calls sent, hedges included.", labels, u(func() uint64 { return st.SegmentsSent })),
		counter("cairn_router_lookup_responses_total", "Lookup answers used.", labels, u(func() uint64 { return st.LookupResponses })),
		counter("cairn_router_lookup_late_total", "Lookup answers that arrived after their segment was settled.", labels, u(func() uint64 { return st.LateResponses })),
		counter("cairn_router_lookup_timeouts_total", "Segments counted as unmatched because no answer came in time.", labels, u(func() uint64 { return st.LookupTimeouts })),
		counter("cairn_router_hedges_total", "Second lookups sent to another replica of a slow segment.", labels, u(func() uint64 { return st.Hedges })),
		counter("cairn_router_cache_hits_total", "Segments answered from the segment cache.", labels, u(func() uint64 { return st.CacheHits })),
		counter("cairn_router_cache_misses_total", "Segments looked up in the index while the segment cache is on.", labels, u(func() uint64 { return st.CacheMisses })),
		counter("cairn_router_wrong_epoch_responses_total", "Lookup answers under another shard map.", labels, u(func() uint64 { return st.WrongEpochResponses })),
		counter("cairn_router_lookup_errors_total", "Lookup calls that failed in transport.", labels, func() float64 { return float64(s.LookupErrors.Load()) }),
		counter("cairn_router_stale_load_samples_total", "Load samples older than the last one seen.", labels, u(func() uint64 { return st.StaleLoadSamples })),
	}
	if full {
		c.metrics = append(c.metrics, replicaMetrics(labels, &snap.replica, func() uint64 { return 0 })...)
	}
	return c
}
