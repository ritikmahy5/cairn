package live

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	cairnv1 "github.com/ritikmahy5/cairn/gen/cairn/v1"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// A replica that cannot keep up has a full queue; its counters must still
// be readable then, or a run loses the measurements that show how far
// behind it is.
func TestReplicaMetricsAreReadWhileItsLoopIsBusy(t *testing.T) {
	c := startCluster(t)
	c.store(t, tokens(0, 6*bs+1))
	c.waitIndexed(t, 6)

	reg := prometheus.NewRegistry()
	reg.MustRegister(c.index.ReplicaCollector(prometheus.Labels{"node": "replica-0-0"}))

	// Hold the loop, as a long backlog of batches would.
	busy, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	if err := c.index.Loop().Do(context.Background(), func(sm.Time) []sm.Envelope {
		close(busy)
		<-release
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	<-busy

	start := time.Now()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took >= scrapeTimeout {
		t.Fatalf("the scrape took %v: it waited for the busy loop", took)
	}
	got := map[string]float64{}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			switch {
			case m.GetCounter() != nil:
				got[f.GetName()] = m.GetCounter().GetValue()
			case m.GetGauge() != nil:
				got[f.GetName()] = m.GetGauge().GetValue()
			}
		}
	}
	if got["cairn_replica_mutations_applied_total"] != 6 || got["cairn_replica_keys"] != 6 {
		t.Fatalf("applied %v, keys %v while the loop was busy; want 6 and 6",
			got["cairn_replica_mutations_applied_total"], got["cairn_replica_keys"])
	}
}

// The router's lookup histogram times what a run records per request as
// lookup_ns, so a dashboard reading it agrees with the run tables.
func TestRouterLookupHistogramObservesTheDecisionsLookupTime(t *testing.T) {
	c := startCluster(t)
	prompt := tokens(0, 6*bs+1)
	c.store(t, prompt)
	c.waitIndexed(t, 6)

	h := c.router.LookupHistogram(prometheus.Labels{"node": "router-1"})
	resp, err := cairnv1.NewRouterServiceClient(c.rconn).Route(context.Background(),
		&cairnv1.RouteRequest{NamespaceId: uint64(testNS.ID()), Tokens: prompt})
	if err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(h)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if len(families) != 1 || families[0].GetName() != "cairn_router_lookup_seconds" || len(families[0].GetMetric()) != 1 {
		t.Fatalf("gathered %v, want one cairn_router_lookup_seconds series", families)
	}
	m := families[0].GetMetric()[0]
	if l := m.GetLabel(); len(l) != 1 || l[0].GetName() != "node" || l[0].GetValue() != "router-1" {
		t.Fatalf("labels %v, want node=router-1", l)
	}
	hist := m.GetHistogram()
	if got := hist.GetSampleCount(); got != 1 {
		t.Fatalf("%d decisions observed, want 1", got)
	}
	if got, want := hist.GetSampleSum(), time.Duration(resp.LookupNs).Seconds(); got != want || want <= 0 {
		t.Fatalf("observed %v s, want the decision's lookup time %v s", got, want)
	}
}
