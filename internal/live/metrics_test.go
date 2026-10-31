package live

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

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
