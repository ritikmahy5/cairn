package results

import (
	"testing"

	"github.com/ritikmahy5/cairn/internal/config"
)

func scrapeOf(at int64, applied float64) *Scrape {
	return &Scrape{AtNs: at, Value: map[string]float64{"cairn_replica_mutations_applied_total": applied}}
}

func TestAppliedCountSurvivesAReplicaRestart(t *testing.T) {
	steady := []*Scrape{scrapeOf(1, 100), scrapeOf(2, 250), scrapeOf(3, 400)}
	if got := counterBetween(steady, "cairn_replica_mutations_applied_total"); got != 300 {
		t.Fatalf("steady replica applied %v, want 300", got)
	}
	// Restarted between the second and third scrape, then applied 40 more.
	restarted := []*Scrape{scrapeOf(1, 100), scrapeOf(2, 250), scrapeOf(3, 40), scrapeOf(4, 90)}
	if got := counterBetween(restarted, "cairn_replica_mutations_applied_total"); got != 150+40+50 {
		t.Fatalf("restarted replica applied %v, want 240", got)
	}
}

// loadConfig is a live run measured from 2 s to 10 s.
func loadConfig(t *testing.T) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte("experiment: index-scaling\nmode: live\nseed: 1\nduration_s: 10\nwarmup_s: 2\nworkload:\n  kind: mutations\n"))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

const sec = int64(1e9)

func replicaScrapes(node string, at []int64, applied []float64) []Scrape {
	var ss []Scrape
	for i := range at {
		ss = append(ss, Scrape{Node: node, AtNs: at[i], Value: map[string]float64{"cairn_replica_mutations_applied_total": applied[i]}})
	}
	return ss
}

func TestLoadSummaryMeasuresTheWindow(t *testing.T) {
	series := []LoadBucket{
		{TNs: 1 * sec, Offered: 100},
		{TNs: 2 * sec, Offered: 200, Acked: 150, Unacked: 50},
		{TNs: 6 * sec, Offered: 600, Acked: 500, Unacked: 100},
		{TNs: 10 * sec, Offered: 1000, Acked: 980, Pending: 5, Unacked: 15},
	}
	scrapes := replicaScrapes("replica-0-0", []int64{2 * sec, 10 * sec}, []float64{100, 900})
	s := ComputeLoadSummary(series, scrapes, loadConfig(t), 0, 10*sec)
	if s.OfferedPerS == nil || *s.OfferedPerS != 100 || s.AckedPerS == nil || *s.AckedPerS != 103.75 {
		t.Fatalf("offered %v, acked %v per second; want 100 and 103.75", s.OfferedPerS, s.AckedPerS)
	}
	if s.AppliedPerS == nil || *s.AppliedPerS != 100 {
		t.Fatalf("applied %v per second, want 100", s.AppliedPerS)
	}
	if s.BacklogEnd == nil || *s.BacklogEnd != 20 || s.BacklogMax == nil || *s.BacklogMax != 100 {
		t.Fatalf("backlog end %v, max %v; want 20 and 100", s.BacklogEnd, s.BacklogMax)
	}
}

// A load generator starved of CPU can miss the whole window. Nothing was
// measured then, and the summary must not say zero.
func TestLoadSummaryLeavesAnUnmeasuredWindowEmpty(t *testing.T) {
	series := []LoadBucket{{TNs: 1 * sec, Offered: 100}, {TNs: 66 * sec, Offered: 9000, Acked: 10}}
	scrapes := replicaScrapes("replica-0-0", []int64{2 * sec, 10 * sec}, []float64{100, 900})
	s := ComputeLoadSummary(series, scrapes, loadConfig(t), 0, 10*sec)
	if s.OfferedPerS != nil || s.AckedPerS != nil || s.BacklogEnd != nil || s.BacklogMax != nil {
		t.Fatalf("no load sample in the window, yet offered %v, acked %v, backlog end %v, max %v",
			s.OfferedPerS, s.AckedPerS, s.BacklogEnd, s.BacklogMax)
	}
}

// The total applied rate is only known if every replica's is.
func TestLoadSummaryHasNoTotalWhenAReplicaWasNotMeasured(t *testing.T) {
	series := []LoadBucket{{TNs: 2 * sec, Offered: 200}, {TNs: 10 * sec, Offered: 1000}}
	scrapes := append(replicaScrapes("replica-0-0", []int64{2 * sec, 10 * sec}, []float64{100, 900}),
		replicaScrapes("replica-1-0", []int64{3 * sec}, []float64{50})...)
	s := ComputeLoadSummary(series, scrapes, loadConfig(t), 0, 10*sec)
	if s.AppliedPerS != nil {
		t.Fatalf("replica-1-0 has one scrape in the window, yet the total applied rate is %v", *s.AppliedPerS)
	}
	if s.Replicas[0].AppliedPerS == nil || *s.Replicas[0].AppliedPerS != 100 {
		t.Fatalf("replica-0-0 applied %v per second, want 100", s.Replicas[0].AppliedPerS)
	}
}
