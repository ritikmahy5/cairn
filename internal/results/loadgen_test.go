package results

import "testing"

func scrapeOf(at int64, applied float64) *Scrape {
	return &Scrape{AtNs: at, Value: map[string]float64{"cairn_replica_mutations_applied_total": applied}}
}

func TestAppliedCountSurvivesAReplicaRestart(t *testing.T) {
	steady := []*Scrape{scrapeOf(1, 100), scrapeOf(2, 250), scrapeOf(3, 400)}
	if got := appliedBetween(steady); got != 300 {
		t.Fatalf("steady replica applied %v, want 300", got)
	}
	// Restarted between the second and third scrape, then applied 40 more.
	restarted := []*Scrape{scrapeOf(1, 100), scrapeOf(2, 250), scrapeOf(3, 40), scrapeOf(4, 90)}
	if got := appliedBetween(restarted); got != 150+40+50 {
		t.Fatalf("restarted replica applied %v, want 240", got)
	}
}
