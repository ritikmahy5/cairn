package results

import (
	"strings"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/config"
)

// steady is a part's series: one sample a second from at (since the part's
// start), offering rate mutations a second with backlog unacknowledged,
// for n seconds; then, if drainAfter > 0, samples with the backlog gone.
func steady(at time.Duration, rate, backlog uint64, n, drainAfter int) []LoadBucket {
	var s []LoadBucket
	for i := range n {
		off := rate * uint64(i+1)
		s = append(s, LoadBucket{TNs: int64(at + time.Duration(i)*time.Second), Offered: off, Acked: off - backlog, Unacked: backlog})
	}
	for i := range drainAfter {
		off := rate * uint64(n)
		s = append(s, LoadBucket{TNs: int64(at + time.Duration(n+i)*time.Second), Offered: off, Acked: off})
	}
	return s
}

func TestMergeLoadSeriesSumsPartsOnTheEarliestStart(t *testing.T) {
	const t0 = int64(1_700_000_000_000_000_000)
	// Part 2 started 300 ms after part 1, so its samples fall 300 ms later
	// in the merged run's time and still round to the same seconds.
	parts := []LoadPart{
		{Part: 2, Parts: 2, StartUnixNs: t0 + 300e6, OfferEndNs: int64(10 * time.Second), Series: steady(time.Second, 300, 30, 10, 0)},
		{Part: 1, Parts: 2, StartUnixNs: t0, OfferEndNs: int64(10 * time.Second), Series: steady(time.Second, 100, 10, 10, 0)},
	}
	series, start, offerEnd, err := MergeLoadSeries(parts)
	if err != nil {
		t.Fatal(err)
	}
	if start != t0 || offerEnd != int64(10*time.Second+300*time.Millisecond) {
		t.Fatalf("start %d, offer end %d", start, offerEnd)
	}
	if len(series) != 10 {
		t.Fatalf("%d merged samples, want 10", len(series))
	}
	for i, b := range series {
		want := uint64(400 * (i + 1))
		if b.Offered != want || b.Acked != want-40 || b.Unacked != 40 {
			t.Fatalf("second %d: %+v, want offered %d with 40 unacknowledged", i+1, b, want)
		}
		// The later part's reading, so a merged sample is never earlier
		// than any reading summed into it.
		if b.TNs != int64(time.Duration(i+1)*time.Second+300*time.Millisecond) {
			t.Fatalf("second %d at %d ns", i+1, b.TNs)
		}
	}
	// The summary of the merged series is the fleet's: 400 mutations/s.
	cfg := config.Default()
	cfg.DurationS, cfg.WarmupS = 12, 2
	sum := ComputeLoadSummary(series, nil, &cfg, start, offerEnd)
	if sum.OfferedPerS == nil || *sum.OfferedPerS < 399 || *sum.OfferedPerS > 401 {
		t.Fatalf("merged offered rate %v, want about 400/s", sum.OfferedPerS)
	}
}

// A part stops sampling once its own backlog has drained; its counters can
// no longer change, so the merged run keeps them while the other part
// drains, and can see the whole fleet drain.
func TestMergeLoadSeriesCarriesADrainedPartForward(t *testing.T) {
	const t0 = int64(1_700_000_000_000_000_000)
	parts := []LoadPart{
		{Part: 1, Parts: 2, StartUnixNs: t0, OfferEndNs: int64(5 * time.Second), Series: steady(time.Second, 100, 10, 5, 1)},
		{Part: 2, Parts: 2, StartUnixNs: t0, OfferEndNs: int64(7 * time.Second), Series: steady(time.Second, 100, 10, 7, 2)},
	}
	series, start, offerEnd, err := MergeLoadSeries(parts)
	if err != nil {
		t.Fatal(err)
	}
	if len(series) != 9 {
		t.Fatalf("%d merged samples, want 9 (part 2's)", len(series))
	}
	last := series[len(series)-1]
	if last.Pending+last.Unacked != 0 || last.Offered != 1200 || last.Acked != 1200 {
		t.Fatalf("last merged sample %+v", last)
	}
	cfg := config.Default()
	cfg.DurationS, cfg.WarmupS = 5, 1
	if sum := ComputeLoadSummary(series, nil, &cfg, start, offerEnd); sum.DrainedAtNs == nil || *sum.DrainedAtNs != int64(8*time.Second) {
		t.Fatalf("drained at %v, want 8 s", sum.DrainedAtNs)
	}
}

// A second that some part did not sample (its sampler stalled) has no
// fleet total, so it is left out rather than summed from fewer parts.
func TestMergeLoadSeriesLeavesOutSecondsAPartMissed(t *testing.T) {
	a := steady(time.Second, 100, 0, 6, 0)
	b := steady(time.Second, 100, 0, 6, 0)
	b = append(b[:2], b[4:]...) // part 2 missed seconds 3 and 4
	series, _, _, err := MergeLoadSeries([]LoadPart{{Part: 1, Parts: 2, Series: a}, {Part: 2, Parts: 2, Series: b}})
	if err != nil {
		t.Fatal(err)
	}
	var secs []int64
	for _, s := range series {
		secs = append(secs, s.TNs/int64(time.Second))
	}
	if len(secs) != 4 || secs[1] != 2 || secs[2] != 5 {
		t.Fatalf("merged seconds %v, want [1 2 5 6]", secs)
	}
}

func TestMergeLoadSeriesRefusesPartsThatDoNotFormOneRun(t *testing.T) {
	s := steady(time.Second, 10, 0, 3, 0)
	for _, c := range []struct {
		name  string
		parts []LoadPart
		want  string
	}{
		{"none", nil, "no parts"},
		{"missing part", []LoadPart{{Part: 1, Parts: 3, Series: s}, {Part: 2, Parts: 3, Series: s}}, "parts 1 to 3"},
		{"duplicate part", []LoadPart{{Part: 1, Parts: 2, Series: s}, {Part: 1, Parts: 2, Series: s}}, "parts 1 to 2"},
		{"disagreeing count", []LoadPart{{Part: 1, Parts: 2, Series: s}, {Part: 2, Parts: 3, Series: s}}, "parts 1 to 2"},
		{"empty series", []LoadPart{{Part: 1, Parts: 2, Series: s}, {Part: 2, Parts: 2}}, "part 2 has no load samples"},
		{"apart in time", []LoadPart{{Part: 1, Parts: 2, Series: s}, {Part: 2, Parts: 2, StartUnixNs: int64(3 * time.Second), Series: s}}, "started 3s apart"},
	} {
		if _, _, _, err := MergeLoadSeries(c.parts); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: error %v, want one mentioning %q", c.name, err, c.want)
		}
	}
}
