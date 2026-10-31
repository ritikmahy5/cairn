package results

import (
	"fmt"
	"slices"
	"time"
)

// A load-generator run can be split over several processes, usually on
// different machines, when one process cannot offer the whole fleet's
// load: each part runs a slice of the fleet's workers from a shared start
// instant and records its own time series, and the parts are merged into
// one run of the whole fleet.

// LoadPart is one part's record of a run split over several processes.
type LoadPart struct {
	Part  int `json:"part"` // 1-based
	Parts int `json:"parts"`
	// StartUnixNs is when the part's clock read zero, and OfferEndNs when
	// it stopped offering, since then.
	StartUnixNs int64        `json:"start_unix_ns"`
	OfferEndNs  int64        `json:"offer_end_ns"`
	Series      []LoadBucket `json:"-"`
}

// MaxPartSkew bounds how far apart the parts of one run may have started.
const MaxPartSkew = 2 * time.Second

// MergeLoadSeries combines the time series of parts that ran together into
// the series of the whole fleet, counted from the earliest part's start,
// which it returns with the time offering ended (the last part's end).
//
// Each part samples about once a second on its own schedule, so samples
// are matched by the second they fall nearest to in the merged time, and
// a merged sample carries the latest time of the samples summed into it.
// A second that some part did not sample has no fleet total and is left
// out. Once a part has stopped offering and its backlog has drained, its
// counters cannot change, so its last sample stands for it in later
// seconds: parts stop sampling when their own backlog drains, and the
// merged run must still see the whole fleet drain.
func MergeLoadSeries(parts []LoadPart) (series []LoadBucket, startUnixNs, offerEndNs int64, err error) {
	if len(parts) == 0 {
		return nil, 0, 0, fmt.Errorf("results: no parts to merge")
	}
	n := parts[0].Parts
	seen := make([]bool, max(n, 0)+1)
	for _, p := range parts {
		if len(parts) != n || p.Parts != n || p.Part < 1 || p.Part > n || seen[p.Part] {
			return nil, 0, 0, fmt.Errorf("results: want parts 1 to %d exactly once, got %s", n, partList(parts))
		}
		seen[p.Part] = true
	}
	startUnixNs, latest := parts[0].StartUnixNs, parts[0].StartUnixNs
	for _, p := range parts {
		if len(p.Series) == 0 {
			return nil, 0, 0, fmt.Errorf("results: part %d has no load samples", p.Part)
		}
		startUnixNs, latest = min(startUnixNs, p.StartUnixNs), max(latest, p.StartUnixNs)
	}
	if skew := time.Duration(latest - startUnixNs); skew > MaxPartSkew {
		return nil, 0, 0, fmt.Errorf("results: the parts started %v apart (at most %v): they did not run together", skew, MaxPartSkew)
	}

	type sample struct {
		at int64 // in the merged run's time
		b  LoadBucket
	}
	bySecond := make([]map[int64]sample, n)
	lastSecond := make([]int64, n)
	drained := make([]bool, n)
	var seconds []int64
	for i, p := range parts {
		shift := p.StartUnixNs - startUnixNs
		offerEndNs = max(offerEndNs, shift+p.OfferEndNs)
		bySecond[i] = map[int64]sample{}
		for _, b := range p.Series {
			at := shift + b.TNs
			k := (at + int64(time.Second)/2) / int64(time.Second)
			if _, dup := bySecond[i][k]; dup {
				continue // a stalled sampler caught up; the first sample stands
			}
			bySecond[i][k] = sample{at: at, b: b}
			seconds = append(seconds, k)
			lastSecond[i] = k
		}
		last := p.Series[len(p.Series)-1]
		drained[i] = last.TNs >= p.OfferEndNs && last.Pending+last.Unacked == 0 && last.Acked == last.Offered
	}
	slices.Sort(seconds)
	seconds = slices.Compact(seconds)
	for _, k := range seconds {
		var m LoadBucket
		m.TNs = -1
		complete := true
		for i := range parts {
			s, ok := bySecond[i][k]
			if !ok {
				if !drained[i] || k < lastSecond[i] {
					complete = false
					break
				}
				s = bySecond[i][lastSecond[i]]
			} else {
				m.TNs = max(m.TNs, s.at)
			}
			m.Offered += s.b.Offered
			m.Acked += s.b.Acked
			m.Pending += s.b.Pending
			m.Unacked += s.b.Unacked
			m.Dropped += s.b.Dropped
			m.Overflow += s.b.Overflow
		}
		if complete {
			series = append(series, m)
		}
	}
	return series, startUnixNs, offerEndNs, nil
}

func partList(parts []LoadPart) string {
	s := ""
	for i, p := range parts {
		if i > 0 {
			s += ", "
		}
		s += fmt.Sprintf("%d/%d", p.Part, p.Parts)
	}
	return s
}
