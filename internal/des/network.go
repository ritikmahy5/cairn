package des

import (
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/ritikmahy5/cairn/internal/detrand"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// StreamRouting is the random stream of routing policies that draw (the
// random baseline).
const StreamRouting = "routing"

// NetworkParams configures the simulated network.
type NetworkParams struct {
	// Median and P99 one-way latency. P99 == Median gives a constant
	// latency (which may be zero).
	Median, P99 time.Duration
	// Loss, Duplicate and Reorder are per-message probabilities for
	// unreliable messages. A reordered message skips its link's FIFO queue
	// and is delayed by up to an extra P99.
	Loss, Duplicate, Reorder float64
}

type link struct{ from, to sm.NodeID }

// NetworkStats counts what the network did.
type NetworkStats struct {
	Sent, Delivered, Dropped, Duplicated, Reordered uint64
}

// Network delivers messages between nodes on the scheduler's clock. By
// default messages on one link arrive in the order they were sent, as on a
// TCP connection; drops, duplicates and reordering are applied only to
// messages sent as unreliable.
type Network struct {
	sched   *Scheduler
	r       *rand.Rand
	p       NetworkParams
	latency detrand.LogNormal
	last    map[link]sm.Time // latest delivery time scheduled per link
	stats   NetworkStats
}

// NewNetwork returns a network drawing from r.
func NewNetwork(sched *Scheduler, r *rand.Rand, p NetworkParams) (*Network, error) {
	n := &Network{sched: sched, r: r, p: p, last: map[link]sm.Time{}}
	switch {
	case p.Median < 0 || p.P99 < p.Median:
		return nil, fmt.Errorf("des: network latency needs 0 <= median <= p99, got %v and %v", p.Median, p.P99)
	case p.Median > 0 && p.P99 > p.Median:
		l, err := detrand.NewLogNormal(float64(p.Median), float64(p.P99))
		if err != nil {
			return nil, err
		}
		n.latency = l
	}
	return n, nil
}

// Stats returns the network's counters.
func (n *Network) Stats() NetworkStats { return n.stats }

func (n *Network) sample() time.Duration {
	if n.p.P99 == n.p.Median {
		return n.p.Median
	}
	return time.Duration(n.latency.Sample(n.r))
}

// Send schedules a delivery from one node to another; deliver runs when the
// message arrives. Unreliable messages may be dropped, duplicated or
// reordered; reliable ones only get latency.
func (n *Network) Send(from, to sm.NodeID, reliable bool, label string, deliver func(now sm.Time)) {
	n.stats.Sent++
	copies := 1
	if !reliable {
		if n.p.Loss > 0 && n.r.Float64() < n.p.Loss {
			n.stats.Dropped++
			return
		}
		if n.p.Duplicate > 0 && n.r.Float64() < n.p.Duplicate {
			n.stats.Duplicated++
			copies = 2
		}
	}
	l := link{from, to}
	for range copies {
		at := n.sched.Now().Add(n.sample())
		if !reliable && n.p.Reorder > 0 && n.r.Float64() < n.p.Reorder {
			n.stats.Reordered++
			at = at.Add(time.Duration(n.r.Int64N(int64(n.p.P99) + 1)))
		} else {
			at = max(at, n.last[l])
			n.last[l] = at
		}
		n.sched.At(at, label, func(now sm.Time) {
			n.stats.Delivered++
			deliver(now)
		})
	}
}
