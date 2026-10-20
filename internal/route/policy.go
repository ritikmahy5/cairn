package route

import (
	"encoding/binary"
	"math"
	"math/rand/v2"

	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// Candidate is one worker a policy can choose, with what the router
// believes about it.
type Candidate struct {
	Worker sm.WorkerID
	// Matched is the number of leading blocks of the request the worker is
	// believed to have cached and able to reuse.
	Matched int
	// Outstanding is the number of requests running or queued on the
	// worker: the load that decides how long a new request waits for a slot.
	Outstanding int64
	// QueuedTokens is the prefill work waiting on the worker, in tokens.
	QueuedTokens int64
}

// Ask describes the request being placed.
type Ask struct {
	InputTokens, BlockSize int
	// PrefixTie breaks ties so that requests with the same first block go
	// to the same worker; RequestTie breaks them independently of content.
	PrefixTie, RequestTie uint64
}

// Choice is a policy's pick, with the terms that led to it.
type Choice struct {
	Worker sm.WorkerID
	// Index is the chosen candidate's position in the candidate list.
	Index int
	// Cost is the score the pick minimized (zero for policies without one).
	Cost float64
}

// Policy picks a worker for a request. Candidates are in a fixed order and
// never empty.
type Policy interface {
	Choose(a Ask, cands []Candidate) Choice
}

// Random picks uniformly, ignoring cache and load: the floor.
type Random struct{ R *rand.Rand }

// Choose implements Policy.
func (p Random) Choose(_ Ask, cands []Candidate) Choice {
	i := p.R.IntN(len(cands))
	return Choice{Worker: cands[i].Worker, Index: i}
}

// LeastLoaded picks the worker with the fewest outstanding requests, then
// the least queued prefill work. It ignores the cache entirely: ties are
// broken by the request, not its content, so requests sharing a prefix are
// not steered together.
type LeastLoaded struct{}

// Choose implements Policy.
func (LeastLoaded) Choose(a Ask, cands []Candidate) Choice {
	best := 0
	for i := 1; i < len(cands); i++ {
		c, b := cands[i], cands[best]
		switch {
		case c.Outstanding != b.Outstanding:
			if c.Outstanding < b.Outstanding {
				best = i
			}
		case c.QueuedTokens != b.QueuedTokens:
			if c.QueuedTokens < b.QueuedTokens {
				best = i
			}
		case rendezvous(a.RequestTie, c.Worker) < rendezvous(a.RequestTie, b.Worker):
			best = i
		}
	}
	return Choice{Worker: cands[best].Worker, Index: best}
}

// Score minimizes α·(prefill tokens not reused) + β·(queued prefill tokens)
// over the workers that stay within the cap of consistent hashing with
// bounded loads: counting the new request, no worker may hold more than
// ⌈(1+ε)·(outstanding+1)/workers⌉ requests. No worker takes much more than
// its share even when it holds the most popular prefixes, and at low load
// the ceiling still leaves room to follow the cache. Every cache-aware policy uses this scoring, so they
// differ only in what they believe each worker has cached. Ties go by the
// request's first block, so equal prefixes break ties the same way.
type Score struct {
	Alpha, Beta, Epsilon float64
}

// Choose implements Policy.
func (p Score) Choose(a Ask, cands []Candidate) Choice {
	// Float arithmetic is written with explicit conversions so that no
	// multiply and add are fused into one instruction: decisions must be
	// identical on every architecture.
	var total int64
	for _, c := range cands {
		total += c.Outstanding
	}
	share := float64(float64(total+1) / float64(len(cands)))
	limit := math.Ceil(float64(float64(1+p.Epsilon) * share))
	best, bestCost := -1, 0.0
	for i, c := range cands {
		if float64(c.Outstanding+1) > limit {
			continue
		}
		newTokens := a.InputTokens - c.Matched*a.BlockSize
		cost := float64(float64(p.Alpha*float64(newTokens)) + float64(p.Beta*float64(c.QueuedTokens)))
		if best < 0 || cost < bestCost || cost == bestCost && rendezvous(a.PrefixTie, c.Worker) < rendezvous(a.PrefixTie, cands[best].Worker) {
			best, bestCost = i, cost
		}
	}
	return Choice{Worker: cands[best].Worker, Index: best, Cost: bestCost}
}

// ask builds the tie keys of a request: its first block key, or a stand-in
// derived from its id when it has no full block.
func ask(inputTokens, blockSize int, chain []keys.BlockKey, requestID uint64) Ask {
	a := Ask{InputTokens: inputTokens, BlockSize: blockSize, RequestTie: mix64(requestID ^ 0x5bd1e9955bd1e995)}
	a.PrefixTie = a.RequestTie
	if len(chain) > 0 {
		a.PrefixTie = binary.LittleEndian.Uint64(chain[0][:8])
	}
	return a
}

// rendezvous ranks a worker for a key (highest-random-weight hashing).
func rendezvous(key uint64, w sm.WorkerID) uint64 {
	return mix64(key ^ mix64(uint64(w)+0x9e3779b97f4a7c15))
}

func mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ x>>31
}
