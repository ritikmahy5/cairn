package route

import (
	"encoding/binary"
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
	// Load is the worker's estimated queued prefill work, in tokens.
	Load int64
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
// never empty; tie is a key for breaking ties consistently (the request's
// first block key, or a stand-in when it has none).
type Policy interface {
	Choose(inputTokens, blockSize int, cands []Candidate, tie uint64) Choice
}

// Random picks uniformly, ignoring cache and load: the floor.
type Random struct{ R *rand.Rand }

// Choose implements Policy.
func (p Random) Choose(_, _ int, cands []Candidate, _ uint64) Choice {
	i := p.R.IntN(len(cands))
	return Choice{Worker: cands[i].Worker, Index: i}
}

// LeastLoaded picks the worker with the least queued work, ignoring the
// cache.
type LeastLoaded struct{}

// Choose implements Policy.
func (LeastLoaded) Choose(_, _ int, cands []Candidate, tie uint64) Choice {
	best := 0
	for i := 1; i < len(cands); i++ {
		c, b := cands[i], cands[best]
		if c.Load < b.Load || c.Load == b.Load && rendezvous(tie, c.Worker) < rendezvous(tie, b.Worker) {
			best = i
		}
	}
	return Choice{Worker: cands[best].Worker, Index: best}
}

// Score minimizes α·(prefill tokens not reused) + β·(queued tokens) over the
// workers whose load is at most (1+ε) times the mean, so no worker takes
// more than its share even when it holds the most popular prefixes. Every
// cache-aware policy uses this scoring, so they differ only in what they
// believe each worker has cached.
type Score struct {
	Alpha, Beta, Epsilon float64
}

// Choose implements Policy.
func (p Score) Choose(inputTokens, blockSize int, cands []Candidate, tie uint64) Choice {
	// Float arithmetic is written with explicit conversions so that no
	// multiply and add are fused into one instruction: decisions must be
	// identical on every architecture.
	var total int64
	for _, c := range cands {
		total += c.Load
	}
	mean := float64(float64(total) / float64(len(cands)))
	limit := float64(float64(1+p.Epsilon) * mean)
	best, bestCost := -1, 0.0
	for i, c := range cands {
		if float64(c.Load) > limit {
			continue
		}
		newTokens := inputTokens - c.Matched*blockSize
		cost := float64(float64(p.Alpha*float64(newTokens)) + float64(p.Beta*float64(c.Load)))
		if best < 0 || cost < bestCost || cost == bestCost && rendezvous(tie, c.Worker) < rendezvous(tie, cands[best].Worker) {
			best, bestCost = i, cost
		}
	}
	return Choice{Worker: cands[best].Worker, Index: best, Cost: bestCost}
}

// tieKey returns the consistent tie-breaking key of a request: its first
// block key, so requests with the same prefix break ties the same way.
func tieKey(chain []keys.BlockKey, requestID uint64) uint64 {
	if len(chain) == 0 {
		return mix64(requestID ^ 0x5bd1e9955bd1e995)
	}
	return binary.LittleEndian.Uint64(chain[0][:8])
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
