package detrand

import (
	"crypto/sha256"
	"encoding/binary"
	"math/rand/v2"
)

// Names of the random streams a run draws from. Each component draws
// only from its own stream, so changing how much randomness one component
// consumes (say, a new network fault) does not change what any other
// component sees.
const (
	StreamNetwork  = "network"
	StreamWorkload = "workload"
	StreamFaults   = "faults"
	StreamCost     = "cost"
	// StreamRouting is drawn by routing policies that draw (the random
	// baseline).
	StreamRouting = "routing"
)

// streamDomain separates stream-seed derivation from other hash uses.
const streamDomain = "cairn/des/stream/v1"

// Streams hands out independent, named random streams derived from one run
// seed. A stream's sequence depends only on the seed and its name, not on
// which other streams exist or the order in which they were requested.
// Streams is not safe for concurrent use.
//
// Simulation code should draw only with the integer methods (Uint64, IntN,
// Int64N, ...) and Float64, whose outputs are the same on every
// architecture. NormFloat64 and ExpFloat64 produce different values on arm64
// and amd64, so a run that uses them reproduces only on the architecture it
// was recorded on.
type Streams struct {
	seed   uint64
	byName map[string]*rand.Rand
}

// NewStreams returns the streams for a run with the given seed.
func NewStreams(seed uint64) *Streams {
	return &Streams{seed: seed, byName: map[string]*rand.Rand{}}
}

// Seed returns the run seed.
func (s *Streams) Seed() uint64 { return s.seed }

// Stream returns the stream with the given name, creating it on first use.
// Repeated calls with the same name return the same *rand.Rand.
func (s *Streams) Stream(name string) *rand.Rand {
	if r, ok := s.byName[name]; ok {
		return r
	}
	r := rand.New(rand.NewPCG(streamSeeds(s.seed, name)))
	s.byName[name] = r
	return r
}

// streamSeeds derives the two 64-bit PCG seeds of a stream from
// SHA-256(domain ‖ LE64(seed) ‖ name).
func streamSeeds(seed uint64, name string) (uint64, uint64) {
	h := sha256.New()
	h.Write([]byte(streamDomain))
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], seed)
	h.Write(b[:])
	h.Write([]byte(name))
	sum := h.Sum(nil)
	return binary.LittleEndian.Uint64(sum[0:8]), binary.LittleEndian.Uint64(sum[8:16])
}
