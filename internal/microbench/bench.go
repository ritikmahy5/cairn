package microbench

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"runtime"
	"testing"

	"lukechampine.com/blake3"

	"github.com/ritikmahy5/cairn/internal/keys"
)

// Params are the fixed inputs of the suite. They are recorded with every
// run so a result can be reproduced.
type Params struct {
	// MemoryKeys is the number of distinct keys loaded for the memory
	// measurement and the apply benchmark.
	MemoryKeys int `yaml:"memory_keys" json:"memory_keys"`
	// WorkersPerKey is the mix of how many workers hold a key, as
	// (workers, percent of keys) pairs; percents sum to 100.
	WorkersPerKey [][2]int `yaml:"workers_per_key" json:"workers_per_key"`
	// ChainTokens is the prompt length used for key derivation.
	ChainTokens int `yaml:"chain_tokens" json:"chain_tokens"`
	BlockSize   int `yaml:"block_size" json:"block_size"`
	// SegmentLengths are the lookup lengths benchmarked.
	SegmentLengths []int `yaml:"segment_lengths" json:"segment_lengths"`
	// LookupWorkers is how many workers hold each looked-up chain.
	LookupWorkers int    `yaml:"lookup_workers" json:"lookup_workers"`
	Seed          uint64 `yaml:"seed" json:"seed"`
}

// DefaultParams returns the parameters of the standard suite.
func DefaultParams() Params {
	return Params{
		MemoryKeys:     1_000_000,
		WorkersPerKey:  [][2]int{{1, 80}, {2, 15}, {4, 4}, {16, 1}},
		ChainTokens:    4096,
		BlockSize:      16,
		SegmentLengths: []int{1, 4, 16, 64, 256},
		LookupWorkers:  8,
		Seed:           1,
	}
}

// Benchmark is one named benchmark function.
type Benchmark struct {
	Name string
	F    func(b *testing.B)
}

// Suite returns every benchmark for p.
func Suite(p Params) []Benchmark {
	var suite []Benchmark
	for _, name := range []string{"sha256", "blake3"} {
		suite = append(suite, Benchmark{"derive_chain/" + name, func(b *testing.B) { benchDerive(b, p, name) }})
	}
	for _, name := range []string{"slice", "inline"} {
		suite = append(suite, Benchmark{"apply/" + name, func(b *testing.B) { benchApply(b, p, name) }})
		for _, g := range p.SegmentLengths {
			suite = append(suite, Benchmark{fmt.Sprintf("lookup/%s/g=%d", name, g), func(b *testing.B) { benchLookup(b, p, name, g) }})
		}
	}
	return suite
}

func newLayout(name string) layout {
	switch name {
	case "slice":
		return newSliceLayout()
	case "inline":
		return newInlineLayout()
	}
	panic("microbench: unknown layout " + name)
}

func randomKeys(r *rand.Rand, n int) []keys.BlockKey {
	ks := make([]keys.BlockKey, n)
	for i := range ks {
		binary.LittleEndian.PutUint64(ks[i][:8], r.Uint64())
		binary.LittleEndian.PutUint64(ks[i][8:], r.Uint64())
	}
	return ks
}

// workersFor returns how many workers hold the i-th of n keys under the mix.
func workersFor(mix [][2]int, i, n int) int {
	cum := 0
	for _, m := range mix {
		cum += m[1]
		if i*100 < cum*n {
			return m[0]
		}
	}
	return mix[len(mix)-1][0]
}

// load fills l with the parameter mix and returns the number of entries.
func load(l layout, p Params, ks []keys.BlockKey) int {
	entries := 0
	for i, k := range ks {
		for w := range workersFor(p.WorkersPerKey, i, len(ks)) {
			l.apply(k, uint32(w), 1, uint64(i+1), 0, true)
			entries++
		}
	}
	return entries
}

// deriveChainWith is keys.DeriveChain with the hash function as a
// parameter and the same input layout, so the two hashes are compared on
// identical work.
func deriveChainWith(sum func([]byte) [32]byte, ns keys.NamespaceID, blockSize int, tokens []uint32) []keys.BlockKey {
	n := len(tokens) / blockSize
	chain := make([]keys.BlockKey, n)
	buf := make([]byte, 0, 14+8+16+4+4*blockSize+4)
	var parent keys.BlockKey
	for i := range n {
		buf = append(buf[:0], "cairn/v1/block"...)
		buf = binary.LittleEndian.AppendUint64(buf, uint64(ns))
		buf = append(buf, parent[:]...)
		buf = binary.LittleEndian.AppendUint32(buf, uint32(blockSize))
		for _, t := range tokens[i*blockSize : (i+1)*blockSize] {
			buf = binary.LittleEndian.AppendUint32(buf, t)
		}
		buf = binary.LittleEndian.AppendUint32(buf, 0)
		digest := sum(buf)
		copy(parent[:], digest[:keys.KeySize])
		chain[i] = parent
	}
	return chain
}

func benchDerive(b *testing.B, p Params, hash string) {
	r := rand.New(rand.NewPCG(p.Seed, 1))
	tokens := make([]uint32, p.ChainTokens)
	for i := range tokens {
		tokens[i] = r.Uint32()
	}
	ns := keys.Namespace{ModelID: "bench", BlockSize: uint32(p.BlockSize)}.ID()
	b.ReportAllocs()
	b.SetBytes(int64(4 * len(tokens)))
	for b.Loop() {
		switch hash {
		case "sha256":
			keys.DeriveChain(ns, uint32(p.BlockSize), tokens)
		case "blake3":
			deriveChainWith(blake3.Sum256, ns, p.BlockSize, tokens)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(tokens)), "ns/token")
}

func benchApply(b *testing.B, p Params, name string) {
	r := rand.New(rand.NewPCG(p.Seed, 2))
	ks := randomKeys(r, p.MemoryKeys)
	l := newLayout(name)
	load(l, p, ks)
	// A stream of puts and deletes over existing keys, 3:1, for 64 workers.
	ops := make([][3]uint64, 1<<16)
	for i := range ops {
		ops[i] = [3]uint64{r.Uint64N(uint64(len(ks))), r.Uint64N(64), uint64(r.IntN(4))}
	}
	version := uint64(len(ks)) + 1
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		op := ops[i&(len(ops)-1)]
		version++
		l.apply(ks[op[0]], uint32(op[1]), 1, version, 0, op[2] != 0)
		i++
	}
}

func benchLookup(b *testing.B, p Params, name string, g int) {
	r := rand.New(rand.NewPCG(p.Seed, 3))
	l := newLayout(name)
	// 1,000 chains of g keys, each held by LookupWorkers workers to a random
	// depth, plus background keys so the map is not trivially small.
	const chains = 1000
	all := make([][]keys.BlockKey, chains)
	version := uint64(1)
	for c := range all {
		all[c] = randomKeys(r, g)
		for w := range p.LookupWorkers {
			depth := 1 + r.IntN(g)
			for _, k := range all[c][:depth] {
				l.apply(k, uint32(w), 1, version, 0, true)
				version++
			}
		}
	}
	for _, k := range randomKeys(r, 200_000) {
		l.apply(k, uint32(r.IntN(64)), 1, version, 0, true)
		version++
	}
	out := make([]match, 0, p.LookupWorkers)
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		out = longestPrefix(l, all[i%chains], out)
		i++
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*g), "ns/key")
}

// Memory is the heap cost of one layout holding the parameter mix.
type Memory struct {
	Layout        string  `json:"layout"`
	Keys          int     `json:"keys"`
	Entries       int     `json:"entries"`
	BytesPerKey   float64 `json:"bytes_per_key"`
	BytesPerEntry float64 `json:"bytes_per_entry"`
}

// MeasureMemory loads each layout with p.MemoryKeys keys and reports the
// growth of the live heap. The keys themselves are generated before the
// first measurement and are not counted.
func MeasureMemory(p Params) []Memory {
	r := rand.New(rand.NewPCG(p.Seed, 4))
	ks := randomKeys(r, p.MemoryKeys)
	var out []Memory
	for _, name := range []string{"slice", "inline"} {
		before := heapInUse()
		l := newLayout(name)
		entries := load(l, p, ks)
		after := heapInUse()
		runtime.KeepAlive(l)
		grown := float64(after - before)
		out = append(out, Memory{
			Layout: name, Keys: len(ks), Entries: entries,
			BytesPerKey: grown / float64(len(ks)), BytesPerEntry: grown / float64(entries),
		})
	}
	return out
}

func heapInUse() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// Result is one benchmark's outcome.
type Result struct {
	Name        string             `json:"name"`
	N           int                `json:"n"`
	NsPerOp     float64            `json:"ns_per_op"`
	BytesPerOp  int64              `json:"bytes_per_op"`
	AllocsPerOp int64              `json:"allocs_per_op"`
	Metrics     map[string]float64 `json:"metrics"`
}

// Report is the outcome of the whole suite.
type Report struct {
	Params     Params   `json:"params"`
	Benchmarks []Result `json:"benchmarks"`
	Memory     []Memory `json:"memory"`
}

// Run executes the suite and the memory measurement. Text is the output in
// the standard `go test -bench` format.
func Run(p Params) (rep Report, text string) {
	rep.Params = p
	for _, bm := range Suite(p) {
		r := testing.Benchmark(bm.F)
		rep.Benchmarks = append(rep.Benchmarks, Result{
			Name: bm.Name, N: r.N, NsPerOp: float64(r.T.Nanoseconds()) / float64(r.N),
			BytesPerOp: r.AllocedBytesPerOp(), AllocsPerOp: r.AllocsPerOp(), Metrics: r.Extra,
		})
		text += fmt.Sprintf("Benchmark%s\t%s\t%s\n", bm.Name, r.String(), r.MemString())
	}
	rep.Memory = MeasureMemory(p)
	for _, m := range rep.Memory {
		text += fmt.Sprintf("memory/%s\t%d keys\t%d entries\t%.1f B/key\t%.1f B/entry\n",
			m.Layout, m.Keys, m.Entries, m.BytesPerKey, m.BytesPerEntry)
	}
	return rep, text
}
