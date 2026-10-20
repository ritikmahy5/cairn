package agent

import "testing"

// BenchmarkStoredEvent measures canonicalizing and queueing a 32-block
// stored event (512 tokens at block size 16).
func BenchmarkStoredEvent(b *testing.B) {
	cfg := testConfig()
	cfg.Namespace.BlockSize = 16
	cfg.MaxBatch, cfg.ReplayBuffer = 256, 1<<20
	a := New(cfg)
	toks := tokens(0, 512)
	hashes := make([]uint64, 32)
	b.ReportAllocs()
	n := uint64(0)
	for b.Loop() {
		for i := range hashes {
			n++
			hashes[i] = n
		}
		a.OnEngineEvent(0, EngineEvent{Kind: BlocksStored, BlockHashes: hashes, TokenIDs: toks, BlockSize: 16})
		toks[0]++ // a new chain each time, so every block is new
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(hashes)), "ns/block")
}
