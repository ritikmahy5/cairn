package live

import (
	"context"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// A full copy split into partitions by worker answers a lookup as one
// replica would: every worker's match, whichever partition applied it.
func TestFullCopyPartitionsByWorkerAndJoinsLookups(t *testing.T) {
	c := NewFullCopy(3, index.Config{ReorderWindow: 4, ReplayRetry: time.Millisecond, TombstoneGrace: time.Second, MapEpoch: 1}, NewClock())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Run(ctx)
	ns := keys.Namespace{ModelID: "full-copy-test", BlockSize: 4}
	toks := make([]uint32, 16)
	for i := range toks {
		toks[i] = uint32(i)
	}
	chain := keys.DeriveChain(ns.ID(), 4, toks)
	// Workers 1 to 4 hold 1 to 4 blocks of the chain; with 3 partitions,
	// workers 1 and 4 share one.
	for w := sm.WorkerID(1); w <= 4; w++ {
		var ms []sm.Mutation
		for i, k := range chain[:w] {
			ms = append(ms, sm.Mutation{Key: k, OpVersion: uint64(i + 1), Op: sm.OpPut})
		}
		b := &sm.MutationBatch{Stream: sm.StreamID{Worker: w, WorkerEpoch: 1, MapEpoch: 1}, FirstSeq: 1, Mutations: ms}
		if err := c.deliver(ctx, "agent", b); err != nil {
			t.Fatal(err)
		}
	}
	got := map[sm.WorkerID]uint32{}
	for range 200 {
		for _, m := range c.Lookup(chain) {
			got[m.Worker] = m.Matched
		}
		if len(got) == 4 {
			break
		}
		time.Sleep(5 * time.Millisecond) // batches apply on the partitions' own goroutines
	}
	for w := sm.WorkerID(1); w <= 4; w++ {
		if got[w] != uint32(w) {
			t.Fatalf("matches %v, want worker w to match w blocks", got)
		}
	}
	sizes := make([]int, c.Partitions())
	for i, p := range c.parts {
		p.mu.Lock()
		_, sizes[i] = p.replica.Size()
		p.mu.Unlock()
	}
	// Partition w mod 3: {3}, {1, 4}, {2} hold 3, 1+4 and 2 entries.
	if sizes[0] != 3 || sizes[1] != 5 || sizes[2] != 2 {
		t.Fatalf("entries per partition %v, want [3 5 2]", sizes)
	}
}
