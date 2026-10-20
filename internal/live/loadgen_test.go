package live

import (
	"testing"

	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// Every chain the generator stores must be new to the index: distinct
// tokens for every worker and chain give distinct block keys.
func TestGeneratedChainsShareNoKeys(t *testing.T) {
	ns := keys.Namespace{ModelID: "m", BlockSize: 16}.ID()
	seen := map[keys.BlockKey]string{}
	for w := sm.WorkerID(1); w <= 3; w++ {
		for k := range uint64(50) {
			ev := chainEvent(w, k, 8, 16)
			if len(ev.TokenIDs) != 8*16 || len(ev.BlockHashes) != 8 {
				t.Fatalf("chain %d of worker %d: %d tokens, %d hashes", k, w, len(ev.TokenIDs), len(ev.BlockHashes))
			}
			for i, key := range keys.DeriveChain(ns, 16, ev.TokenIDs) {
				if prev, dup := seen[key]; dup {
					t.Fatalf("worker %d chain %d block %d has the key of %s", w, k, i, prev)
				}
				seen[key] = "an earlier block"
			}
		}
	}
	if a, b := chainHashes(3, 8), chainHashes(4, 8); a[7] >= b[0] {
		t.Fatalf("engine hashes of consecutive chains overlap: %v %v", a, b)
	}
}
