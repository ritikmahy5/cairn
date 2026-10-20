package shardmap

import (
	"testing"

	"github.com/ritikmahy5/cairn/internal/keys"
)

func TestOwnerSpreadsSegmentsOverShards(t *testing.T) {
	ns := keys.Namespace{ModelID: "m", BlockSize: 1}.ID()
	toks := make([]uint32, 8000)
	for i := range toks {
		toks[i] = uint32(i)
	}
	counts := make([]int, 8)
	for _, k := range keys.DeriveChain(ns, 1, toks) {
		o := Owner(k, 8)
		if o != Owner(k, 8) {
			t.Fatal("owner is not a function of the key")
		}
		counts[o]++
	}
	for s, c := range counts {
		if c < 800 || c > 1200 {
			t.Errorf("shard %d owns %d of 8000 keys", s, c)
		}
	}
	if Owner(keys.BlockKey{}, 1) != 0 {
		t.Fatal("single shard must own everything")
	}
}
