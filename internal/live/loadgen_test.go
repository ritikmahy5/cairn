package live

import (
	"slices"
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

// The parts of a split run feed every worker of the fleet exactly once.
func TestPartRangesCoverTheFleetOnce(t *testing.T) {
	for _, c := range []struct{ n, parts int }{{1, 1}, {4096, 4}, {1000, 3}, {7, 7}, {10, 4}} {
		next := 0
		for p := 1; p <= c.parts; p++ {
			lo, hi, err := PartRange(c.n, p, c.parts)
			if err != nil {
				t.Fatal(err)
			}
			if lo != next || hi-lo < c.n/c.parts || hi-lo > c.n/c.parts+1 {
				t.Fatalf("%d workers, part %d/%d: [%d, %d) after %d", c.n, p, c.parts, lo, hi, next)
			}
			next = hi
		}
		if next != c.n {
			t.Fatalf("%d workers in %d parts: covered %d", c.n, c.parts, next)
		}
	}
	for _, bad := range [][3]int{{4, 0, 2}, {4, 3, 2}, {4, 1, 0}, {2, 1, 3}} {
		if _, _, err := PartRange(bad[0], bad[1], bad[2]); err == nil {
			t.Errorf("part %d of %d of %d workers: no error", bad[1], bad[2], bad[0])
		}
	}
}

func TestHostsOfListsEachMachineOnce(t *testing.T) {
	got, err := hostsOf(map[sm.NodeID]string{"replica-0-0": "10.0.0.2:17000", "replica-1-0": "10.0.0.1:17001",
		"replica-2-0": "10.0.0.2:17002", "replica-3-0": "[fd00::1]:17003"})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"10.0.0.1", "10.0.0.2", "fd00::1"}; !slices.Equal(got, want) {
		t.Fatalf("hosts %v, want %v", got, want)
	}
	if _, err := hostsOf(map[sm.NodeID]string{"replica-0-0": "10.0.0.2"}); err == nil {
		t.Fatal("an address without a port was accepted")
	}
}
