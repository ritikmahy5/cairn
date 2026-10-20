package shardmap

import (
	"fmt"
	"testing"

	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

func name(s, r int) sm.NodeID { return sm.NodeID(fmt.Sprintf("replica-%d-%d", s, r)) }

func testKeys(n int) []keys.BlockKey {
	ns := keys.Namespace{ModelID: "m", BlockSize: 1}.ID()
	toks := make([]uint32, n)
	for i := range toks {
		toks[i] = uint32(i)
	}
	return keys.DeriveChain(ns, 1, toks)
}

func mustUniform(t *testing.T, n, vnodes int) *Map {
	t.Helper()
	m, err := Uniform(1, n, 2, vnodes, name)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestOwnersAreBalancedAcrossShards(t *testing.T) {
	m := mustUniform(t, 8, 64)
	counts := map[uint32]int{}
	ks := testKeys(80_000)
	for _, k := range ks {
		counts[m.Owner(k).ID]++
	}
	for s := range uint32(8) {
		if c := counts[s]; c < 7_000 || c > 13_000 {
			t.Errorf("shard %d owns %d of 80,000 keys (fair share 10,000)", s, c)
		}
	}
}

// Adding a shard moves only keys to the new shard, about 1/(S+1) of them;
// removing it moves exactly those keys back.
func TestOwnershipIsStableUnderAddAndRemove(t *testing.T) {
	small, big := mustUniform(t, 8, 64), mustUniform(t, 9, 64)
	moved := 0
	ks := testKeys(90_000)
	for _, k := range ks {
		a, b := small.Owner(k).ID, big.Owner(k).ID
		if a != b {
			moved++
			if b != 8 {
				t.Fatalf("key moved from shard %d to existing shard %d", a, b)
			}
		}
	}
	if frac := float64(moved) / float64(len(ks)); frac < 0.07 || frac > 0.16 {
		t.Fatalf("adding one shard to eight moved %.3f of keys, want about 1/9", frac)
	}
}

func TestMapIsDeterministicAndReportsItsShards(t *testing.T) {
	a, b := mustUniform(t, 4, 16), mustUniform(t, 4, 16)
	for _, k := range testKeys(1000) {
		if a.Owner(k).ID != b.Owner(k).ID {
			t.Fatal("two identical maps disagree")
		}
	}
	if a.Epoch() != 1 || len(a.Shards()) != 4 || a.Shards()[2].Replicas[1] != "replica-2-1" {
		t.Fatalf("map %+v", a.Shards())
	}
	// Positions are fixed: agents and routers of different builds must
	// agree, so pin the owners of a few keys and notice any layout change.
	var got []uint32
	for _, k := range testKeys(12) {
		got = append(got, a.Owner(k).ID)
	}
	if want := []uint32{0, 3, 3, 3, 3, 1, 2, 2, 0, 3, 3, 1}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("owners %v, want %v: the ring layout changed", got, want)
	}
}

func TestInvalidMapsAreRejected(t *testing.T) {
	for name, shards := range map[string][]Shard{
		"none":         nil,
		"no replicas":  {{ID: 1}},
		"duplicate id": {{ID: 1, Replicas: []sm.NodeID{"a"}}, {ID: 1, Replicas: []sm.NodeID{"b"}}},
	} {
		if _, err := New(1, shards, 4); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := New(1, []Shard{{ID: 1, Replicas: []sm.NodeID{"a"}}}, 0); err == nil {
		t.Error("zero virtual nodes accepted")
	}
}
