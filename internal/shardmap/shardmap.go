// Package shardmap decides which index shard owns a block key.
//
// A chain of block keys is cut into segments, and each segment lives on the
// shard that owns its first key. Agents and routers must apply exactly the
// same rule, so it lives here, as a versioned Map: every shard is placed on
// a hash ring at several virtual-node positions, and a segment belongs to
// the shard of the first position at or after its first key's position.
// Adding or removing a shard therefore moves only the segments adjacent to
// that shard's positions (about 1/S of them), not almost all of them.
//
// Positions come from SHA-256, so every component computes the same ring on
// every machine. A Map is immutable; a changed map is a new Map with a
// higher Epoch.
package shardmap

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// Shard is one index shard and the nodes holding its replicas.
type Shard struct {
	ID       uint32
	Replicas []sm.NodeID
}

type point struct {
	pos   uint64
	shard int // index into Map.shards
}

// Map is one version of the shard map.
type Map struct {
	epoch  uint64
	vnodes int
	shards []Shard // sorted by ID
	ring   []point // sorted by position
}

// New returns the map with the given epoch, shards and number of virtual
// nodes per shard.
func New(epoch uint64, shards []Shard, vnodes int) (*Map, error) {
	if len(shards) == 0 || vnodes < 1 {
		return nil, fmt.Errorf("shardmap: need at least one shard and one virtual node per shard, got %d and %d", len(shards), vnodes)
	}
	m := &Map{epoch: epoch, vnodes: vnodes, shards: slices.Clone(shards)}
	slices.SortFunc(m.shards, func(a, b Shard) int { return int(a.ID) - int(b.ID) })
	for i, s := range m.shards {
		if len(s.Replicas) == 0 {
			return nil, fmt.Errorf("shardmap: shard %d has no replicas", s.ID)
		}
		if i > 0 && m.shards[i-1].ID == s.ID {
			return nil, fmt.Errorf("shardmap: shard %d listed twice", s.ID)
		}
		m.shards[i].Replicas = slices.Clone(s.Replicas)
		for v := range vnodes {
			m.ring = append(m.ring, point{pos: vnodePosition(s.ID, v), shard: i})
		}
	}
	// Equal positions (astronomically unlikely) are ordered by shard so the
	// ring is the same everywhere.
	slices.SortFunc(m.ring, func(a, b point) int {
		switch {
		case a.pos < b.pos:
			return -1
		case a.pos > b.pos:
			return 1
		}
		return a.shard - b.shard
	})
	return m, nil
}

// Uniform returns a map of shards 0..n-1 whose replicas are named by
// replicaName(shard, r) for r in 0..replicas-1.
func Uniform(epoch uint64, n, replicas, vnodes int, replicaName func(shard, replica int) sm.NodeID) (*Map, error) {
	counts := make([]int, n)
	for s := range counts {
		counts[s] = replicas
	}
	return PerShard(epoch, counts, vnodes, replicaName)
}

// PerShard returns a map of shards 0..len(replicas)-1 where shard s has
// replicas[s] replicas, named by replicaName(s, r).
func PerShard(epoch uint64, replicas []int, vnodes int, replicaName func(shard, replica int) sm.NodeID) (*Map, error) {
	shards := make([]Shard, len(replicas))
	for s := range shards {
		shards[s].ID = uint32(s)
		for r := range replicas[s] {
			shards[s].Replicas = append(shards[s].Replicas, replicaName(s, r))
		}
	}
	return New(epoch, shards, vnodes)
}

func vnodePosition(shard uint32, vnode int) uint64 {
	var b [len("cairn/shardmap/vnode/v1") + 8]byte
	n := copy(b[:], "cairn/shardmap/vnode/v1")
	binary.LittleEndian.PutUint32(b[n:], shard)
	binary.LittleEndian.PutUint32(b[n+4:], uint32(vnode))
	sum := sha256.Sum256(b[:])
	return binary.LittleEndian.Uint64(sum[:8])
}

// Epoch returns the map's version.
func (m *Map) Epoch() uint64 { return m.epoch }

// VNodes returns the number of virtual nodes per shard.
func (m *Map) VNodes() int { return m.vnodes }

// Shards returns the shards, ordered by ID.
func (m *Map) Shards() []Shard { return m.shards }

// Owner returns the shard owning the segment whose first key is head.
func (m *Map) Owner(head keys.BlockKey) Shard {
	pos := binary.LittleEndian.Uint64(head[:8])
	i, _ := slices.BinarySearchFunc(m.ring, pos, func(p point, target uint64) int {
		switch {
		case p.pos < target:
			return -1
		case p.pos > target:
			return 1
		}
		return 0
	})
	if i == len(m.ring) {
		i = 0 // wrap around the ring
	}
	return m.shards[m.ring[i].shard]
}

// Single returns a map with one shard, ID 0, held by the given replicas:
// every segment belongs to it. It panics without replicas.
func Single(epoch uint64, replicas ...sm.NodeID) *Map {
	m, err := New(epoch, []Shard{{ID: 0, Replicas: replicas}}, 1)
	if err != nil {
		panic(err)
	}
	return m
}
