// Package shardmap decides which index shard owns a block key.
//
// A chain of block keys is cut into segments, and each segment lives on the
// shard that owns its first key. Agents and routers must apply exactly the
// same rule, so it lives here.
//
// The current rule spreads segments evenly over a fixed number of shards by
// the first eight bytes of the segment's first key. It does not support
// changing the number of shards without moving almost every segment; a
// consistent-hashing ring with virtual nodes replaces it when shards can be
// added and removed.
package shardmap

import (
	"encoding/binary"

	"github.com/ritikmahy5/cairn/internal/keys"
)

// Owner returns the index, in [0, shards), of the shard that owns the
// segment whose first key is head. It panics if shards < 1.
func Owner(head keys.BlockKey, shards int) int {
	if shards < 1 {
		panic("shardmap: at least one shard is required")
	}
	return int(binary.LittleEndian.Uint64(head[:8]) % uint64(shards))
}
