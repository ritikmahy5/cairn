// Package digest summarizes a set of (block key, tier) pairs so that an
// agent and an index replica can find where their views of one worker
// differ without exchanging the sets.
//
// The keys are split into Buckets buckets by one byte of the key, and each
// bucket's digest is the sum, modulo 2^64, of a 64-bit hash of every
// (key, tier) in it. Adding or removing one pair is O(1), and two sides
// whose digests differ in a bucket differ in that bucket's contents, so a
// repair need only exchange the mismatched buckets. A sum, unlike XOR,
// does not cancel a pair added twice, so it also exposes double counting.
package digest

import (
	"encoding/binary"

	"github.com/ritikmahy5/cairn/internal/keys"
)

// Buckets is the number of buckets in a digest.
const Buckets = 256

// Digest holds one sum per bucket.
type Digest [Buckets]uint64

// Bucket returns the bucket of k. It uses the key's last byte, which
// neither shard ownership nor any other placement rule reads, so buckets
// are spread evenly within every shard.
func Bucket(k keys.BlockKey) int { return int(k[keys.KeySize-1]) }

// Hash returns the 64-bit hash of (k, tier). Block keys are already
// uniform cryptographic hashes, so folding their halves and mixing in the
// tier is enough; the final mix makes every input bit affect every output
// bit.
func Hash(k keys.BlockKey, tier uint8) uint64 {
	x := binary.LittleEndian.Uint64(k[0:8]) ^ (binary.LittleEndian.Uint64(k[8:16])<<32 | binary.LittleEndian.Uint64(k[8:16])>>32)
	x ^= uint64(tier)*0x9e3779b97f4a7c15 + 0x632be59bd9b4e019 // the constant separates this use of the key
	x = (x ^ x>>30) * 0xbf58476d1ce4e5b9
	x = (x ^ x>>27) * 0x94d049bb133111eb
	return x ^ x>>31
}

// Add adds (k, tier) to its bucket.
func (d *Digest) Add(k keys.BlockKey, tier uint8) { d[Bucket(k)] += Hash(k, tier) }

// Remove removes (k, tier) from its bucket.
func (d *Digest) Remove(k keys.BlockKey, tier uint8) { d[Bucket(k)] -= Hash(k, tier) }

// Mismatched returns the buckets in which d and o differ, in order.
func (d *Digest) Mismatched(o *Digest) []uint32 {
	var out []uint32
	for b := range d {
		if d[b] != o[b] {
			out = append(out, uint32(b))
		}
	}
	return out
}
