package keys

import "fmt"

// Segment is a run of consecutive keys from one chain. A chain is cut into
// segments of g blocks, and each segment is stored on the index shard that
// owns its first key.
//
// Because keys are chained, a segment's first key is unique to the entire
// prefix before it. Requests that diverge therefore spread over different
// segments and shards, while a long prompt shared by many requests is split
// into ⌈n/g⌉ segments instead of landing on one shard. The segment length g
// trades lookup fan-out (one request per segment, unless the router batches
// a request's segments by shard) against how much related load concentrates
// on a single shard: g = 1 hashes every block independently, a very large g
// keeps whole chains together.
type Segment struct {
	First int        // depth of Keys[0] within the chain
	Keys  []BlockKey // a sub-slice of the chain, not a copy
}

// SegmentStart returns the depth of the first key of the segment that
// contains depth. It panics if g < 1 or depth < 0.
func SegmentStart(depth, g int) int {
	checkSegmentArgs(depth, g)
	return depth - depth%g
}

// Segments splits chain into ⌈len(chain)/g⌉ segments of g keys each; the
// last segment may be shorter. It panics if g < 1.
func Segments(chain []BlockKey, g int) []Segment {
	checkSegmentArgs(0, g)
	if len(chain) == 0 {
		return nil
	}
	segs := make([]Segment, 0, (len(chain)+g-1)/g)
	for first := 0; first < len(chain); first += g {
		end := min(first+g, len(chain))
		segs = append(segs, Segment{First: first, Keys: chain[first:end:end]})
	}
	return segs
}

func checkSegmentArgs(depth, g int) {
	if g < 1 {
		panic(fmt.Sprintf("keys: segment length must be at least 1, got %d", g))
	}
	if depth < 0 {
		panic(fmt.Sprintf("keys: depth must not be negative, got %d", depth))
	}
}

// ReusableBlocks returns how many leading blocks of a prompt can be served
// from a cache: every full block, except that at least one prompt token is
// always computed, so a fully cached prompt that ends on a block boundary
// recomputes its last block (vLLM behaves this way).
func ReusableBlocks(promptTokens, blockSize int) int {
	if promptTokens <= 0 {
		return 0
	}
	return (promptTokens - 1) / blockSize
}
