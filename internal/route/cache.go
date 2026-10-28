package route

import (
	"container/list"
	"slices"
	"time"

	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// segmentCache keeps recent index answers for segments, so that requests
// sharing a popular prefix do not all ask the shard that owns it. An
// answer is used for at most ttl after it arrived, which bounds how stale
// a cached match can be; the least recently used answer is dropped once
// more than limit are kept.
//
// A segment is identified by its shard-map epoch, its last key and its
// length. Keys are chained (each depends on every block before it), so the
// last key fixes the whole prefix and with it every key of the segment.
type segmentCache struct {
	ttl     time.Duration
	limit   int
	entries map[cacheKey]*list.Element
	lru     *list.List // of *cacheEntry, most recently used first
}

type cacheKey struct {
	epoch uint64
	last  keys.BlockKey
	n     int
}

type cacheEntry struct {
	key     cacheKey
	matches []sm.WorkerMatch
	expires sm.Time
}

func newSegmentCache(ttl time.Duration, entries int) *segmentCache {
	return &segmentCache{ttl: ttl, limit: entries, entries: map[cacheKey]*list.Element{}, lru: list.New()}
}

func keyOf(epoch uint64, seg keys.Segment) cacheKey {
	return cacheKey{epoch: epoch, last: seg.Keys[len(seg.Keys)-1], n: len(seg.Keys)}
}

// get returns the cached answer for seg under map epoch, if one arrived
// less than ttl before now.
func (c *segmentCache) get(now sm.Time, epoch uint64, seg keys.Segment) ([]sm.WorkerMatch, bool) {
	el, ok := c.entries[keyOf(epoch, seg)]
	if !ok {
		return nil, false
	}
	e := el.Value.(*cacheEntry)
	if now >= e.expires {
		c.lru.Remove(el)
		delete(c.entries, e.key)
		return nil, false
	}
	c.lru.MoveToFront(el)
	return e.matches, true
}

// put stores the answer for seg under map epoch, which arrived at now.
func (c *segmentCache) put(now sm.Time, epoch uint64, seg keys.Segment, matches []sm.WorkerMatch) {
	k := keyOf(epoch, seg)
	e := &cacheEntry{key: k, matches: slices.Clone(matches), expires: now.Add(c.ttl)}
	if el, ok := c.entries[k]; ok {
		el.Value = e
		c.lru.MoveToFront(el)
		return
	}
	c.entries[k] = c.lru.PushFront(e)
	for c.lru.Len() > c.limit {
		old := c.lru.Back()
		c.lru.Remove(old)
		delete(c.entries, old.Value.(*cacheEntry).key)
	}
}

// len returns the number of answers kept, fresh or not.
func (c *segmentCache) len() int { return c.lru.Len() }
