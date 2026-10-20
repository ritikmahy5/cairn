package route

import (
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// approxIndex is the approximate baseline's view of the fleet: the router
// assumes a worker holds every block of every prompt it routed there, and
// forgets the least recently routed blocks once a worker's assumed cache
// exceeds the worker's capacity. It never hears about real evictions, so
// its beliefs drift from reality.
type approxIndex struct {
	capacity int
	workers  map[sm.WorkerID]*approxCache
}

type approxNode struct {
	key        keys.BlockKey
	prev, next *approxNode
}

// approxCache is one worker's assumed cache, most recently routed last.
type approxCache struct {
	nodes      map[keys.BlockKey]*approxNode
	head, tail *approxNode
}

func newApproxIndex(capacity int) *approxIndex {
	return &approxIndex{capacity: capacity, workers: map[sm.WorkerID]*approxCache{}}
}

// routed records that the prompt with this chain was sent to w.
func (a *approxIndex) routed(w sm.WorkerID, chain []keys.BlockKey) {
	c := a.workers[w]
	if c == nil {
		c = &approxCache{nodes: map[keys.BlockKey]*approxNode{}}
		a.workers[w] = c
	}
	// Touch the chain from its last block to its first, so the first block
	// is the most recently used and a full cache forgets the deepest blocks
	// first. Forgetting a prefix's head would strand every block after it,
	// since a match stops at the first missing block.
	for i := len(chain) - 1; i >= 0; i-- {
		k := chain[i]
		if n, ok := c.nodes[k]; ok {
			c.unlink(n)
			c.pushBack(n)
			continue
		}
		n := &approxNode{key: k}
		c.nodes[k] = n
		c.pushBack(n)
		if len(c.nodes) > a.capacity {
			old := c.head
			c.unlink(old)
			delete(c.nodes, old.key)
		}
	}
}

// matched returns how many leading keys of chain w is believed to hold.
func (a *approxIndex) matched(w sm.WorkerID, chain []keys.BlockKey) int {
	c := a.workers[w]
	if c == nil {
		return 0
	}
	n := 0
	for n < len(chain) {
		if _, ok := c.nodes[chain[n]]; !ok {
			break
		}
		n++
	}
	return n
}

func (c *approxCache) pushBack(n *approxNode) {
	n.prev, n.next = c.tail, nil
	if c.tail != nil {
		c.tail.next = n
	} else {
		c.head = n
	}
	c.tail = n
}

func (c *approxCache) unlink(n *approxNode) {
	if n.prev != nil {
		n.prev.next = n.next
	} else {
		c.head = n.next
	}
	if n.next != nil {
		n.next.prev = n.prev
	} else {
		c.tail = n.prev
	}
	n.prev, n.next = nil, nil
}
