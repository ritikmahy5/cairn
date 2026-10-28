package route

import (
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

func segOf(t *testing.T, start int) keys.Segment {
	t.Helper()
	chain := keys.DeriveChain(ns.ID(), bs, toks(start, 2*bs))
	return keys.Segment{Keys: chain, First: 0}
}

func TestCachedAnswersExpireAfterTheirTimeToLive(t *testing.T) {
	c := newSegmentCache(100*time.Millisecond, 8)
	seg := segOf(t, 0)
	c.put(sm.Time(time.Second), 1, seg, []sm.WorkerMatch{{Worker: 1, Matched: 2}})
	if ms, ok := c.get(sm.Time(time.Second+99*time.Millisecond), 1, seg); !ok || ms[0].Worker != 1 {
		t.Fatalf("fresh answer: %v %v", ms, ok)
	}
	if _, ok := c.get(sm.Time(time.Second+100*time.Millisecond), 1, seg); ok {
		t.Fatal("an answer was used for its whole time to live and beyond")
	}
	if c.len() != 0 {
		t.Fatalf("an expired answer is still kept (%d)", c.len())
	}
	// Another shard map's answer is another entry.
	c.put(0, 1, seg, nil)
	if _, ok := c.get(1, 2, seg); ok {
		t.Fatal("an answer under map epoch 1 was used under epoch 2")
	}
}

func TestCacheKeepsTheMostRecentlyUsedAnswers(t *testing.T) {
	c := newSegmentCache(time.Hour, 2)
	a, b, d := segOf(t, 0), segOf(t, 100), segOf(t, 200)
	c.put(0, 1, a, nil)
	c.put(1, 1, b, nil)
	if _, ok := c.get(2, 1, a); !ok { // a is now the most recently used
		t.Fatal("a missing")
	}
	c.put(3, 1, d, nil) // evicts b
	_, okA := c.get(4, 1, a)
	_, okB := c.get(4, 1, b)
	_, okD := c.get(4, 1, d)
	if !okA || okB || !okD || c.len() != 2 {
		t.Fatalf("after eviction a %v, b %v, d %v, %d kept; want a and d", okA, okB, okD, c.len())
	}
}

// cacheRig is newLookupRig with a segment cache.
func cacheRig(t *testing.T, ttl time.Duration, held map[sm.WorkerID]int) *lookupRig {
	g := newLookupRig(t, 4, held)
	g.router = newRouter(t, Config{Source: SourceIndex, SegmentLen: 2, Parallelism: 4, Timeout: 10 * time.Millisecond,
		Map: shardmap.Single(1, "replica"), CacheTTL: ttl, CacheEntries: 64})
	return g
}

// route submits the rig's prompt at now, answers every lookup from the
// replica, and returns the decision and the number of lookups sent.
func (g *lookupRig) route(now sm.Time, id uint64) (Decision, int) {
	g.t.Helper()
	d, out := g.router.Submit(now, Request{ID: id, Tokens: g.prompt})
	sent := len(out)
	for len(d) == 0 {
		if len(out) == 0 {
			g.t.Fatal("no decision and nothing in flight")
		}
		var more []sm.Envelope
		for _, e := range out {
			ds, es := g.answer(now, e)
			d, more = append(d, ds...), append(more, es...)
		}
		out = more
		sent += len(more)
	}
	return d[0], sent
}

func TestCacheAnswersARepeatedPrefixWithoutLookups(t *testing.T) {
	g := cacheRig(t, 100*time.Millisecond, map[sm.WorkerID]int{1: 8, 2: 5})
	first, sent := g.route(0, 1)
	if sent != 4 || first.SegmentsQueried != 4 {
		t.Fatalf("first request sent %d lookups, decision %+v", sent, first)
	}
	second, sent := g.route(sm.Time(50*time.Millisecond), 2)
	if sent != 0 || second.SegmentsQueried != 0 || second.Worker != first.Worker || second.Claimed != first.Claimed {
		t.Fatalf("within the time to live: %d lookups, decision %+v (first %+v)", sent, second, first)
	}
	if s := g.router.Stats(); s.CacheHits != 4 || s.CacheMisses != 4 {
		t.Fatalf("stats %+v, want 4 hits and 4 misses", s)
	}
	if _, sent := g.route(sm.Time(150*time.Millisecond), 3); sent != 4 {
		t.Fatalf("after the time to live the router sent %d lookups, want 4", sent)
	}
}

// A cached answer is exactly the answer the index gave: a request routed
// from it is decided as one routed from the replica.
func TestCachedDecisionsEqualIndexDecisions(t *testing.T) {
	held := map[sm.WorkerID]int{1: 3, 2: 6, 3: 8}
	cached := cacheRig(t, time.Second, held)
	cached.route(0, 1)
	viaCache, _ := cached.route(1, 2)
	plain := newLookupRig(t, 4, held)
	plain.route(0, 1)
	viaIndex, _ := plain.route(1, 2)
	if viaCache.Worker != viaIndex.Worker || viaCache.Claimed != viaIndex.Claimed {
		t.Fatalf("from the cache %+v, from the index %+v", viaCache, viaIndex)
	}
}

// A cold replica's matches may be incomplete, so they are not kept.
func TestColdAnswersAreNotCached(t *testing.T) {
	r := newRouter(t, Config{Source: SourceIndex, SegmentLen: 64, Parallelism: 1, Timeout: 40 * time.Millisecond,
		Map: shardmap.Single(1, "only"), CacheTTL: time.Second, CacheEntries: 8})
	prompt := toks(0, 4*bs+1)
	_, out := r.Submit(0, Request{ID: 1, Tokens: prompt})
	r.Handle(1, "only", &sm.LookupResponse{ID: out[0].Msg.(*sm.LookupRequest).ID, ServedMapEpoch: 1, Cold: true,
		Matches: []sm.WorkerMatch{{Worker: 2, WorkerEpoch: 1, Matched: 3}}})
	if _, out := r.Submit(2, Request{ID: 2, Tokens: prompt}); len(out) != 1 {
		t.Fatalf("%d lookups after a cold answer, want 1 (nothing cached)", len(out))
	}
}

// Matches are checked against the worker's current incarnation when they
// are used, so a cached match of a restarted worker is dropped.
func TestCachedMatchesOfAReplacedIncarnationAreIgnored(t *testing.T) {
	g := cacheRig(t, time.Second, map[sm.WorkerID]int{1: 8})
	if d, _ := g.route(0, 1); d.Claimed != 8 {
		t.Fatalf("first decision %+v", d)
	}
	g.router.Handle(1, "registry", &sm.MembershipUpdate{Worker: 1, Alive: true, Incarnation: 2})
	d, sent := g.route(2, 2)
	if sent != 0 || d.Claimed != 0 {
		t.Fatalf("after worker 1 restarted: %d lookups, decision %+v; want the cached answer, without its match", sent, d)
	}
}
