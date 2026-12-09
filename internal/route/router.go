// Package route implements the router: the state machine that picks a
// worker for each request.
//
// The router computes the request's block-key chain from its tokens, finds
// out how much of it each worker holds, and lets a Policy weigh that
// against load. Where the knowledge comes from is the design choice under
// study, so it is a configuration of the router (Source):
//
//   - SourceNone: no cache knowledge (random and least-loaded baselines).
//   - SourceApproximate: the router assumes each worker holds whatever it
//     routed there.
//   - SourceFullReplica: the router keeps a complete index replica of its
//     own, fed by every agent.
//   - SourceIndex: the router asks the sharded index, one lookup per segment
//     of the chain, or one per owning shard when lookups are batched.
//   - SourceOracle: the router reads the workers' true caches (simulation
//     only; an upper bound, not a baseline).
//
// Index lookups go out in segment order with at most Parallelism in flight
// (or, batched by shard, all at once, one call per shard). Because a
// worker's match ends at its first missing block, the router stops as soon
// as no worker fully matches a segment. A segment that does
// not answer within Timeout counts as unmatched for every worker: the
// router can only underestimate reuse, never act on data it did not get.
// The router is a sans-I/O state machine.
package route

import (
	"container/heap"
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/ritikmahy5/cairn/internal/index"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// Source is where a router's knowledge of worker caches comes from.
type Source string

// Knowledge sources.
const (
	SourceNone        Source = "none"
	SourceApproximate Source = "approximate"
	SourceFullReplica Source = "full_replica"
	SourceIndex       Source = "index"
	SourceOracle      Source = "oracle"
)

// Config configures a router.
type Config struct {
	Namespace keys.Namespace
	Workers   []sm.WorkerID
	Source    Source
	Policy    Policy

	// For SourceIndex: segment length, lookups in flight per request,
	// per-lookup timeout, and the replicas of each shard.
	SegmentLen  int
	Parallelism int
	Timeout     time.Duration
	Map         *shardmap.Map
	// ReplicaChoice says which replica of a shard a lookup goes to; empty
	// means ChooseFastest. ChoiceSeed seeds the draws of ChooseTwo and
	// should differ between routers, or they draw the same replicas.
	ReplicaChoice ReplicaChoice
	ChoiceSeed    uint64
	// CacheTTL, if positive, keeps each segment's index answer for that
	// long and answers later lookups of the same segment from it, without
	// asking the index; at most CacheEntries answers are kept.
	CacheTTL     time.Duration
	CacheEntries int
	// MaxFreeze, if positive, is how long the router trusts its view of
	// worker liveness after the last membership heartbeat. Past it the
	// membership store has been unreachable too long, and the router routes
	// by load alone, as if it had no cache knowledge.
	MaxFreeze time.Duration
	// HedgeQuantile, if positive, sends a second copy of a segment lookup
	// to another replica of the shard once the first has been waiting
	// longer than this quantile of the replica's recent latencies.
	HedgeQuantile float64
	// BatchByShard sends all of a request's segments the cache cannot
	// answer at once, one LookupBatchRequest per owning shard, instead of
	// one LookupRequest per segment with at most Parallelism in flight.
	// Answers are merged exactly as before, so decisions do not change;
	// what changes is the number of calls, and that segments past the
	// first one no worker fully matches are asked about anyway.
	BatchByShard bool

	// For SourceApproximate: the assumed cache size of each worker, in
	// blocks.
	ApproxCapacity int

	// For SourceFullReplica: the embedded replica, or, if FullLookup is
	// set, nothing: the router asks FullLookup for a chain's matches and
	// keeps no copy of its own (a live router whose copy is applied by
	// other goroutines).
	Replica    index.Config
	FullLookup func(chain []keys.BlockKey) []sm.WorkerMatch

	// For SourceOracle: the true number of leading blocks of a chain cached
	// on a worker, and its true outstanding requests and queued tokens.
	TrueMatch func(w sm.WorkerID, chain []keys.BlockKey) int
	TrueLoad  func(w sm.WorkerID) (outstanding, queuedTokens int64)
}

// ReplicaChoice is how a router picks the replica of a shard to ask.
type ReplicaChoice string

const (
	// ChooseFastest asks the replica with the lowest recent mean latency.
	// Every router sees much the same latencies, so they all tend to ask
	// the same replica of a shard and leave its other replicas idle.
	ChooseFastest ReplicaChoice = "fastest"
	// ChooseTwo draws two replicas at random and asks the one with fewer
	// of this router's lookups in flight ("power of two choices"), which
	// spreads lookups over every replica while still steering away from a
	// loaded one.
	ChooseTwo ReplicaChoice = "two_choices"
)

// Validate reports invalid settings.
func (c Config) Validate() error {
	if len(c.Workers) == 0 || c.Policy == nil {
		return fmt.Errorf("route: need workers and a policy")
	}
	switch c.Source {
	case SourceNone, SourceFullReplica:
	case SourceApproximate:
		if c.ApproxCapacity < 1 {
			return fmt.Errorf("route: approximate source needs a positive capacity")
		}
	case SourceIndex:
		if c.SegmentLen < 1 || c.Parallelism < 1 || c.Timeout <= 0 || c.Map == nil {
			return fmt.Errorf("route: index source needs segment length, parallelism, timeout and a shard map")
		}
		switch c.ReplicaChoice {
		case "", ChooseFastest, ChooseTwo:
		default:
			return fmt.Errorf("route: unknown replica choice %q", c.ReplicaChoice)
		}
		if c.CacheTTL < 0 || c.CacheTTL > 0 && c.CacheEntries < 1 {
			return fmt.Errorf("route: a segment cache needs a non-negative time to live and, if positive, room for an entry")
		}
	case SourceOracle:
		if c.TrueMatch == nil || c.TrueLoad == nil {
			return fmt.Errorf("route: oracle source needs TrueMatch and TrueLoad")
		}
	default:
		return fmt.Errorf("route: unknown source %q", c.Source)
	}
	return c.Namespace.Validate()
}

// Request is a request to route.
type Request struct {
	ID     uint64
	Tokens []uint32
}

// Decision is where a request goes and why.
type Decision struct {
	RequestID uint64
	Worker    sm.WorkerID
	// Claimed is the number of leading blocks the router believed Worker
	// could reuse.
	Claimed int
	// NewPrefillTokens, Outstanding and QueuedTokens are the score terms for
	// Worker.
	NewPrefillTokens          int
	Outstanding, QueuedTokens int64
	Cost                      float64
	// SegmentsQueried and SegmentsFailed count index lookups; Hedged counts
	// segments that were also asked of a second replica.
	SegmentsQueried, SegmentsFailed, Hedged int
	Submitted, Decided                      sm.Time
	// NoLiveWorker is set when every worker's lease had expired: the
	// request could not be placed and Worker is zero.
	NoLiveWorker bool
}

// Stats counts router activity.
type Stats struct {
	Decisions, LookupsSent, LookupResponses, LateResponses uint64
	LookupTimeouts, EarlyTerminations, StaleLoadSamples    uint64
	WrongEpochResponses                                    uint64
	Hedges, DuplicateResponses, StaleMembership            uint64
	StaleIncarnationMatches                                uint64
	// FrozenDecisions were made by load alone because membership heartbeats
	// had stopped for longer than MaxFreeze.
	FrozenDecisions uint64
	// MapSwitches counts moves to a new shard map; ForcedSwitches those
	// made because a replica answered under the new map before the router
	// knew every new shard was warm.
	MapSwitches, ForcedSwitches uint64
	// ColdAnswers counts answers from replicas still being rebuilt, and
	// ColdRetries those passed over for a warm peer's answer.
	ColdAnswers, ColdRetries uint64
	// CacheHits counts segments answered from the segment cache, and
	// CacheMisses segments looked up in the index while the cache is on.
	CacheHits, CacheMisses uint64
	// SegmentsSent counts the segments carried by the lookups sent (hedges
	// and retries included): equal to LookupsSent unless lookups are
	// batched by shard. LookupTimeouts counts segments too.
	SegmentsSent uint64
}

type load struct {
	at                        sm.Time // when the last sample was taken
	outstanding, queuedTokens int64   // from the last sample
	// routed lists requests sent to the worker that a sample may not
	// reflect yet, oldest first.
	routed []routedRequest
}

type routedRequest struct {
	at     sm.Time
	tokens int64
}

type segment struct {
	done, failed bool
	matches      []sm.WorkerMatch
}

// pendingRequest is a request waiting for index lookups.
type pendingRequest struct {
	m         *shardmap.Map // the map the request is looked up under, start to finish
	req       Request
	submitted sm.Time
	chain     []keys.BlockKey // reusable part of the chain
	ask       Ask
	segs      []keys.Segment
	results   []segment
	issued    int // segments sent so far, in order, or answered from the cache
	cached    int // segments answered from the cache
	inflight  int
	merged    int // segments folded into matched
	alive     map[sm.WorkerID]bool
	matched   map[sm.WorkerID]int
	failed    int
	hedged    int
	// lookups holds each segment's outstanding lookup ids.
	lookups [][]uint64
}

// lookup is one call to a replica about some of a request's segments, all
// owned by one shard: one segment, or, batched by shard, every segment of
// the request that the shard owns and the cache did not answer. A hedge or
// a retry of a lookup asks about exactly the same segments, so all the
// outstanding lookups of a segment cover the same segments.
type lookup struct {
	request  uint64
	segments []int
	// one backs segments for a lookup of a single segment, so that the
	// unbatched path allocates nothing more than the lookup itself.
	one       [1]int
	replica   sm.NodeID
	sentAt    sm.Time
	deadline  sm.Time // the segments' timeout
	hedgeAt   sm.Time
	hedgeable bool
}

// liveness is the router's view of one worker's lease.
type liveness struct {
	alive       bool
	incarnation uint32
}

// latencyWindow keeps a replica's most recent lookup latencies.
type latencyWindow struct {
	samples [32]time.Duration
	n       int // samples recorded, capped at len(samples)
	next    int
}

func (w *latencyWindow) add(d time.Duration) {
	w.samples[w.next] = d
	w.next = (w.next + 1) % len(w.samples)
	w.n = min(w.n+1, len(w.samples))
}

func (w *latencyWindow) mean() time.Duration {
	if w.n == 0 {
		return 0
	}
	var sum time.Duration
	for _, d := range w.samples[:w.n] {
		sum += d
	}
	return sum / time.Duration(w.n)
}

// quantile returns the nearest-rank q-quantile of the window.
func (w *latencyWindow) quantile(q float64) time.Duration {
	s := slices.Clone(w.samples[:w.n])
	slices.Sort(s)
	i := int(math.Ceil(float64(q*float64(len(s))))) - 1
	return s[max(0, min(i, len(s)-1))]
}

// Router is one router replica.
type Router struct {
	cfg      Config
	ns       keys.NamespaceID
	bs       int
	loads    map[sm.WorkerID]*load
	approx   *approxIndex
	replica  *index.Replica
	pending  map[uint64]*pendingRequest // by request id
	lookups  map[uint64]*lookup         // by lookup id
	lookupID uint64
	live     map[sm.WorkerID]*liveness
	latency  map[sm.NodeID]*latencyWindow
	// outstanding are lookups sent and not yet answered, kept until their
	// deadline whether or not their segment is still open, for measuring;
	// inflight counts them by replica.
	outstanding map[uint64]sent
	inflight    map[sm.NodeID]int
	// draws is the state of the generator behind ChooseTwo.
	draws uint64
	cache *segmentCache // nil without a cache
	// deadlines orders the timed work of lookups in flight.
	deadlines deadlineHeap
	stats     Stats
	// next is the shard map the fleet is moving to, if any; cold holds the
	// replicas of a map that have not yet said they are warm, and replicas
	// that answered as cold. warm holds warm notices for epochs newer than
	// any map the router knows, which can arrive before the map does.
	next *shardmap.Map
	cold map[epochNode]bool
	warm map[epochNode]bool
	// lastBeat is the last membership heartbeat; beating is set once one
	// has arrived (before that, nothing says membership is expected).
	lastBeat sm.Time
	beating  bool
}

// New returns a router. It panics on an invalid config, which callers
// validate first.
func New(cfg Config) *Router {
	if err := cfg.Validate(); err != nil {
		panic(err)
	}
	r := &Router{
		cfg: cfg, ns: cfg.Namespace.ID(), bs: int(cfg.Namespace.BlockSize),
		loads: map[sm.WorkerID]*load{}, pending: map[uint64]*pendingRequest{}, lookups: map[uint64]*lookup{},
		live: map[sm.WorkerID]*liveness{}, latency: map[sm.NodeID]*latencyWindow{}, outstanding: map[uint64]sent{},
		inflight: map[sm.NodeID]int{}, draws: cfg.ChoiceSeed, cold: map[epochNode]bool{}, warm: map[epochNode]bool{},
	}
	// Configured workers count as alive until membership says otherwise.
	for _, w := range cfg.Workers {
		r.loads[w] = &load{}
		r.live[w] = &liveness{alive: true}
	}
	switch cfg.Source {
	case SourceApproximate:
		r.approx = newApproxIndex(cfg.ApproxCapacity)
	case SourceFullReplica:
		if cfg.FullLookup == nil {
			r.replica = index.NewReplica(cfg.Replica)
		}
	case SourceIndex:
		if cfg.CacheTTL > 0 {
			r.cache = newSegmentCache(cfg.CacheTTL, cfg.CacheEntries)
		}
	}
	return r
}

// Stats returns the router's counters.
func (r *Router) Stats() Stats { return r.stats }

// Submit routes a request, immediately or once its lookups return.
func (r *Router) Submit(now sm.Time, req Request) ([]Decision, []sm.Envelope) {
	full := keys.DeriveChain(r.ns, uint32(r.bs), req.Tokens)
	chain := full[:min(len(full), keys.ReusableBlocks(len(req.Tokens), r.bs))]
	a := ask(len(req.Tokens), r.bs, full, req.ID)
	if r.frozen(now) {
		return []Decision{r.decide(now, now, req, a, nil, 0, 0)}, nil
	}
	if r.cfg.Source != SourceIndex || len(chain) == 0 {
		var matched map[sm.WorkerID]int
		switch r.cfg.Source {
		case SourceApproximate:
			matched = map[sm.WorkerID]int{}
			for _, w := range r.cfg.Workers {
				matched[w] = r.approx.matched(w, chain)
			}
		case SourceFullReplica:
			if r.cfg.FullLookup != nil {
				matched = fromMatches(r.current(r.cfg.FullLookup(chain)))
			} else {
				matched = fromMatches(r.current(r.replica.LongestPrefix(chain)))
			}
		case SourceOracle:
			matched = map[sm.WorkerID]int{}
			for _, w := range r.cfg.Workers {
				matched[w] = r.cfg.TrueMatch(w, chain)
			}
		}
		d := r.decide(now, now, req, a, matched, 0, 0)
		if r.approx != nil && !d.NoLiveWorker {
			r.approx.routed(d.Worker, full)
		}
		return []Decision{d}, nil
	}
	p := &pendingRequest{
		m: r.cfg.Map, req: req, submitted: now, chain: chain, ask: a, segs: keys.Segments(chain, r.cfg.SegmentLen),
		alive: map[sm.WorkerID]bool{}, matched: map[sm.WorkerID]int{},
	}
	p.results = make([]segment, len(p.segs))
	p.lookups = make([][]uint64, len(p.segs))
	r.pending[req.ID] = p
	return r.advance(now, p)
}

func fromMatches(ms []sm.WorkerMatch) map[sm.WorkerID]int {
	out := make(map[sm.WorkerID]int, len(ms))
	for _, m := range ms {
		out[m.Worker] = int(m.Matched)
	}
	return out
}

// issue sends lookups for further segments, in order, up to the parallelism
// limit, and answers from the segment cache those it can; it returns the
// lookups and how many segments the cache answered.
func (r *Router) issue(now sm.Time, p *pendingRequest) ([]sm.Envelope, int) {
	if r.cfg.BatchByShard {
		return r.issueBatched(now, p)
	}
	var out []sm.Envelope
	hits := 0
	for p.inflight < r.cfg.Parallelism && p.issued < len(p.segs) {
		if r.cached(now, p) {
			hits++
			continue
		}
		replicas := p.m.Owner(p.segs[p.issued].Keys[0]).Replicas
		l := &lookup{request: p.req.ID, one: [1]int{p.issued}}
		l.segments = l.one[:]
		out = append(out, r.start(now, p, l, replicas))
		p.issued++
	}
	return out, hits
}

// cached answers segment p.issued from the segment cache if it can, and
// reports whether it did; the segment then counts as issued.
func (r *Router) cached(now sm.Time, p *pendingRequest) bool {
	if r.cache == nil {
		return false
	}
	ms, ok := r.cache.get(now, p.m.Epoch(), p.segs[p.issued])
	if !ok {
		r.stats.CacheMisses++
		return false
	}
	p.results[p.issued] = segment{done: true, matches: r.current(ms)}
	p.issued++
	p.cached++
	r.stats.CacheHits++
	return true
}

// issueBatched sends every remaining segment of p the cache cannot answer,
// one lookup per owning shard, shards in the order of their first segment;
// it returns the lookups and how many segments the cache answered.
func (r *Router) issueBatched(now sm.Time, p *pendingRequest) ([]sm.Envelope, int) {
	type group struct {
		replicas []sm.NodeID
		segments []int
	}
	var groups []group
	var at map[uint32]int // shard id → its index in groups
	hits := 0
	for p.issued < len(p.segs) {
		if r.cached(now, p) {
			hits++
			continue
		}
		s := p.m.Owner(p.segs[p.issued].Keys[0])
		g, ok := at[s.ID]
		if !ok {
			if at == nil {
				at = map[uint32]int{}
			}
			g = len(groups)
			at[s.ID] = g
			groups = append(groups, group{replicas: s.Replicas})
		}
		groups[g].segments = append(groups[g].segments, p.issued)
		p.issued++
	}
	out := make([]sm.Envelope, 0, len(groups))
	for _, g := range groups {
		out = append(out, r.start(now, p, &lookup{request: p.req.ID, segments: g.segments}, g.replicas))
	}
	return out, hits
}

// start sends the first copy of lookup l to one of replicas, with its
// timeout and, if hedging is on, its hedge time.
func (r *Router) start(now sm.Time, p *pendingRequest, l *lookup, replicas []sm.NodeID) sm.Envelope {
	primary := r.choose(p.m.Epoch(), replicas)
	l.deadline = now.Add(r.cfg.Timeout)
	if r.cfg.HedgeQuantile > 0 && len(replicas) > 1 {
		l.hedgeable, l.hedgeAt = true, now.Add(r.hedgeDelay(primary))
	}
	p.inflight += len(l.segments)
	return r.send(now, p, l, primary)
}

// send records lookup l to replica and returns its message.
func (r *Router) send(now sm.Time, p *pendingRequest, l *lookup, replica sm.NodeID) sm.Envelope {
	r.lookupID++
	l.replica, l.sentAt = replica, now
	r.lookups[r.lookupID] = l
	r.outstanding[r.lookupID] = sent{replica: replica, at: now, expires: l.deadline}
	heap.Push(&r.deadlines, deadline{at: l.deadline, id: r.lookupID, kind: expiry})
	heap.Push(&r.deadlines, deadline{at: l.deadline, id: r.lookupID, kind: timeout})
	if l.hedgeable {
		heap.Push(&r.deadlines, deadline{at: l.hedgeAt, id: r.lookupID, kind: hedgeDue})
	}
	r.inflight[replica]++
	for _, s := range l.segments {
		p.lookups[s] = append(p.lookups[s], r.lookupID)
	}
	r.stats.LookupsSent++
	r.stats.SegmentsSent += uint64(len(l.segments))
	if !r.cfg.BatchByShard {
		seg := p.segs[l.segments[0]]
		return sm.Envelope{To: replica, Msg: &sm.LookupRequest{
			ID: r.lookupID, Namespace: r.ns, Keys: seg.Keys, FirstDepth: uint32(seg.First), MapEpoch: p.m.Epoch(),
		}}
	}
	b := &sm.LookupBatchRequest{ID: r.lookupID, Namespace: r.ns, MapEpoch: p.m.Epoch(),
		Segments: make([]sm.LookupSegment, len(l.segments))}
	for i, s := range l.segments {
		b.Segments[i] = sm.LookupSegment{Keys: p.segs[s].Keys, FirstDepth: uint32(p.segs[s].First)}
	}
	return sm.Envelope{To: replica, Msg: b}
}

// sent is one lookup awaiting its answer.
type sent struct {
	replica     sm.NodeID
	at, expires sm.Time
}

// answered forgets outstanding lookup id, answered or past its deadline.
func (r *Router) answered(id uint64, s sent) {
	delete(r.outstanding, id)
	if r.inflight[s.replica]--; r.inflight[s.replica] <= 0 {
		delete(r.inflight, s.replica)
	}
}

// measure records one round trip to replica.
func (r *Router) measure(replica sm.NodeID, d time.Duration) {
	w := r.latency[replica]
	if w == nil {
		w = &latencyWindow{}
		r.latency[replica] = w
	}
	w.add(d)
}

// fastest returns the replica with the lowest recent mean latency, other
// than skip, among the warm ones of map epoch if there are any; replicas
// not yet measured count as fastest, so each gets tried.
func (r *Router) fastest(epoch uint64, replicas []sm.NodeID, skip sm.NodeID) sm.NodeID {
	anyWarm := false
	for _, rep := range replicas {
		anyWarm = anyWarm || rep != skip && !r.cold[epochNode{epoch, rep}]
	}
	best, bestMean := sm.NodeID(""), time.Duration(0)
	for _, rep := range replicas {
		if rep == skip || anyWarm && r.cold[epochNode{epoch, rep}] {
			continue
		}
		m := time.Duration(0)
		if w := r.latency[rep]; w != nil {
			m = w.mean()
		}
		if best == "" || m < bestMean {
			best, bestMean = rep, m
		}
	}
	return best
}

// choose returns the replica of map epoch to send a segment lookup to.
func (r *Router) choose(epoch uint64, replicas []sm.NodeID) sm.NodeID {
	if r.cfg.ReplicaChoice == ChooseTwo {
		return r.twoChoices(epoch, replicas)
	}
	return r.fastest(epoch, replicas, "")
}

// twoChoices draws two of the warm replicas of map epoch (or of all of
// them, if none is warm) and returns the one with fewer of this router's
// lookups in flight, then the one with the lower recent mean latency, then
// the first drawn.
func (r *Router) twoChoices(epoch uint64, replicas []sm.NodeID) sm.NodeID {
	cands := make([]sm.NodeID, 0, len(replicas))
	for _, rep := range replicas {
		if !r.cold[epochNode{epoch, rep}] {
			cands = append(cands, rep)
		}
	}
	if len(cands) == 0 {
		cands = replicas
	}
	if len(cands) == 1 {
		return cands[0]
	}
	i := r.draw(len(cands))
	j := r.draw(len(cands) - 1)
	if j >= i {
		j++
	}
	a, b := cands[i], cands[j]
	if na, nb := r.inflight[a], r.inflight[b]; na != nb {
		if nb < na {
			return b
		}
		return a
	}
	if r.meanLatency(b) < r.meanLatency(a) {
		return b
	}
	return a
}

// draw returns a number in [0, n) from the router's seeded generator
// (splitmix64; the slight bias of the modulo is irrelevant for a handful
// of replicas).
func (r *Router) draw(n int) int {
	r.draws += 0x9e3779b97f4a7c15
	z := r.draws
	z = (z ^ z>>30) * 0xbf58476d1ce4e5b9
	z = (z ^ z>>27) * 0x94d049bb133111eb
	return int((z ^ z>>31) % uint64(n))
}

// meanLatency is the replica's recent mean latency, 0 if unmeasured.
func (r *Router) meanLatency(replica sm.NodeID) time.Duration {
	if w := r.latency[replica]; w != nil {
		return w.mean()
	}
	return 0
}

// hedgeDelay is how long to wait for a replica before asking another one.
func (r *Router) hedgeDelay(replica sm.NodeID) time.Duration {
	w := r.latency[replica]
	if w == nil || w.n < 8 {
		return r.cfg.Timeout / 4 // too few samples to know the replica's tail
	}
	return w.quantile(r.cfg.HedgeQuantile)
}

// finishSegment records a segment's result and forgets its other lookups.
type epochNode struct {
	epoch uint64
	node  sm.NodeID
}

// Prepare tells the router the fleet is moving to shard map m. The router
// keeps routing under its current map until every shard of m has a warm
// replica, or until a replica answers under m, then switches; requests
// already being looked up finish under the map they started with.
func (r *Router) Prepare(m *shardmap.Map) error {
	if m.Epoch() <= r.cfg.Map.Epoch() || r.next != nil && m.Epoch() <= r.next.Epoch() {
		return fmt.Errorf("route: shard map epoch %d is not newer than the maps already known", m.Epoch())
	}
	r.next = m
	for _, s := range m.Shards() {
		for _, rep := range s.Replicas {
			if k := (epochNode{m.Epoch(), rep}); !r.warm[k] {
				r.cold[k] = true
			}
		}
	}
	for k := range r.warm {
		if k.epoch <= m.Epoch() {
			delete(r.warm, k)
		}
	}
	if r.nextIsWarm() {
		r.adopt()
	}
	return nil
}

// MapEpoch returns the epoch of the map new requests are routed under.
func (r *Router) MapEpoch() uint64 { return r.cfg.Map.Epoch() }

// nextIsWarm reports whether every shard of the next map has a warm replica.
func (r *Router) nextIsWarm() bool {
	for _, s := range r.next.Shards() {
		warm := false
		for _, rep := range s.Replicas {
			warm = warm || !r.cold[epochNode{r.next.Epoch(), rep}]
		}
		if !warm {
			return false
		}
	}
	return true
}

// adopt switches to the next map for requests from now on.
func (r *Router) adopt() {
	old := r.cfg.Map.Epoch()
	r.cfg.Map, r.next = r.next, nil
	r.stats.MapSwitches++
	for k := range r.cold {
		if k.epoch <= old {
			delete(r.cold, k)
		}
	}
}

// frozen reports whether membership heartbeats have been missing for
// longer than MaxFreeze.
func (r *Router) frozen(now sm.Time) bool {
	return r.cfg.MaxFreeze > 0 && r.beating && now.Sub(r.lastBeat) > r.cfg.MaxFreeze
}

// current drops matches of a worker incarnation older than the one the
// router knows from the worker's lease: a replica that has not yet heard
// of a restart still reports the old incarnation's blocks, which are gone.
func (r *Router) current(ms []sm.WorkerMatch) []sm.WorkerMatch {
	out := ms[:0:0]
	for _, m := range ms {
		if st := r.live[m.Worker]; st != nil && m.WorkerEpoch < st.incarnation {
			r.stats.StaleIncarnationMatches++
			continue
		}
		out = append(out, m)
	}
	return out
}

// coldAnswer keeps the router's view of which replicas are cold current
// from an answer under the request's map. A cold replica's matches are
// true but may miss blocks, so while a warm peer exists the router waits
// for (or asks) that peer instead; it reports whether it did, with the
// lookup to send.
func (r *Router) coldAnswer(now sm.Time, p *pendingRequest, l *lookup, id uint64, from sm.NodeID, cold bool) ([]sm.Envelope, bool) {
	k := epochNode{p.m.Epoch(), from}
	if !cold {
		delete(r.cold, k)
		return nil, false
	}
	r.stats.ColdAnswers++
	r.cold[k] = true
	// Every outstanding lookup of a segment covers the same segments, so
	// the first one stands for all of them.
	others := len(p.lookups[l.segments[0]]) > 1
	replicas := p.m.Owner(p.segs[l.segments[0]].Keys[0]).Replicas
	peer := r.fastest(p.m.Epoch(), replicas, from)
	if !others && (peer == "" || r.cold[epochNode{p.m.Epoch(), peer}]) {
		return nil, false // no warm replica to ask: the cold answer is the best there is
	}
	r.stats.ColdRetries++
	delete(r.lookups, id)
	for _, s := range l.segments {
		p.lookups[s] = slices.DeleteFunc(p.lookups[s], func(x uint64) bool { return x == id })
	}
	if others {
		return nil, true // another replica was already asked
	}
	retry := &lookup{request: l.request, segments: l.segments, deadline: l.deadline}
	return []sm.Envelope{r.send(now, p, retry, peer)}, true
}

func (r *Router) finishSegment(p *pendingRequest, segment int, res segment) {
	for _, id := range p.lookups[segment] {
		delete(r.lookups, id)
	}
	p.lookups[segment] = nil
	p.inflight--
	p.results[segment] = res
}

// answer handles a replica's answer to lookup id, served under shard map
// epoch served: n match lists, matches(i) answering the lookup's i-th
// segment (n is ignored under another map, where the answer has none).
func (r *Router) answer(now sm.Time, from sm.NodeID, id, served uint64, cold bool, n int, matches func(i int) []sm.WorkerMatch) ([]Decision, []sm.Envelope) {
	// Every answer measures its replica, even one too late to use:
	// otherwise a replica whose answers always lose to a hedge would never
	// be measured, and would keep looking fastest.
	if s, ok := r.outstanding[id]; ok {
		r.answered(id, s)
		r.measure(s.replica, now.Sub(s.at))
	}
	l, ok := r.lookups[id]
	if !ok {
		// Timed out, answered first by the other replica, or the request
		// was already decided.
		r.stats.LateResponses++
		return nil, nil
	}
	r.stats.LookupResponses++
	p := r.pending[l.request]
	current := served == p.m.Epoch()
	if current && n != len(l.segments) {
		panic(fmt.Sprintf("route: replica %s answered %d segments of lookup %d, which asked about %d", from, n, id, len(l.segments)))
	}
	if current {
		if retry, ok := r.coldAnswer(now, p, l, id, from, cold); ok {
			return nil, retry
		}
	}
	if r.next != nil && served == r.next.Epoch() {
		// The replica has moved on to the next map: so must the router, for
		// requests from now on.
		r.stats.ForcedSwitches++
		r.adopt()
	}
	if !current {
		// Answered under another shard map: the replica may not own these
		// keys, so the segments count as unmatched.
		r.stats.WrongEpochResponses++
	}
	for i, s := range l.segments {
		res := segment{done: true, failed: true}
		if current {
			ms := matches(i)
			res = segment{done: true, matches: r.current(ms)}
			if r.cache != nil && !cold {
				// Kept as answered: whether a match belongs to a replaced
				// incarnation is decided when it is used.
				r.cache.put(now, p.m.Epoch(), p.segs[s], ms)
			}
		}
		r.finishSegment(p, s, res)
	}
	return r.advance(now, p)
}

// Handle processes a lookup response, a load sample, or (for a full-replica
// router) a mutation batch.
func (r *Router) Handle(now sm.Time, from sm.NodeID, m sm.Message) ([]Decision, []sm.Envelope) {
	switch m := m.(type) {
	case *sm.LookupResponse:
		return r.answer(now, from, m.ID, m.ServedMapEpoch, m.Cold, 1, func(int) []sm.WorkerMatch { return m.Matches })
	case *sm.LookupBatchResponse:
		return r.answer(now, from, m.ID, m.ServedMapEpoch, m.Cold, len(m.Matches), func(i int) []sm.WorkerMatch { return m.Matches[i] })
	case *sm.MembershipHeartbeat:
		r.lastBeat, r.beating = now, true
		return nil, nil
	case *sm.ReplicaWarm:
		k := epochNode{m.MapEpoch, from}
		delete(r.cold, k)
		if m.MapEpoch > r.cfg.Map.Epoch() && (r.next == nil || m.MapEpoch > r.next.Epoch()) {
			r.warm[k] = true // for a map not yet known: remember it for Prepare
		}
		if r.next != nil && m.MapEpoch == r.next.Epoch() && r.nextIsWarm() {
			r.adopt()
		}
		return nil, nil
	case *sm.MembershipUpdate:
		st := r.live[m.Worker]
		if st == nil {
			return nil, nil // a worker this router does not serve
		}
		if m.Incarnation < st.incarnation {
			r.stats.StaleMembership++
			return nil, nil
		}
		st.alive, st.incarnation = m.Alive, m.Incarnation
		return nil, nil
	case *sm.LoadSample:
		l := r.loads[m.Worker]
		if l == nil || m.At < l.at {
			r.stats.StaleLoadSamples++
			return nil, nil
		}
		l.at, l.outstanding, l.queuedTokens = m.At, int64(m.Running)+int64(m.Queued), m.QueuedTokens
		// Keep only what was routed after the sample was taken.
		n := 0
		for n < len(l.routed) && l.routed[n].at <= m.At {
			n++
		}
		l.routed = l.routed[n:]
		return nil, nil
	case *sm.MutationBatch, *sm.DigestOffer, *sm.Snapshot:
		if r.replica == nil {
			panic(fmt.Sprintf("route: %T sent to a router without a full replica", m))
		}
		return nil, r.replica.Handle(now, from, m)
	default:
		panic(fmt.Sprintf("route: router cannot handle %T", m))
	}
}

// advance folds answered segments into the per-worker match, in order, and
// decides once nothing more can change the outcome.
func (r *Router) advance(now sm.Time, p *pendingRequest) ([]Decision, []sm.Envelope) {
	var out []sm.Envelope
	for {
		r.merge(p)
		// Keep going while segments remain and either nothing has been
		// merged yet (answers so far are for later segments) or some worker
		// still matches every merged segment.
		if p.merged >= len(p.segs) || p.merged > 0 && len(p.alive) == 0 {
			break
		}
		envs, hits := r.issue(now, p)
		out = append(out, envs...)
		if hits == 0 {
			return nil, out
		}
		// The cache answered some segments at once: merge them, which may
		// settle the request.
	}
	// Decided: forget lookups still in flight.
	for _, ids := range p.lookups {
		for _, id := range ids {
			delete(r.lookups, id)
		}
	}
	delete(r.pending, p.req.ID)
	d := r.decide(p.submitted, now, p.req, p.ask, p.matched, p.issued-p.cached, p.failed)
	d.Hedged = p.hedged
	return []Decision{d}, out
}

// merge folds answered segments into the per-worker match, in order, up to
// the first unanswered one or until no worker can match further.
func (r *Router) merge(p *pendingRequest) {
	for p.merged < len(p.segs) && p.results[p.merged].done {
		j := p.merged
		res := p.results[j]
		if res.failed {
			p.failed++
		}
		next := map[sm.WorkerID]bool{}
		for _, m := range res.matches {
			if j > 0 && !p.alive[m.Worker] {
				continue // the worker already missed an earlier block
			}
			p.matched[m.Worker] = p.segs[j].First + int(m.Matched)
			if int(m.Matched) == len(p.segs[j].Keys) {
				next[m.Worker] = true
			}
		}
		p.alive = next
		p.merged++
		if len(p.alive) == 0 && p.merged < len(p.segs) {
			r.stats.EarlyTerminations++
			break
		}
	}
}

// decide applies the policy and records the routed load.
func (r *Router) decide(submitted, now sm.Time, req Request, a Ask, matched map[sm.WorkerID]int, queried, failed int) Decision {
	cands := make([]Candidate, 0, len(r.cfg.Workers))
	for _, w := range r.cfg.Workers {
		if !r.live[w].alive {
			continue // its lease expired
		}
		outstanding, queued := r.loadOf(w)
		cands = append(cands, Candidate{Worker: w, Matched: matched[w], Outstanding: outstanding, QueuedTokens: queued})
	}
	if len(cands) == 0 {
		r.stats.Decisions++
		return Decision{RequestID: req.ID, NoLiveWorker: true, SegmentsQueried: queried, SegmentsFailed: failed,
			Submitted: submitted, Decided: now}
	}
	policy := r.cfg.Policy
	if r.frozen(now) {
		policy = LeastLoaded{}
		r.stats.FrozenDecisions++
	}
	c := policy.Choose(a, cands)
	chosen := cands[c.Index]
	newTokens := len(req.Tokens) - chosen.Matched*r.bs
	l := r.loads[c.Worker]
	l.routed = append(l.routed, routedRequest{at: now, tokens: int64(newTokens)})
	r.stats.Decisions++
	return Decision{
		RequestID: req.ID, Worker: c.Worker, Claimed: chosen.Matched, NewPrefillTokens: newTokens,
		Outstanding: chosen.Outstanding, QueuedTokens: chosen.QueuedTokens, Cost: c.Cost,
		SegmentsQueried: queried, SegmentsFailed: failed, Submitted: submitted, Decided: now,
	}
}

// loadOf returns the router's estimate of a worker's outstanding requests
// and queued prefill tokens: the last sample plus what the router has sent
// there since.
func (r *Router) loadOf(w sm.WorkerID) (outstanding, queuedTokens int64) {
	if r.cfg.Source == SourceOracle {
		return r.cfg.TrueLoad(w)
	}
	l := r.loads[w]
	tokens := l.queuedTokens
	for _, rr := range l.routed {
		tokens += rr.tokens
	}
	return l.outstanding + int64(len(l.routed)), tokens
}

// Tick hedges lookups that are slow and times out segments that have not
// answered; a timed-out segment counts as unmatched.
func (r *Router) Tick(now sm.Time) ([]Decision, []sm.Envelope) {
	var decisions []Decision
	var out []sm.Envelope
	expired, dueLookups := r.due(now)
	// A lookup never answered by its deadline counts as taking the whole
	// timeout, so a replica that stops answering stops being chosen first.
	for _, id := range slices.Sorted(maps.Keys(expired)) {
		s := r.outstanding[id]
		r.answered(id, s)
		r.measure(s.replica, r.cfg.Timeout)
	}
	// Lookups in id order, as the work they cause depends on it; those sent
	// while handling these wait for a later tick.
	for _, id := range slices.Sorted(maps.Keys(dueLookups)) {
		l, ok := r.lookups[id]
		if !ok {
			continue // removed when its segment finished earlier in this tick
		}
		p := r.pending[l.request]
		switch {
		case l.deadline <= now:
			r.stats.LookupTimeouts += uint64(len(l.segments))
			for _, s := range l.segments {
				r.finishSegment(p, s, segment{done: true, failed: true})
			}
			d, e := r.advance(now, p)
			decisions, out = append(decisions, d...), append(out, e...)
		case l.hedgeable && l.hedgeAt <= now:
			l.hedgeable = false
			replicas := p.m.Owner(p.segs[l.segments[0]].Keys[0]).Replicas
			hedge := &lookup{request: l.request, segments: l.segments, deadline: l.deadline}
			out = append(out, r.send(now, p, hedge, r.fastest(p.m.Epoch(), replicas, l.replica)))
			p.hedged += len(l.segments)
			r.stats.Hedges++
		}
	}
	if r.replica != nil {
		out = append(out, r.replica.Tick(now)...)
	}
	return decisions, out
}

// NextTick returns when Tick next has work to do.
func (r *Router) NextTick() (sm.Time, bool) {
	next, ok := r.nextDeadline()
	if r.replica != nil {
		if t, has := r.replica.NextTick(); has && (!ok || t < next) {
			next, ok = t, true
		}
	}
	return next, ok
}

// Replica returns the embedded replica of a full-replica router, for
// audits; nil otherwise.
func (r *Router) Replica() *index.Replica { return r.replica }

// Quiescent reports whether the router is waiting for no lookup.
func (r *Router) Quiescent() bool {
	return len(r.pending) == 0 && (r.replica == nil || r.replica.Quiescent())
}
