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
//     of the chain.
//   - SourceOracle: the router reads the workers' true caches (simulation
//     only; an upper bound, not a baseline).
//
// Index lookups go out in segment order with at most Parallelism in flight.
// Because a worker's match ends at its first missing block, the router
// stops as soon as no worker fully matches a segment. A segment that does
// not answer within Timeout counts as unmatched for every worker: the
// router can only underestimate reuse, never act on data it did not get.
// The router is a sans-I/O state machine.
package route

import (
	"cmp"
	"fmt"
	"maps"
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
	// per-lookup timeout, and the replicas of each shard (the first one is
	// asked).
	SegmentLen  int
	Parallelism int
	Timeout     time.Duration
	Shards      [][]sm.NodeID
	MapEpoch    uint64

	// For SourceApproximate: the assumed cache size of each worker, in
	// blocks.
	ApproxCapacity int

	// For SourceFullReplica: the embedded replica.
	Replica index.Config

	// For SourceOracle: the true number of leading blocks of a chain cached
	// on a worker, and its true outstanding requests and queued tokens.
	TrueMatch func(w sm.WorkerID, chain []keys.BlockKey) int
	TrueLoad  func(w sm.WorkerID) (outstanding, queuedTokens int64)
}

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
		if c.SegmentLen < 1 || c.Parallelism < 1 || c.Timeout <= 0 || len(c.Shards) == 0 {
			return fmt.Errorf("route: index source needs segment length, parallelism, timeout and shards")
		}
		for i, s := range c.Shards {
			if len(s) == 0 {
				return fmt.Errorf("route: shard %d has no replicas", i)
			}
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
	// SegmentsQueried and SegmentsFailed count index lookups.
	SegmentsQueried, SegmentsFailed int
	Submitted, Decided              sm.Time
}

// Stats counts router activity.
type Stats struct {
	Decisions, LookupsSent, LookupResponses, LateResponses uint64
	LookupTimeouts, EarlyTerminations, StaleLoadSamples    uint64
	WrongEpochResponses                                    uint64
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
	req       Request
	submitted sm.Time
	chain     []keys.BlockKey // reusable part of the chain
	ask       Ask
	segs      []keys.Segment
	results   []segment
	issued    int // segments sent so far, in order
	inflight  int
	merged    int // segments folded into matched
	alive     map[sm.WorkerID]bool
	matched   map[sm.WorkerID]int
	failed    int
}

type lookup struct {
	request  uint64
	segment  int
	deadline sm.Time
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
	stats    Stats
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
	}
	for _, w := range cfg.Workers {
		r.loads[w] = &load{}
	}
	switch cfg.Source {
	case SourceApproximate:
		r.approx = newApproxIndex(cfg.ApproxCapacity)
	case SourceFullReplica:
		r.replica = index.NewReplica(cfg.Replica)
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
	if r.cfg.Source != SourceIndex || len(chain) == 0 {
		var matched map[sm.WorkerID]int
		switch r.cfg.Source {
		case SourceApproximate:
			matched = map[sm.WorkerID]int{}
			for _, w := range r.cfg.Workers {
				matched[w] = r.approx.matched(w, chain)
			}
		case SourceFullReplica:
			matched = fromMatches(r.replica.LongestPrefix(chain))
		case SourceOracle:
			matched = map[sm.WorkerID]int{}
			for _, w := range r.cfg.Workers {
				matched[w] = r.cfg.TrueMatch(w, chain)
			}
		}
		d := r.decide(now, now, req, a, matched, 0, 0)
		if r.approx != nil {
			r.approx.routed(d.Worker, full)
		}
		return []Decision{d}, nil
	}
	p := &pendingRequest{
		req: req, submitted: now, chain: chain, ask: a, segs: keys.Segments(chain, r.cfg.SegmentLen),
		alive: map[sm.WorkerID]bool{}, matched: map[sm.WorkerID]int{},
	}
	p.results = make([]segment, len(p.segs))
	r.pending[req.ID] = p
	return nil, r.issue(now, p)
}

func fromMatches(ms []sm.WorkerMatch) map[sm.WorkerID]int {
	out := make(map[sm.WorkerID]int, len(ms))
	for _, m := range ms {
		out[m.Worker] = int(m.Matched)
	}
	return out
}

// issue sends lookups for further segments, in order, up to the parallelism
// limit.
func (r *Router) issue(now sm.Time, p *pendingRequest) []sm.Envelope {
	var out []sm.Envelope
	for p.inflight < r.cfg.Parallelism && p.issued < len(p.segs) {
		seg := p.segs[p.issued]
		r.lookupID++
		r.lookups[r.lookupID] = &lookup{request: p.req.ID, segment: p.issued, deadline: now.Add(r.cfg.Timeout)}
		replica := r.cfg.Shards[shardmap.Owner(seg.Keys[0], len(r.cfg.Shards))][0]
		out = append(out, sm.Envelope{To: replica, Msg: &sm.LookupRequest{
			ID: r.lookupID, Namespace: r.ns, Keys: seg.Keys, FirstDepth: uint32(seg.First), MapEpoch: r.cfg.MapEpoch,
		}})
		p.issued++
		p.inflight++
		r.stats.LookupsSent++
	}
	return out
}

// Handle processes a lookup response, a load sample, or (for a full-replica
// router) a mutation batch.
func (r *Router) Handle(now sm.Time, from sm.NodeID, m sm.Message) ([]Decision, []sm.Envelope) {
	switch m := m.(type) {
	case *sm.LookupResponse:
		l, ok := r.lookups[m.ID]
		if !ok {
			r.stats.LateResponses++ // timed out, or the request was already decided
			return nil, nil
		}
		delete(r.lookups, m.ID)
		r.stats.LookupResponses++
		p := r.pending[l.request]
		p.inflight--
		if m.ServedMapEpoch != r.cfg.MapEpoch {
			// Answered under another shard map: the replica may not own
			// these keys, so the segment counts as unmatched.
			r.stats.WrongEpochResponses++
			p.results[l.segment] = segment{done: true, failed: true}
		} else {
			p.results[l.segment] = segment{done: true, matches: m.Matches}
		}
		return r.advance(now, p)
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
	case *sm.MutationBatch:
		if r.replica == nil {
			panic("route: mutation batch sent to a router without a full replica")
		}
		return nil, r.replica.Handle(now, from, m)
	default:
		panic(fmt.Sprintf("route: router cannot handle %T", m))
	}
}

// advance folds answered segments into the per-worker match, in order, and
// decides once nothing more can change the outcome.
func (r *Router) advance(now sm.Time, p *pendingRequest) ([]Decision, []sm.Envelope) {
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
	// Keep going while segments remain and either nothing has been merged
	// yet (answers so far are for later segments) or some worker still
	// matches every merged segment.
	if p.merged < len(p.segs) && (p.merged == 0 || len(p.alive) > 0) {
		return nil, r.issue(now, p)
	}
	// Decided: forget lookups still in flight.
	for _, id := range slices.Sorted(maps.Keys(r.lookups)) {
		if r.lookups[id].request == p.req.ID {
			delete(r.lookups, id)
		}
	}
	delete(r.pending, p.req.ID)
	return []Decision{r.decide(p.submitted, now, p.req, p.ask, p.matched, p.issued, p.failed)}, nil
}

// decide applies the policy and records the routed load.
func (r *Router) decide(submitted, now sm.Time, req Request, a Ask, matched map[sm.WorkerID]int, queried, failed int) Decision {
	cands := make([]Candidate, len(r.cfg.Workers))
	for i, w := range r.cfg.Workers {
		outstanding, queued := r.loadOf(w)
		cands[i] = Candidate{Worker: w, Matched: matched[w], Outstanding: outstanding, QueuedTokens: queued}
	}
	c := r.cfg.Policy.Choose(a, cands)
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

// Tick times out lookups that have not answered; their segments count as
// unmatched.
func (r *Router) Tick(now sm.Time) ([]Decision, []sm.Envelope) {
	var decisions []Decision
	var out []sm.Envelope
	ids := slices.SortedFunc(maps.Keys(r.lookups), cmp.Compare[uint64])
	for _, id := range ids {
		l, ok := r.lookups[id]
		if !ok || l.deadline > now {
			continue
		}
		delete(r.lookups, id)
		r.stats.LookupTimeouts++
		p := r.pending[l.request]
		p.inflight--
		p.results[l.segment] = segment{done: true, failed: true}
		d, e := r.advance(now, p)
		decisions, out = append(decisions, d...), append(out, e...)
	}
	if r.replica != nil {
		out = append(out, r.replica.Tick(now)...)
	}
	return decisions, out
}

// NextTick returns when Tick next has work to do.
func (r *Router) NextTick() (sm.Time, bool) {
	var next sm.Time
	ok := false
	for _, l := range r.lookups {
		if !ok || l.deadline < next {
			next, ok = l.deadline, true
		}
	}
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
