package sim

import (
	"encoding/binary"
	"fmt"

	"github.com/ritikmahy5/cairn/internal/agent"
	"github.com/ritikmahy5/cairn/internal/keys"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// Request is one inference request.
type Request struct {
	ID      uint64
	Arrival sm.Time
	// Prompt and Output are the token IDs of the prompt and of the response
	// the simulated model will produce. Output is fixed in advance so that a
	// later turn of the same conversation can reuse it.
	Prompt []uint32
	Output []uint32
	// Keys are the canonical keys of the prompt's full blocks.
	Keys []keys.BlockKey
}

// FullBlocks returns the number of full blocks in the prompt.
func (r *Request) FullBlocks(blockSize int) int { return len(r.Prompt) / blockSize }

// WorkerConfig configures one simulated worker.
type WorkerConfig struct {
	ID             sm.WorkerID
	BlockSize      int
	CapacityBlocks int
	MaxConcurrency int
	Cost           CostModel
	Namespace      keys.NamespaceID
}

// Started reports that a request began executing. TrueBlocks is how many of
// its blocks were reused from the cache.
type Started struct {
	Request    *Request
	At         sm.Time
	TrueBlocks int
}

// Finished reports a completed request.
type Finished struct {
	Request    *Request
	FirstToken sm.Time
	Done       sm.Time
}

// Output is what a worker produced in one step.
type Output struct {
	Events   []agent.EngineEvent
	Started  []Started
	Finished []Finished
}

func (o *Output) merge(p Output) {
	o.Events = append(o.Events, p.Events...)
	o.Started = append(o.Started, p.Started...)
	o.Finished = append(o.Finished, p.Finished...)
}

// block is a cached (full, hashed) KV block.
type block struct {
	key        keys.BlockKey
	hash       uint64 // the engine's own name for the block
	refs       int    // running requests using it
	prev, next *block // LRU list of unreferenced blocks
}

type job struct {
	req        *Request
	hit        int      // blocks reused from the cache
	pinned     []*block // cached blocks the job holds a reference to, in chain order
	private    int      // allocated blocks not (yet) cached
	start      sm.Time
	firstToken sm.Time
	done       sm.Time
	prefilled  bool
}

// Worker is one simulated serving worker. Like the protocol state machines,
// it is driven with explicit times: Admit and Advance return what happened,
// and NextTick says when the next request phase completes.
type Worker struct {
	cfg     WorkerConfig
	cached  map[keys.BlockKey]*block
	lruHead *block // least recently released, evicted first
	lruTail *block
	lruLen  int
	used    int // allocated blocks: cached plus private
	queue   []*job
	running []*job
	seq     uint64 // the last engine event's sequence number
	// Rejected counts requests that could never fit in the cache.
	Rejected int
}

// NewWorker returns an idle worker with an empty cache.
func NewWorker(cfg WorkerConfig) *Worker {
	if cfg.BlockSize < 1 || cfg.CapacityBlocks < 1 || cfg.MaxConcurrency < 1 {
		panic(fmt.Sprintf("sim: invalid worker config %+v", cfg))
	}
	return &Worker{cfg: cfg, cached: map[keys.BlockKey]*block{}}
}

// EngineHash is the simulated engine's name for a block. It is a fixed
// mixing of the canonical key, deliberately different from it, so the agent
// has to canonicalize engine events the way it must for a real engine.
func EngineHash(k keys.BlockKey) uint64 {
	lo := binary.LittleEndian.Uint64(k[:8])
	hi := binary.LittleEndian.Uint64(k[8:])
	return mix64(lo^0x9e3779b97f4a7c15) ^ mix64(hi^0xc2b2ae3d27d4eb4f)
}

// mix64 is the splitmix64 finalizer.
func mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ x>>31
}

// PrefixMatch returns how many leading keys of chain are cached on the
// worker right now, capped at limit. It is the ground truth the oracle and
// the measurements use.
func (w *Worker) PrefixMatch(chain []keys.BlockKey, limit int) int {
	n := 0
	for n < len(chain) && n < limit {
		if _, ok := w.cached[chain[n]]; !ok {
			break
		}
		n++
	}
	return n
}

// Cached returns whether k is in the worker's cache.
func (w *Worker) Cached(k keys.BlockKey) bool {
	_, ok := w.cached[k]
	return ok
}

// CachedKeys returns every cached key. It is for audits and tests.
func (w *Worker) CachedKeys() map[keys.BlockKey]bool {
	out := make(map[keys.BlockKey]bool, len(w.cached))
	for k := range w.cached {
		out[k] = true
	}
	return out
}

// Load is the worker's current load.
func (w *Worker) Load() agent.Load {
	var queued int64
	for _, j := range w.queue {
		queued += int64(len(j.req.Prompt))
	}
	for _, j := range w.running {
		if !j.prefilled {
			queued += int64(len(j.req.Prompt) - j.hit*w.cfg.BlockSize)
		}
	}
	return agent.Load{QueuedTokens: queued, Running: int32(len(w.running)), Queued: int32(len(w.queue)), Used: int32(w.used)}
}

// blocksNeeded is how many blocks a request occupies in total.
func (w *Worker) blocksNeeded(r *Request) int {
	return (len(r.Prompt) + len(r.Output) + w.cfg.BlockSize - 1) / w.cfg.BlockSize
}

// Admit queues a request and starts whatever can start.
func (w *Worker) Admit(now sm.Time, r *Request) Output {
	if w.blocksNeeded(r) > w.cfg.CapacityBlocks {
		w.Rejected++
		return Output{}
	}
	w.queue = append(w.queue, &job{req: r})
	return w.numbered(w.startQueued(now))
}

// numbered gives out's events the next sequence numbers, as an engine
// numbers the events it publishes, so a consumer can tell if it missed some.
func (w *Worker) numbered(out Output) Output {
	for i := range out.Events {
		w.seq++
		out.Events[i].Seq = w.seq
	}
	return out
}

// LastSeq returns the sequence number of the worker's last engine event.
func (w *Worker) LastSeq() uint64 { return w.seq }

// ClearCache drops every cached block that no running request is using
// and reports the cache cleared, as an engine's prefix-cache reset does.
// Blocks in use stay cached, so afterwards the worker may hold blocks its
// agent has forgotten: lost reuse, never a false match.
func (w *Worker) ClearCache() Output {
	for b := w.lruHead; b != nil; {
		next := b.next
		w.unlink(b)
		delete(w.cached, b.key)
		w.used--
		b = next
	}
	return w.numbered(Output{Events: []agent.EngineEvent{{Kind: agent.AllCleared}}})
}

// startQueued starts queued requests in arrival order while a slot is free
// and the cache can hold them; a request that does not fit waits, and so do
// the ones behind it.
func (w *Worker) startQueued(now sm.Time) Output {
	var out Output
	for len(w.queue) > 0 && len(w.running) < w.cfg.MaxConcurrency {
		j := w.queue[0]
		bs := w.cfg.BlockSize
		hit := w.PrefixMatch(j.req.Keys, keys.ReusableBlocks(len(j.req.Prompt), bs))
		need := w.blocksNeeded(j.req) - hit
		if !w.canAllocate(need, j.req.Keys[:hit]) {
			break
		}
		w.queue = w.queue[1:]
		for _, k := range j.req.Keys[:hit] {
			j.pinned = append(j.pinned, w.pin(w.cached[k]))
		}
		out.Events = append(out.Events, w.allocate(need)...)
		j.hit, j.private, j.start = hit, need, now
		newTokens := len(j.req.Prompt) - hit*bs
		j.firstToken = now.Add(w.cfg.Cost.Prefill(newTokens, len(j.req.Prompt)))
		j.done = j.firstToken.Add(w.cfg.Cost.Decode(len(j.req.Output)))
		w.running = append(w.running, j)
		out.Started = append(out.Started, Started{Request: j.req, At: now, TrueBlocks: hit})
	}
	return out
}

// canAllocate reports whether need blocks can be found among free blocks
// and unreferenced cached blocks, not counting the blocks about to be
// pinned.
func (w *Worker) canAllocate(need int, pinning []keys.BlockKey) bool {
	available := w.cfg.CapacityBlocks - w.used + w.lruLen
	for _, k := range pinning {
		if w.cached[k].refs == 0 {
			available-- // it is in the LRU list but will be pinned, not evicted
		}
	}
	return available >= need
}

// allocate takes need blocks, evicting least recently released cached
// blocks when the free pool runs out.
func (w *Worker) allocate(need int) []agent.EngineEvent {
	var evicted []uint64
	for w.used+need > w.cfg.CapacityBlocks {
		b := w.lruHead
		w.unlink(b)
		delete(w.cached, b.key)
		w.used--
		evicted = append(evicted, b.hash)
	}
	w.used += need
	if len(evicted) == 0 {
		return nil
	}
	return []agent.EngineEvent{{Kind: agent.BlocksRemoved, BlockHashes: evicted}}
}

// Advance completes every request phase due at or before now and starts
// queued requests in the freed capacity.
func (w *Worker) Advance(now sm.Time) Output {
	var out Output
	for {
		j, prefill := w.nextDue(now)
		if j == nil {
			break
		}
		if prefill {
			out.Events = append(out.Events, w.cachePrompt(j)...)
			j.prefilled = true
			continue
		}
		out.Events = append(out.Events, w.finish(j)...)
		out.Finished = append(out.Finished, Finished{Request: j.req, FirstToken: j.firstToken, Done: j.done})
		out.merge(w.startQueued(j.done))
	}
	return w.numbered(out)
}

// nextDue returns the running job whose next phase is due earliest at or
// before now, in start order on ties.
func (w *Worker) nextDue(now sm.Time) (*job, bool) {
	var best *job
	var bestAt sm.Time
	var bestPrefill bool
	for _, j := range w.running {
		at, prefill := j.done, false
		if !j.prefilled {
			at, prefill = j.firstToken, true
		}
		if at <= now && (best == nil || at < bestAt) {
			best, bestAt, bestPrefill = j, at, prefill
		}
	}
	return best, bestPrefill
}

// NextTick returns when the next request phase completes.
func (w *Worker) NextTick() (sm.Time, bool) {
	var next sm.Time
	ok := false
	for _, j := range w.running {
		at := j.done
		if !j.prefilled {
			at = j.firstToken
		}
		if !ok || at < next {
			next, ok = at, true
		}
	}
	return next, ok
}

// cachePrompt makes the prompt's newly computed full blocks cacheable once
// prefill completes.
func (w *Worker) cachePrompt(j *job) []agent.EngineEvent {
	return w.cacheBlocks(j, j.req.Keys[j.hit:], j.hit)
}

// finish makes the full blocks completed during decode cacheable (so the
// next turn of a conversation can reuse them), then releases the request.
func (w *Worker) finish(j *job) []agent.EngineEvent {
	bs := w.cfg.BlockSize
	full := (len(j.req.Prompt) + len(j.req.Output)) / bs
	prompt := len(j.req.Keys)
	var events []agent.EngineEvent
	if full > prompt {
		seq := make([]uint32, 0, full*bs)
		seq = append(append(seq, j.req.Prompt...), j.req.Output...)
		var parent keys.BlockKey
		if prompt > 0 {
			parent = j.req.Keys[prompt-1]
		}
		extra := make([]keys.BlockKey, 0, full-prompt)
		for i := prompt; i < full; i++ {
			parent = keys.DeriveKey(w.cfg.Namespace, parent, seq[i*bs:(i+1)*bs], nil)
			extra = append(extra, parent)
		}
		events = w.cacheBlocksTokens(j, extra, prompt, seq)
	}
	// Release in reverse order, so the tail of the sequence is evicted
	// first (as vLLM does).
	for i := len(j.pinned) - 1; i >= 0; i-- {
		w.release(j.pinned[i])
	}
	w.used -= j.private
	for i, r := range w.running {
		if r == j {
			w.running = append(w.running[:i], w.running[i+1:]...)
			break
		}
	}
	return events
}

func (w *Worker) cacheBlocks(j *job, ks []keys.BlockKey, first int) []agent.EngineEvent {
	return w.cacheBlocksTokens(j, ks, first, j.req.Prompt)
}

// cacheBlocksTokens caches the blocks ks, which sit at positions first,
// first+1, ... of the token sequence seq, under job j. A block that is
// already cached (computed concurrently by another request) is shared and
// the job's private copy freed. Each run of newly cached blocks is reported
// as one stored event whose parent is the block before the run.
func (w *Worker) cacheBlocksTokens(j *job, ks []keys.BlockKey, first int, seq []uint32) []agent.EngineEvent {
	bs := w.cfg.BlockSize
	var events []agent.EngineEvent
	var run *agent.EngineEvent
	for i, k := range ks {
		pos := first + i
		if existing, ok := w.cached[k]; ok {
			j.pinned = append(j.pinned, w.pin(existing))
			j.private--
			w.used--
			run = nil
			continue
		}
		b := &block{key: k, hash: EngineHash(k), refs: 1}
		w.cached[k] = b
		j.pinned = append(j.pinned, b)
		j.private--
		if run == nil {
			events = append(events, agent.EngineEvent{Kind: agent.BlocksStored, BlockSize: uint32(bs)})
			run = &events[len(events)-1]
			if pos > 0 {
				run.ParentHash, run.HasParent = j.pinned[len(j.pinned)-2].hash, true
			}
		}
		run.BlockHashes = append(run.BlockHashes, b.hash)
		run.TokenIDs = append(run.TokenIDs, seq[pos*bs:(pos+1)*bs]...)
	}
	return events
}

func (w *Worker) pin(b *block) *block {
	if b.refs == 0 {
		w.unlink(b)
	}
	b.refs++
	return b
}

func (w *Worker) release(b *block) {
	b.refs--
	if b.refs == 0 {
		// Most recently released goes to the back; eviction takes the front.
		b.prev, b.next = w.lruTail, nil
		if w.lruTail != nil {
			w.lruTail.next = b
		} else {
			w.lruHead = b
		}
		w.lruTail = b
		w.lruLen++
	}
}

func (w *Worker) unlink(b *block) {
	if b.prev != nil {
		b.prev.next = b.next
	} else {
		w.lruHead = b.next
	}
	if b.next != nil {
		b.next.prev = b.prev
	} else {
		w.lruTail = b.prev
	}
	b.prev, b.next = nil, nil
	w.lruLen--
}

// Check verifies the worker's internal accounting: allocated blocks equal
// cached plus private blocks, and the LRU list holds exactly the
// unreferenced cached blocks. It is for tests and audits.
func (w *Worker) Check() error {
	private, unreferenced, inList := 0, 0, 0
	for _, j := range w.running {
		private += j.private
	}
	for _, b := range w.cached {
		if b.refs == 0 {
			unreferenced++
		}
	}
	for b := w.lruHead; b != nil; b = b.next {
		inList++
		if b.refs != 0 || w.cached[b.key] != b {
			return fmt.Errorf("sim: worker %d: LRU list holds a referenced or uncached block", w.cfg.ID)
		}
	}
	switch {
	case w.used != len(w.cached)+private:
		return fmt.Errorf("sim: worker %d: %d blocks used but %d cached + %d private", w.cfg.ID, w.used, len(w.cached), private)
	case w.used > w.cfg.CapacityBlocks:
		return fmt.Errorf("sim: worker %d: %d blocks used, capacity %d", w.cfg.ID, w.used, w.cfg.CapacityBlocks)
	case inList != unreferenced || inList != w.lruLen:
		return fmt.Errorf("sim: worker %d: LRU list has %d blocks, %d unreferenced, length %d", w.cfg.ID, inList, unreferenced, w.lruLen)
	}
	return nil
}
