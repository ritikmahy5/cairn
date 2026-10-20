// Package des runs Cairn's components in one process on virtual time.
//
// A Scheduler executes events in order of virtual time; events scheduled for
// the same instant run in the order they were scheduled. Nothing reads the
// wall clock and all randomness comes from Streams derived from one seed, so
// a run is reproducible bit for bit from its seed. Every executed event is
// folded into a running hash, which tests compare to check that two runs did
// exactly the same thing.
package des

import (
	"container/heap"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"time"

	"github.com/ritikmahy5/cairn/internal/sm"
)

// Scheduler is a discrete-event scheduler. It is not safe for concurrent use;
// a simulation runs on a single goroutine.
type Scheduler struct {
	now      sm.Time
	counter  uint64 // insertion order, the tie-breaker for equal times
	queue    eventQueue
	executed uint64
	log      hash.Hash
	scratch  []byte
}

// NewScheduler returns a scheduler at virtual time zero with no events.
func NewScheduler() *Scheduler {
	return &Scheduler{log: sha256.New()}
}

// Now returns the current virtual time: the time of the event being executed,
// or of the last one executed.
func (s *Scheduler) Now() sm.Time { return s.now }

// At schedules fn to run at virtual time at. The label describes the event
// in the event log (for example "deliver agent-3 -> replica-1 batch 17"); it
// must be derived only from simulation state so that equal runs produce equal
// logs. At panics if at is earlier than Now: an event in the past would mean
// the caller's notion of time is broken.
func (s *Scheduler) At(at sm.Time, label string, fn func(now sm.Time)) {
	if at < s.now {
		panic(fmt.Sprintf("des: event %q scheduled at %v, before the current time %v", label, at, s.now))
	}
	s.counter++
	heap.Push(&s.queue, &event{at: at, seq: s.counter, label: label, fn: fn})
}

// After schedules fn to run d after the current time. It panics if d < 0.
func (s *Scheduler) After(d time.Duration, label string, fn func(now sm.Time)) {
	s.At(s.now.Add(d), label, fn)
}

// Step executes the next event and reports whether there was one.
func (s *Scheduler) Step() bool {
	if s.queue.Len() == 0 {
		return false
	}
	ev := heap.Pop(&s.queue).(*event)
	s.now = ev.at
	s.record(ev)
	ev.fn(ev.at)
	return true
}

// RunUntil executes every event scheduled at or before end, including events
// those events schedule, then advances the clock to end. Later events stay
// queued.
func (s *Scheduler) RunUntil(end sm.Time) {
	if end < s.now {
		panic(fmt.Sprintf("des: RunUntil(%v) is before the current time %v", end, s.now))
	}
	for s.queue.Len() > 0 && s.queue[0].at <= end {
		s.Step()
	}
	s.now = end
}

// Pending returns the number of queued events.
func (s *Scheduler) Pending() int { return s.queue.Len() }

// Executed returns the number of events executed so far.
func (s *Scheduler) Executed() uint64 { return s.executed }

// LogHash returns the SHA-256 of the log of executed events so far. Each
// event contributes its time, its insertion number and its label, so two runs
// have equal hashes only if they executed the same events in the same order
// at the same virtual times.
func (s *Scheduler) LogHash() [sha256.Size]byte {
	var sum [sha256.Size]byte
	s.log.Sum(sum[:0])
	return sum
}

func (s *Scheduler) record(ev *event) {
	s.executed++
	b := s.scratch[:0]
	b = binary.LittleEndian.AppendUint64(b, uint64(ev.at))
	b = binary.LittleEndian.AppendUint64(b, ev.seq)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(ev.label)))
	b = append(b, ev.label...)
	s.log.Write(b) // hash.Hash.Write never returns an error
	s.scratch = b
}

type event struct {
	at    sm.Time
	seq   uint64
	label string
	fn    func(now sm.Time)
}

// eventQueue is a min-heap ordered by (at, seq).
type eventQueue []*event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x any)   { *q = append(*q, x.(*event)) }
func (q *eventQueue) Pop() any {
	old := *q
	n := len(old)
	ev := old[n-1]
	old[n-1] = nil
	*q = old[:n-1]
	return ev
}
