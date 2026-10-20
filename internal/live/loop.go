package live

import (
	"context"
	"time"

	"github.com/ritikmahy5/cairn/internal/sm"
)

// Loop drives one state machine in real time. Every call into the machine
// runs on the loop's goroutine, one at a time, so the machine needs no
// locking, exactly as under the simulator's scheduler; the loop also calls
// Tick whenever the machine's next deadline passes.
type Loop struct {
	clock *Clock
	tick  func(now sm.Time) []sm.Envelope
	next  func() (sm.Time, bool)
	send  func([]sm.Envelope)
	in    chan func(now sm.Time) []sm.Envelope
}

// NewLoop returns a loop for a machine with the given Tick and NextTick.
// send receives every envelope the machine emits; it runs on the loop's
// goroutine and must not block. queue bounds the calls waiting to run.
func NewLoop(clock *Clock, tick func(sm.Time) []sm.Envelope, next func() (sm.Time, bool), send func([]sm.Envelope), queue int) *Loop {
	return &Loop{clock: clock, tick: tick, next: next, send: send, in: make(chan func(sm.Time) []sm.Envelope, queue)}
}

// Do queues f to run on the loop with the current time; its envelopes are
// sent. It waits for room in the queue, so a busy machine slows its
// callers down instead of growing without bound, and gives up when ctx
// ends.
func (l *Loop) Do(ctx context.Context, f func(now sm.Time) []sm.Envelope) error {
	select {
	case l.in <- f:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Deliver queues a message for the machine's Handle.
func (l *Loop) Deliver(ctx context.Context, handle func(sm.Time, sm.NodeID, sm.Message) []sm.Envelope, from sm.NodeID, m sm.Message) error {
	return l.Do(ctx, func(now sm.Time) []sm.Envelope { return handle(now, from, m) })
}

// Run drives the machine until ctx ends.
func (l *Loop) Run(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		// Tick as long as a deadline has passed, then sleep until the next.
		var wait time.Duration
		for {
			t, ok := l.next()
			if !ok {
				wait = time.Hour
				break
			}
			if wait = l.clock.Until(t); wait > 0 {
				break
			}
			l.send(l.tick(l.clock.Now()))
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(wait)
		select {
		case <-ctx.Done():
			return
		case f := <-l.in:
			l.send(f(l.clock.Now()))
		case <-timer.C:
		}
	}
}

// Query runs f on loop l and waits for its result, for reading a machine's
// state (statistics, sizes) without racing it.
func Query[T any](ctx context.Context, l *Loop, f func() T) (T, error) {
	ch := make(chan T, 1)
	err := l.Do(ctx, func(sm.Time) []sm.Envelope { ch <- f(); return nil })
	if err != nil {
		var zero T
		return zero, err
	}
	select {
	case v := <-ch:
		return v, nil
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err()
	}
}
