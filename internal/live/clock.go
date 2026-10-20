// Package live runs the state machines as networked services: gRPC servers
// and clients around them, real timers, and the drivers that feed them.
// All logic stays in the state machines; this package only moves messages
// and time.
package live

import (
	"time"

	"github.com/ritikmahy5/cairn/internal/sm"
)

// Clock gives live time to the state machines. Its readings are
// nanoseconds since the Unix epoch, so readings from different processes
// on synchronized hosts are comparable, but they advance with the
// monotonic clock, so a wall-clock step while running moves no timer.
type Clock struct {
	base   time.Time // carries a monotonic reading
	baseNs int64     // base as Unix nanoseconds
}

// NewClock returns a clock anchored at the current wall-clock time.
func NewClock() *Clock {
	now := time.Now()
	return &Clock{base: now, baseNs: now.UnixNano()}
}

// Now returns the current time.
func (c *Clock) Now() sm.Time { return sm.Time(c.baseNs + int64(time.Since(c.base))) }

// Until returns how long until t.
func (c *Clock) Until(t sm.Time) time.Duration { return time.Duration(t - c.Now()) }

// UnixNano returns t as Unix nanoseconds, for the wire.
func (c *Clock) UnixNano(t sm.Time) int64 { return int64(t) }

// FromUnixNano returns the time of a Unix-nanosecond reading from the wire.
func (c *Clock) FromUnixNano(ns int64) sm.Time { return sm.Time(ns) }
