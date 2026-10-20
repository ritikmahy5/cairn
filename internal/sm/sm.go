// Package sm defines the types shared by Cairn's protocol state machines.
//
// The agent, the index replica and the router are written as deterministic
// state machines. Each one is handed an input message together with the
// current time and returns the messages it wants to send; it never starts
// goroutines, opens sockets, reads a clock or uses global randomness. The
// same code can then be driven by gRPC servers and real timers in a
// deployment, or by the discrete-event simulator with virtual time, where a
// seed reproduces a run exactly.
package sm

import "time"

// Time is a point in time in nanoseconds. Under the simulator it is virtual
// time; in a live deployment it comes from a monotonic clock. State machines
// are always given the time and never read a clock themselves.
type Time int64

// Add returns t shifted by d.
func (t Time) Add(d time.Duration) Time { return t + Time(d) }

// Sub returns the duration t−u.
func (t Time) Sub(u Time) time.Duration { return time.Duration(t - u) }

// String formats t as the duration since time zero, e.g. "1.5ms".
func (t Time) String() string { return time.Duration(t).String() }

// NodeID names one component instance: an agent, an index replica or a
// router.
type NodeID string

// Message is a protocol message exchanged between state machines. The
// interface is sealed: only message types declared in this package implement
// it, so every message a state machine can receive is listed in one place.
type Message interface {
	isMessage()
}

// Envelope is a message addressed to a node. State machines return slices of
// envelopes; the driver around them is responsible for delivery.
type Envelope struct {
	To  NodeID
	Msg Message
}
