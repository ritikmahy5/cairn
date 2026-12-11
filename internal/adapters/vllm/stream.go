package vllm

import (
	"hash/fnv"
	"maps"
	"slices"
)

// Stream puts vLLM's messages in order. vLLM numbers its batches 0, 1, 2,
// ... per engine process and keeps the latest ones (10,000 by default) for
// replay. A subscriber can miss messages (a ZeroMQ publisher drops them for
// a subscriber that falls behind), so on a gap Stream asks for a replay of
// the missing range and holds later messages until it arrives. Only messages
// no replay can supply are lost.
//
// The subscription never sends a number twice, so a number below the next
// one expected means the engine restarted, which empties its cache — unless
// it is the subscription's late copy of a batch a replay already delivered:
// vLLM sends a batch to subscribers before it buffers it for replay, but
// the two travel on different connections, so a replay can overtake the
// subscription. A late copy has the same payload as the replayed one; a
// restarted engine's batch of the same number does not.
//
// The first connection starts with a replay from 0 (PendingReplay), so the
// agent learns what the engine still has in its replay buffer even if the
// engine publishes nothing more: a ZeroMQ subscription receives only what is
// published after it has connected, and an idle engine may not publish
// again for a long time. Anything older than the buffer stays unknown, which
// costs reuse but never claims a block the engine does not hold. After a
// restart Stream asks for a replay from 0 on the restarted engine's first
// message, and that message is delivered marked Lost. After Reset (a lost
// connection) the caller is handed a Lost marker to pass on at once, since
// the engine may have restarted with an empty cache and published nothing
// yet, and the next connection again starts with a replay from 0.
//
// Stream is a deterministic state machine without I/O: the caller passes it
// what arrives on the subscription and on the replay socket, sends the
// replay requests it returns, calls ReplayDone when a replay ends (its end
// marker arrives) or times out, and calls Reset when it had to reconnect.
type Stream struct {
	started bool
	next    uint64 // the next sequence number to deliver
	held    map[uint64]Message
	// early holds the payload hashes of batches a replay delivered that the
	// subscription may still deliver late; the subscription is in order, so
	// a number of its own retires every earlier one.
	early map[uint64]uint64
	// replaying is set while a replay is outstanding; history marks a
	// replay from 0, whose missing beginning is not a loss; progress is set
	// when the outstanding replay has delivered something.
	replaying, history, progress bool
	// lostPending marks the next message delivered as following a loss;
	// pendingReplay asks the next connection for the engine's history.
	lostPending, pendingReplay bool
	stats                      StreamStats
}

// StreamStats counts what the stream did.
type StreamStats struct {
	Delivered, Replayed, Duplicates, ReplayRequests uint64
	// Lost counts messages neither the subscription nor a replay supplied,
	// Restarts the times the engine's numbering went backwards, and
	// Reconnects the times the caller had to reconnect.
	Lost, Restarts, Reconnects uint64
}

// Delivery is a message to process, in order. Lost is set when messages
// before it were lost, the engine restarted or the connection to it was
// lost: what was known of the engine's cache can no longer be trusted.
type Delivery struct {
	Message
	Lost bool
}

// NewStream returns a stream that has seen nothing yet; its first
// connection asks for the engine's history (PendingReplay).
func NewStream() *Stream {
	return &Stream{held: map[uint64]Message{}, early: map[uint64]uint64{}, pendingReplay: true}
}

// Stats returns the stream's counters.
func (s *Stream) Stats() StreamStats { return s.stats }

// Reset starts over after the caller lost its connection to the engine:
// the engine may have restarted, and messages may have been missed, so
// nothing known about its numbering is kept. It returns a marker to deliver
// at once: Lost, with no payload.
func (s *Stream) Reset() Delivery {
	s.stats.Reconnects++
	s.restart()
	s.lostPending, s.pendingReplay = false, true
	return Delivery{Lost: true}
}

// PendingReplay reports whether a new connection should start with a
// replay, and from where; it then counts as requested.
func (s *Stream) PendingReplay() (from uint64, ok bool) {
	if !s.pendingReplay {
		return 0, false
	}
	s.pendingReplay = false
	s.started, s.history = true, true
	return s.request(), true
}

func (s *Stream) restart() {
	clear(s.held)
	clear(s.early)
	s.started, s.next, s.replaying, s.history, s.progress, s.lostPending, s.pendingReplay = false, 0, false, false, false, true, false
}

func payloadHash(b []byte) uint64 {
	h := fnv.New64a()
	_, _ = h.Write(b)
	return h.Sum64()
}

// Published takes a message from the subscription. It returns the messages
// now in order and, if replay is set, the sequence number to ask a replay
// from.
func (s *Stream) Published(m Message) (out []Delivery, replayFrom uint64, replay bool) {
	h, early := s.early[m.Seq]
	for q := range s.early {
		if q <= m.Seq {
			delete(s.early, q)
		}
	}
	if early && h == payloadHash(m.Payload) {
		s.stats.Duplicates++
		return nil, 0, false
	}
	if s.started && m.Seq < s.next {
		s.stats.Restarts++
		s.restart()
	}
	if !s.started {
		// A live message started the stream: it asks for the history
		// itself below, so a connection start has nothing left to ask.
		s.started, s.pendingReplay = true, false
		if m.Seq > 0 {
			s.held[m.Seq] = m
			s.history = true
			return nil, s.request(), true
		}
		s.next = 0
	}
	s.held[m.Seq] = m
	if m.Seq > s.next {
		if s.replaying {
			return nil, 0, false
		}
		return nil, s.request(), true
	}
	return s.drain(false), 0, false
}

// Replayed takes a message from a replay.
func (s *Stream) Replayed(m Message) []Delivery {
	if !s.replaying || m.Seq < s.next {
		s.stats.Duplicates++
		return nil
	}
	s.stats.Replayed++
	lost := false
	if m.Seq > s.next {
		// The replay buffer no longer reaches back to next. Before the
		// first message that is only history the agent never had.
		if !s.history {
			s.stats.Lost += m.Seq - s.next
			lost = true
		}
		s.next = m.Seq
	}
	s.history = false
	s.held[m.Seq] = m
	s.early[m.Seq] = payloadHash(m.Payload)
	out := s.drain(lost)
	s.progress = s.progress || len(out) > 0
	return out
}

// ReplayDone ends the outstanding replay. A hole the replay made progress
// towards is asked for again (later messages may have been dropped while it
// ran); a hole it did nothing for is lost. It returns what is now in order
// and, if replay is set, the next replay to request.
func (s *Stream) ReplayDone() (out []Delivery, replayFrom uint64, replay bool) {
	if !s.replaying {
		return nil, 0, false
	}
	s.replaying = false
	history, progress := s.history, s.progress
	s.history, s.progress = false, false
	if len(s.held) == 0 {
		return nil, 0, false
	}
	if progress {
		return nil, s.request(), true
	}
	first := slices.Min(slices.Collect(maps.Keys(s.held)))
	lost := !history
	if lost {
		s.stats.Lost += first - s.next
	}
	s.next = first
	out = s.drain(lost)
	if len(s.held) > 0 {
		return out, s.request(), true
	}
	return out, 0, false
}

// Replaying reports whether a replay is outstanding.
func (s *Stream) Replaying() bool { return s.replaying }

func (s *Stream) request() uint64 {
	s.replaying = true
	s.stats.ReplayRequests++
	return s.next
}

// deliver delivers m as the next message.
func (s *Stream) deliver(m Message, lost bool) []Delivery {
	s.next = m.Seq + 1
	s.stats.Delivered++
	lost = lost || s.lostPending
	s.lostPending = false
	return []Delivery{{Message: m, Lost: lost}}
}

// drain delivers held messages from next on while they are consecutive;
// lost marks the first one delivered.
func (s *Stream) drain(lost bool) []Delivery {
	var out []Delivery
	for {
		m, ok := s.held[s.next]
		if !ok {
			return out
		}
		delete(s.held, s.next)
		out = append(out, s.deliver(m, lost)...)
		lost = false
	}
}
