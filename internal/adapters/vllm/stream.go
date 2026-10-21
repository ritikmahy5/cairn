package vllm

import (
	"maps"
	"slices"
)

// Stream puts vLLM's messages in order. vLLM numbers its batches 0, 1, 2,
// ... per engine process and keeps the latest ones (10,000 by default) for
// replay. A subscriber can miss messages (a ZeroMQ publisher drops them for
// a subscriber that falls behind), so on a gap Stream asks for a replay of
// the missing range and holds later messages until it arrives. Only messages
// no replay can supply are lost. The subscription never sends a number
// twice, so a number below the next one expected means the engine
// restarted, which empties its cache — unless a replay already delivered
// that number: vLLM sends a batch to subscribers before it buffers it for
// replay, but the two travel on different connections, so a replay can
// overtake the subscription's copy.
//
// On its first message Stream asks for a replay from 0, so an agent started
// next to a running engine learns what the engine still has in its replay
// buffer; anything older stays unknown to it, which costs reuse but never
// claims a block the engine does not hold.
//
// Stream is a deterministic state machine without I/O: the caller passes it
// what arrives on the subscription and on the replay socket, sends the
// replay requests it returns, and calls ReplayDone when a replay ends (its
// end marker arrives) or times out.
type Stream struct {
	started bool
	next    uint64 // the next sequence number to deliver
	held    map[uint64]Message
	// early holds numbers a replay delivered that the subscription may
	// still deliver late; the subscription is in order, so a number of its
	// own retires every earlier one.
	early map[uint64]bool
	// replaying is set while a replay is outstanding; history marks the
	// startup replay, whose missing beginning is not a loss; progress is
	// set when the outstanding replay has delivered something.
	replaying, history, progress bool
	stats                        StreamStats
}

// StreamStats counts what the stream did.
type StreamStats struct {
	Delivered, Replayed, Duplicates, ReplayRequests uint64
	// Lost counts messages neither the subscription nor a replay supplied,
	// and Restarts the times the engine's numbering went backwards.
	Lost, Restarts uint64
}

// Delivery is a message to process, in order. Lost is set when messages
// before it were lost or the engine restarted: what was known of the
// engine's cache can no longer be trusted.
type Delivery struct {
	Message
	Lost bool
}

// NewStream returns a stream that has seen nothing yet.
func NewStream() *Stream { return &Stream{held: map[uint64]Message{}, early: map[uint64]bool{}} }

// Stats returns the stream's counters.
func (s *Stream) Stats() StreamStats { return s.stats }

// Published takes a message from the subscription. It returns the messages
// now in order and, if replay is set, the sequence number to ask a replay
// from.
func (s *Stream) Published(m Message) (out []Delivery, replayFrom uint64, replay bool) {
	late := s.early[m.Seq]
	for q := range s.early {
		if q <= m.Seq {
			delete(s.early, q)
		}
	}
	switch {
	case late:
		s.stats.Duplicates++
		return nil, 0, false
	case !s.started:
		s.started = true
		if m.Seq > 0 {
			s.held[m.Seq] = m
			s.history = true
			return nil, s.request(), true
		}
	case m.Seq < s.next:
		s.stats.Restarts++
		clear(s.held)
		clear(s.early)
		s.next, s.replaying, s.history, s.progress = m.Seq, false, false, false
		out := s.deliver(m, true)
		return out, 0, false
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
	s.early[m.Seq] = true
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

func (s *Stream) request() uint64 {
	s.replaying = true
	s.stats.ReplayRequests++
	return s.next
}

// deliver delivers m as the next message.
func (s *Stream) deliver(m Message, lost bool) []Delivery {
	s.next = m.Seq + 1
	s.stats.Delivered++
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
