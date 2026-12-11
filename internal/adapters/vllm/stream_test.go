package vllm

import (
	"slices"
	"testing"

	"pgregory.net/rapid"
)

func msg(seq uint64) Message { return Message{Seq: seq, Payload: []byte{byte(seq)}} }

func seqs(ds []Delivery) (out []uint64, lost []uint64) {
	for _, d := range ds {
		out = append(out, d.Seq)
		if d.Lost {
			lost = append(lost, d.Seq)
		}
	}
	return out, lost
}

func TestStreamDeliversInOrderFromZero(t *testing.T) {
	s := NewStream()
	var got []uint64
	for i := range uint64(4) {
		out, _, replay := s.Published(msg(i))
		if replay {
			t.Fatalf("replay requested at %d", i)
		}
		d, _ := seqs(out)
		got = append(got, d...)
	}
	if !slices.Equal(got, []uint64{0, 1, 2, 3}) {
		t.Fatalf("delivered %v", got)
	}
}

func TestStreamCatchesUpOnTheEnginesHistoryAtStart(t *testing.T) {
	for name, c := range map[string]struct {
		buffered []uint64 // what the engine still has, from 0 on
		want     []uint64
	}{
		"whole history":  {[]uint64{0, 1, 2, 3, 4}, []uint64{0, 1, 2, 3, 4, 5}},
		"history cut":    {[]uint64{3, 4}, []uint64{3, 4, 5}},
		"no history":     {nil, []uint64{5}},
		"replay reaches": {[]uint64{2, 3, 4, 5, 6}, []uint64{2, 3, 4, 5, 6}},
	} {
		s := NewStream()
		out, from, replay := s.Published(msg(5))
		if len(out) != 0 || !replay || from != 0 {
			t.Fatalf("%s: first message: out %v, replay %v from %d", name, out, replay, from)
		}
		var got, lost []uint64
		for _, q := range c.buffered {
			d, l := seqs(s.Replayed(msg(q)))
			got, lost = append(got, d...), append(lost, l...)
		}
		out, _, again := s.ReplayDone()
		d, l := seqs(out)
		got, lost = append(got, d...), append(lost, l...)
		if !slices.Equal(got, c.want) || len(lost) != 0 || again || s.Stats().Lost != 0 {
			t.Fatalf("%s: delivered %v lost %v again %v stats %+v, want %v and nothing lost", name, got, lost, again, s.Stats(), c.want)
		}
	}
}

func TestStreamReplaysAGapAndMarksWhatNoReplayHas(t *testing.T) {
	s := NewStream()
	s.Published(msg(0))
	s.Published(msg(1))
	out, from, replay := s.Published(msg(10))
	if len(out) != 0 || !replay || from != 2 {
		t.Fatalf("gap: out %v replay %v from %d", out, replay, from)
	}
	// The engine's buffer starts at 5: 2-4 are gone.
	var got, lost []uint64
	for q := uint64(5); q < 10; q++ {
		d, l := seqs(s.Replayed(msg(q)))
		got, lost = append(got, d...), append(lost, l...)
	}
	if !slices.Equal(got, []uint64{5, 6, 7, 8, 9, 10}) || !slices.Equal(lost, []uint64{5}) || s.Stats().Lost != 3 {
		t.Fatalf("delivered %v lost-marked %v stats %+v", got, lost, s.Stats())
	}
	if out, _, again := s.ReplayDone(); len(out) != 0 || again {
		t.Fatalf("after the replay: %v, again %v", out, again)
	}
}

func TestStreamDeclaresAHoleLostOnlyWhenAReplayBringsNothing(t *testing.T) {
	s := NewStream()
	s.Published(msg(0))
	_, from, _ := s.Published(msg(3))
	if from != 1 {
		t.Fatalf("replay from %d", from)
	}
	s.Replayed(msg(1))                 // 1 arrives; the replay was cut before 2
	s.Published(msg(5))                // and 4 was dropped while it ran
	out, from, again := s.ReplayDone() // progress was made: ask again
	if len(out) != 0 || !again || from != 2 {
		t.Fatalf("after a replay that made progress: out %v again %v from %d", out, again, from)
	}
	d, _ := seqs(s.Replayed(msg(2)))
	if !slices.Equal(d, []uint64{2, 3}) {
		t.Fatalf("second replay delivered %v", d)
	}
	out, from, again = s.ReplayDone() // progress again: ask for 4
	if !again || from != 4 || len(out) != 0 {
		t.Fatalf("out %v again %v from %d", out, again, from)
	}
	out, _, again = s.ReplayDone() // nothing came: 4 is lost
	d, l := seqs(out)
	if !slices.Equal(d, []uint64{5}) || !slices.Equal(l, []uint64{5}) || again || s.Stats().Lost != 1 {
		t.Fatalf("delivered %v lost %v again %v stats %+v", d, l, again, s.Stats())
	}
}

func TestStreamTreatsANumberGoingBackAsARestart(t *testing.T) {
	s := NewStream()
	for i := range uint64(3) {
		s.Published(msg(i))
	}
	out, _, replay := s.Published(msg(0))
	d, l := seqs(out)
	if !slices.Equal(d, []uint64{0}) || !slices.Equal(l, []uint64{0}) || replay || s.Stats().Restarts != 1 {
		t.Fatalf("restart: delivered %v lost %v replay %v stats %+v", d, l, replay, s.Stats())
	}
	if out, _, _ := s.Published(msg(1)); len(out) != 1 || out[0].Seq != 1 || out[0].Lost {
		t.Fatalf("after the restart: %+v", out)
	}
	// A replayed message the stream already has is ignored.
	if out := s.Replayed(msg(1)); len(out) != 0 {
		t.Fatalf("duplicate delivered: %+v", out)
	}
}

// An engine publishes in order; the subscription drops messages; the engine
// keeps the last few for replay, and replays answer at once. Whatever the
// drops, deliveries are in increasing order, a delivery not marked lost
// follows its predecessor directly, and every message the subscription or a
// replay supplied is delivered.
func TestStreamPropertyOrderAndCompleteness(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.Uint64Range(1, 60).Draw(t, "messages")
		buffer := rapid.IntRange(1, 20).Draw(t, "buffer")
		start := rapid.Uint64Range(0, n-1).Draw(t, "first seen")
		s := NewStream()
		var got []Delivery
		var supplied []uint64
		replayFrom := func(published, from uint64) {
			for {
				lo := uint64(0)
				if published > uint64(buffer) {
					lo = published - uint64(buffer)
				}
				for q := max(from, lo); q < published; q++ {
					got = append(got, s.Replayed(msg(q))...)
				}
				out, next, again := s.ReplayDone()
				got = append(got, out...)
				if !again {
					return
				}
				from = next
			}
		}
		for q := start; q < n; q++ {
			if q != start && rapid.IntRange(0, 99).Draw(t, "drop") < 30 {
				continue
			}
			supplied = append(supplied, q)
			out, from, replay := s.Published(msg(q))
			got = append(got, out...)
			if replay {
				replayFrom(q+1, from)
			}
		}
		for i, d := range got {
			if i > 0 && d.Seq <= got[i-1].Seq {
				t.Fatalf("delivery %d: seq %d after %d", i, d.Seq, got[i-1].Seq)
			}
			if i > 0 && !d.Lost && d.Seq != got[i-1].Seq+1 {
				t.Fatalf("delivery %d: seq %d after %d without being marked lost", i, d.Seq, got[i-1].Seq)
			}
		}
		delivered := map[uint64]bool{}
		for _, d := range got {
			delivered[d.Seq] = true
		}
		for _, q := range supplied {
			if !delivered[q] {
				t.Fatalf("message %d arrived but was never delivered", q)
			}
		}
		if len(s.held) != 0 {
			t.Fatalf("%d messages still held after every replay ended", len(s.held))
		}
		st := s.Stats()
		if buffer >= int(n) && st.Lost != 0 {
			t.Fatalf("%d lost although the replay buffer holds the whole stream", st.Lost)
		}
		if st.Delivered != uint64(len(got)) || len(got) > 0 && got[len(got)-1].Seq+1 != s.next {
			t.Fatalf("stats %+v, %d delivered, next %d", st, len(got), s.next)
		}
	})
}

// A replay can deliver a batch before the subscription's copy of it
// arrives; the late copy is a duplicate, not an engine restart.
func TestStreamIgnoresTheSubscriptionsLateCopyOfAReplayedBatch(t *testing.T) {
	s := NewStream()
	s.Published(msg(0))
	s.Published(msg(3)) // 1 and 2 missed; replay from 1
	for q := uint64(1); q <= 5; q++ {
		s.Replayed(msg(q)) // the replay reaches 5, ahead of the subscription (and repeats 3)
	}
	s.ReplayDone()
	for _, q := range []uint64{4, 5} {
		if out, _, _ := s.Published(msg(q)); len(out) != 0 {
			t.Fatalf("late copy of %d delivered: %+v", q, out)
		}
	}
	out, _, _ := s.Published(msg(6))
	if len(out) != 1 || out[0].Seq != 6 || out[0].Lost || s.Stats().Restarts != 0 || s.Stats().Duplicates != 3 {
		t.Fatalf("after the late copies: %+v stats %+v", out, s.Stats())
	}
	// A number going back that no replay delivered is still a restart: the
	// new engine's history is asked for from 0, and what comes first after
	// it is marked as following a loss.
	if out, from, replay := s.Published(msg(1)); len(out) != 0 || !replay || from != 0 || s.Stats().Restarts != 1 {
		t.Fatalf("restart: %+v, replay %v from %d, stats %+v", out, replay, from, s.Stats())
	}
	if out, _, _ := s.ReplayDone(); len(out) != 1 || out[0].Seq != 1 || !out[0].Lost {
		t.Fatalf("after the restart's replay: %+v", out)
	}
}

// After a startup replay the engine goes quiet and restarts: its batches
// reuse the numbers the replay delivered, but not their payloads, so they
// are the new engine's, not late copies.
func TestStreamTellsARestartedEnginesBatchesFromLateCopies(t *testing.T) {
	s := NewStream()
	s.Published(msg(5))
	for q := uint64(0); q < 5; q++ {
		s.Replayed(msg(q))
	}
	s.ReplayDone()
	restarted := func(seq uint64) Message { return Message{Seq: seq, Payload: []byte{byte(seq), 0xee}} }
	out, _, _ := s.Published(restarted(0))
	if len(out) != 1 || out[0].Seq != 0 || !out[0].Lost || s.Stats().Restarts != 1 {
		t.Fatalf("restarted engine's batch 0: %+v stats %+v", out, s.Stats())
	}
	if out, _, _ := s.Published(restarted(1)); len(out) != 1 || out[0].Lost {
		t.Fatalf("restarted engine's batch 1: %+v", out)
	}
}

// The first connection asks for the engine's history at once. Waiting for
// the first live message would leave what an idle engine cached before the
// subscription connected unknown until the engine published again.
func TestStreamFirstConnectionAsksForTheEnginesHistory(t *testing.T) {
	for name, c := range map[string]struct {
		buffered []uint64 // what the engine's replay buffer holds
		want     []uint64 // delivered by the replay and the next live message
	}{
		"engine published before":  {[]uint64{0, 1}, []uint64{0, 1, 2}},
		"engine published nothing": {nil, []uint64{0}},
	} {
		s := NewStream()
		from, ok := s.PendingReplay()
		if !ok || from != 0 {
			t.Fatalf("%s: first connection: pending replay %v from %d, want a replay from 0", name, ok, from)
		}
		if _, ok := s.PendingReplay(); ok {
			t.Fatalf("%s: the pending replay was asked for twice", name)
		}
		var got []Delivery
		for _, q := range c.buffered {
			got = append(got, s.Replayed(msg(q))...)
		}
		out, _, again := s.ReplayDone()
		got = append(got, out...)
		out, _, replay := s.Published(msg(uint64(len(c.buffered))))
		got = append(got, out...)
		if d, l := seqs(got); !slices.Equal(d, c.want) || len(l) != 0 || again || replay {
			t.Fatalf("%s: delivered %v lost %v, replay again %v / %v; want %v and nothing lost", name, d, l, again, replay, c.want)
		}
		if st := s.Stats(); st.Lost != 0 || st.Reconnects != 0 || st.ReplayRequests != 1 {
			t.Fatalf("%s: stats %+v", name, st)
		}
	}
}

// A stream that a live message started has asked for the history itself; a
// connection start after that, without a reconnect, asks for nothing more.
func TestStreamStartedByALiveMessageHasNoPendingReplay(t *testing.T) {
	s := NewStream()
	if out, _, replay := s.Published(msg(0)); len(out) != 1 || replay {
		t.Fatalf("first live message: %+v replay %v", out, replay)
	}
	if from, ok := s.PendingReplay(); ok {
		t.Fatalf("pending replay from %d after the stream started", from)
	}
}

// A reconnect starts over: the caller gets a Lost marker at once, and the
// next connection asks for the engine's history from 0.
func TestStreamStartsOverAfterAReconnect(t *testing.T) {
	s := NewStream()
	for q := uint64(0); q < 4; q++ {
		s.Published(msg(q))
	}
	if m := s.Reset(); !m.Lost || m.Payload != nil {
		t.Fatalf("reset marker %+v", m)
	}
	from, ok := s.PendingReplay()
	if !ok || from != 0 {
		t.Fatalf("pending replay %v from %d", ok, from)
	}
	if _, ok := s.PendingReplay(); ok {
		t.Fatal("the pending replay was asked for twice")
	}
	got := s.Replayed(msg(0))
	got = append(got, s.Replayed(msg(1))...)
	d, _, _ := s.ReplayDone()
	got = append(got, d...)
	if len(got) != 2 || got[0].Seq != 0 || got[0].Lost || got[1].Lost || s.Stats().Reconnects != 1 {
		t.Fatalf("after the reconnect's replay: %+v stats %+v", got, s.Stats())
	}
	if out, _, _ := s.Published(msg(2)); len(out) != 1 || out[0].Lost {
		t.Fatalf("next live message: %+v", out)
	}
}
