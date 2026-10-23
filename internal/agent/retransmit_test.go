package agent

import (
	"slices"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/shardmap"
	"github.com/ritikmahy5/cairn/internal/sm"
)

// oneReplica is testConfig with a single replica and one mutation per
// batch, so every engine event is one batch.
func oneReplica() Config {
	cfg := testConfig()
	cfg.Map = shardmap.Single(1, "r0")
	cfg.MaxBatch, cfg.BatchDelay, cfg.ReplayBuffer = 1, 0, 64
	cfg.RetransmitAfter, cfg.RetransmitMax = 20*time.Millisecond, 200*time.Millisecond
	return cfg
}

// sentTo returns the first sequence numbers of the batches in out
// addressed to replica r.
func sentTo(out []sm.Envelope, r sm.NodeID) []uint64 {
	var seqs []uint64
	for _, e := range out {
		if b, ok := e.Msg.(*sm.MutationBatch); ok && e.To == r {
			seqs = append(seqs, b.FirstSeq)
		}
	}
	return seqs
}

// A replica that is busy, not lost, acknowledges late and in bursts. Once
// the agent has measured that delay it must stop resending: resent
// batches only lengthen the queue that made the acknowledgements late.
func TestLateButSteadyAcksAreNotRetransmitted(t *testing.T) {
	a := announced(oneReplica())
	const step, delay, burst = 10, 150, 100 // ms
	sentAt := []sm.Time{}                   // sentAt[i] is when batch i+1 was sent
	var late uint64
	for now := sm.Time(0); now < 3000*ms; now += step * ms {
		if now%(burst*ms) == 0 {
			// Acknowledge everything sent at least `delay` ago.
			n := 0
			for n < len(sentAt) && sentAt[n] <= now-delay*ms {
				n++
			}
			a.Handle(now, "r0", ack(0, uint64(n)))
		}
		before := a.Stats().Retransmits
		a.Tick(now)
		if now >= 1000*ms {
			late += a.Stats().Retransmits - before
		}
		i := uint64(len(sentAt))
		a.OnEngineEvent(now, stored([]uint64{100 + i}, 0, false, tokens(int(i)*4, 4)))
		sentAt = append(sentAt, now)
	}
	if late != 0 {
		t.Fatalf("%d batches retransmitted in the last 2 s to a replica acknowledging every %d ms, %d ms late (stats %+v)",
			late, burst, delay, a.Stats())
	}
}

// A replica that has gone silent gets one probe per timeout, the newest
// batch, and the timeout doubles up to RetransmitMax. A replica missing
// earlier batches answers the probe with a replay request (see the replay
// test), so nothing more needs resending blind.
func TestSilenceIsProbedWithBackoff(t *testing.T) {
	a := announced(oneReplica())
	for i := range uint64(4) {
		a.OnEngineEvent(0, stored([]uint64{10 + i}, 0, false, tokens(int(i)*4, 4)))
	}
	var at []sm.Time
	for range 7 {
		next, ok := a.NextTick()
		if !ok {
			t.Fatal("no retransmission scheduled for an unacknowledged stream")
		}
		out := a.Tick(next)
		if got := sentTo(out, "r0"); !slices.Equal(got, []uint64{4}) {
			t.Fatalf("at %v sent %v to the silent replica, want one probe of the newest batch (4)", next, got)
		}
		at = append(at, next)
	}
	want := []sm.Time{20 * ms, 60 * ms, 140 * ms, 300 * ms, 500 * ms, 700 * ms, 900 * ms}
	if !slices.Equal(at, want) {
		t.Fatalf("probes at %v, want %v (20 ms doubling to the 200 ms cap)", at, want)
	}
	if a.Stats().Retransmits != 7 {
		t.Fatalf("stats %+v, want 7 retransmits", a.Stats())
	}
}

// Acknowledgements of resent batches say nothing about the delay (which
// copy was acknowledged?), so the backed-off timeout stays until a batch
// sent once is acknowledged; then it follows the measured delay again.
func TestBackoffEndsWithAFreshMeasurement(t *testing.T) {
	a := announced(oneReplica())
	a.OnEngineEvent(0, stored([]uint64{10}, 0, false, tokens(0, 4)))
	for range 4 { // probes at 20, 60, 140, 300 ms; the timeout is now 200 ms
		next, _ := a.NextTick()
		a.Tick(next)
	}
	a.Handle(310*ms, "r0", ack(0, 1)) // batch 1 was resent: no measurement
	a.OnEngineEvent(310*ms, stored([]uint64{11}, 10, true, tokens(4, 4)))
	if next, ok := a.NextTick(); !ok || next != 510*ms {
		t.Fatalf("NextTick %v %v, want 510ms (backed-off 200 ms timeout kept)", next, ok)
	}
	a.Handle(315*ms, "r0", ack(0, 2)) // batch 2 was sent once, 5 ms ago
	a.OnEngineEvent(320*ms, stored([]uint64{12}, 11, true, tokens(8, 4)))
	if next, ok := a.NextTick(); !ok || next != 340*ms {
		t.Fatalf("NextTick %v %v, want 340ms (a 5 ms delay puts the timeout at its 20 ms floor)", next, ok)
	}
}

func TestRetransmitMaxBelowTheFloorIsRejected(t *testing.T) {
	cfg := oneReplica()
	cfg.RetransmitMax = cfg.RetransmitAfter / 2
	if err := cfg.Validate(); err == nil {
		t.Fatal("a maximum retransmission timeout below the minimum was accepted")
	}
}
