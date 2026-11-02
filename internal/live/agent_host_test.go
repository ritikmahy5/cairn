package live

import (
	"context"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/sm"
)

// An agent's counters can be read between its calls without queueing
// behind the messages waiting on its loop.
func TestAgentCountersAreReadWhileItsLoopIsBusy(t *testing.T) {
	c := startCluster(t)
	c.store(t, tokens(0, 6*bs+1))
	c.waitIndexed(t, 6)
	waitAcknowledged(t, c.agent)

	// Hold the loop, as a long queue of acknowledgements would.
	busy, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	if err := c.agent.Loop().Do(context.Background(), func(sm.Time) []sm.Envelope {
		close(busy)
		<-release
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	<-busy

	read := make(chan AgentCounters, 1)
	go func() { read <- c.agent.Counters() }()
	select {
	case got := <-read:
		if got.Stats.Mutations != 6 || got.Pending != 0 || got.Unacked != 0 {
			t.Fatalf("read %d mutations, %d pending, %d unacknowledged while the loop was busy; want 6, 0, 0",
				got.Stats.Mutations, got.Pending, got.Unacked)
		}
	case <-time.After(time.Second):
		t.Fatal("reading the counters waited for the busy loop")
	}
}

// A load generator samples every agent once a second. In a process with
// many busy agents, waiting for each one in turn, even for a call in
// progress, can hold a sample for longer than the interval, so the
// sampled counters must be readable while a call holds the agent.
func TestAgentLoadIsReadWhileACallHoldsTheAgent(t *testing.T) {
	c := startCluster(t)
	c.store(t, tokens(0, 6*bs+1))
	c.waitIndexed(t, 6)
	waitAcknowledged(t, c.agent)

	c.agent.mu.Lock() // as a call in progress does
	defer c.agent.mu.Unlock()
	read := make(chan LoadCounters, 1)
	go func() { read <- c.agent.Load() }()
	select {
	case got := <-read:
		if want := (LoadCounters{Offered: 6}); got != want {
			t.Fatalf("read %+v while a call held the agent; want %+v", got, want)
		}
	case <-time.After(time.Second):
		t.Fatal("reading the load counters waited for the call in progress")
	}
}

func waitAcknowledged(t *testing.T, h *AgentHost) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if got := h.Counters(); got.Pending+got.Unacked == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the agent's six mutations were never acknowledged")
		}
	}
}
