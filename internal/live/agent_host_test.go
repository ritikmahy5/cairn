package live

import (
	"context"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/sm"
)

// A load generator samples every agent once a second; an agent whose loop
// has a long queue must still answer at once, or the sample stalls and is
// stamped with a time long before its counters were read.
func TestAgentCountersAreReadWhileItsLoopIsBusy(t *testing.T) {
	c := startCluster(t)
	c.store(t, tokens(0, 6*bs+1))
	c.waitIndexed(t, 6)
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if got := c.agent.Counters(); got.Pending+got.Unacked == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the agent's six mutations were never acknowledged")
		}
	}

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
