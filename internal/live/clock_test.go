package live

import (
	"testing"
	"time"
)

// Live time is anchored at a wall-clock reading but advances with the
// monotonic clock, so a step of the wall clock while running moves no
// timer and reorders nothing. A test cannot step the system clock, but it
// can check that readings advance by elapsed monotonic time and never go
// backwards.
func TestClockAdvancesWithTheMonotonicClock(t *testing.T) {
	c := NewClock()
	a := c.Now()
	start := time.Now()
	time.Sleep(20 * time.Millisecond)
	b := c.Now()
	elapsed := time.Since(start)
	if d := b.Sub(a); d < 20*time.Millisecond || d > elapsed+5*time.Millisecond {
		t.Fatalf("clock advanced %v over %v of monotonic time", d, elapsed)
	}
	if u := c.Until(b.Add(time.Second)); u <= 0 || u > time.Second {
		t.Fatalf("Until a second ahead = %v", u)
	}
	for range 1000 {
		if n := c.Now(); n < b {
			t.Fatal("the clock went backwards")
		} else {
			b = n
		}
	}
}
