package des

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/ritikmahy5/cairn/internal/sm"
)

func TestEventsRunInTimeThenInsertionOrder(t *testing.T) {
	s := NewScheduler()
	var ran []string
	for i, at := range []sm.Time{5, 1, 3, 1, 5, 0} {
		label := fmt.Sprintf("e%d@%d", i, at)
		s.At(at, label, func(now sm.Time) {
			if now != at || s.Now() != at {
				t.Errorf("%s ran with now=%v, Now()=%v", label, now, s.Now())
			}
			ran = append(ran, label)
		})
	}
	for s.Step() {
	}
	want := []string{"e5@0", "e1@1", "e3@1", "e2@3", "e0@5", "e4@5"}
	if !slices.Equal(ran, want) {
		t.Fatalf("order %v, want %v", ran, want)
	}
	if s.Executed() != 6 || s.Pending() != 0 {
		t.Fatalf("executed %d pending %d, want 6 and 0", s.Executed(), s.Pending())
	}
}

// An event scheduled for the current instant runs after every event that was
// already queued for that instant.
func TestEventScheduledForNowRunsAfterQueuedPeers(t *testing.T) {
	s := NewScheduler()
	var ran []string
	s.At(1, "first", func(now sm.Time) {
		ran = append(ran, "first")
		s.At(now, "same-instant", func(sm.Time) { ran = append(ran, "same-instant") })
		s.After(time.Nanosecond, "later", func(sm.Time) { ran = append(ran, "later") })
	})
	s.At(1, "second", func(sm.Time) { ran = append(ran, "second") })
	for s.Step() {
	}
	want := []string{"first", "second", "same-instant", "later"}
	if !slices.Equal(ran, want) {
		t.Fatalf("order %v, want %v", ran, want)
	}
}

func TestSchedulingInThePastPanics(t *testing.T) {
	s := NewScheduler()
	s.At(10, "advance", func(sm.Time) {})
	s.Step()
	for name, f := range map[string]func(){
		"At":       func() { s.At(9, "past", func(sm.Time) {}) },
		"After":    func() { s.After(-time.Nanosecond, "past", func(sm.Time) {}) },
		"RunUntil": func() { s.RunUntil(9) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s into the past did not panic", name)
				}
			}()
			f()
		}()
	}
}

func TestRunUntilStopsAtEndAndAdvancesClock(t *testing.T) {
	s := NewScheduler()
	var ran []sm.Time
	for _, at := range []sm.Time{1, 5, 10, 11} {
		s.At(at, "e", func(now sm.Time) { ran = append(ran, now) })
	}
	s.RunUntil(10)
	if !slices.Equal(ran, []sm.Time{1, 5, 10}) || s.Now() != 10 || s.Pending() != 1 {
		t.Fatalf("ran %v, now %v, pending %d; want [1 5 10], 10, 1", ran, s.Now(), s.Pending())
	}
	s.RunUntil(20)
	if s.Now() != 20 || s.Pending() != 0 || len(ran) != 4 {
		t.Fatalf("second RunUntil: now %v, pending %d, ran %v", s.Now(), s.Pending(), ran)
	}
}

func TestLogHashReflectsTimesAndLabels(t *testing.T) {
	run := func(times []sm.Time, labels []string) [32]byte {
		s := NewScheduler()
		for i := range times {
			s.At(times[i], labels[i], func(sm.Time) {})
		}
		for s.Step() {
		}
		return s.LogHash()
	}
	base := run([]sm.Time{1, 2}, []string{"a", "b"})
	if base != run([]sm.Time{1, 2}, []string{"a", "b"}) {
		t.Fatal("identical runs produced different hashes")
	}
	if base == run([]sm.Time{1, 3}, []string{"a", "b"}) {
		t.Fatal("a different event time did not change the hash")
	}
	if base == run([]sm.Time{1, 2}, []string{"a", "c"}) {
		t.Fatal("a different label did not change the hash")
	}
	// Length-prefixed labels: ("ab", "c") must not log like ("a", "bc").
	if run([]sm.Time{1, 1}, []string{"ab", "c"}) == run([]sm.Time{1, 1}, []string{"a", "bc"}) {
		t.Fatal("label boundaries are ambiguous in the log")
	}
}
