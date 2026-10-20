package sm

import (
	"testing"
	"time"
)

func TestTimeArithmetic(t *testing.T) {
	start := Time(1_000)
	later := start.Add(1500 * time.Microsecond)
	if got, want := later, Time(1_501_000); got != want {
		t.Fatalf("Add: got %d, want %d", got, want)
	}
	if got, want := later.Sub(start), 1500*time.Microsecond; got != want {
		t.Fatalf("Sub: got %v, want %v", got, want)
	}
	if got, want := start.Sub(later), -1500*time.Microsecond; got != want {
		t.Fatalf("Sub (negative): got %v, want %v", got, want)
	}
}

func TestTimeString(t *testing.T) {
	if got, want := Time(1_500_000).String(), "1.5ms"; got != want {
		t.Fatalf("String: got %q, want %q", got, want)
	}
}
