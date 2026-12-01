package swim

import (
	"testing"
	"time"
)

func TestFakeClockDeadlineOrderAndTieBreak(t *testing.T) {
	c := NewFakeClock()
	var got []int
	// Register in non-deadline order to prove sorting by deadline.
	c.After(300*time.Millisecond, func() { got = append(got, 300) })
	c.After(0, func() { got = append(got, 0) })
	// Equal deadline 1000: insertion order must win (stable FIFO).
	c.After(1000*time.Millisecond, func() { got = append(got, 10000) })
	c.After(1000*time.Millisecond, func() { got = append(got, 10001) })

	c.Advance(1000 * time.Millisecond)
	want := []int{0, 300, 10000, 10001}
	if len(got) != len(want) {
		t.Fatalf("fired order %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("fired order = %v, want %v", got, want)
		}
	}
	if c.Now() != 1000*time.Millisecond {
		t.Fatalf("now = %v, want 1s", c.Now())
	}
}

func TestFakeClockCancel(t *testing.T) {
	c := NewFakeClock()
	fired := false
	h := c.After(100*time.Millisecond, func() { fired = true })
	if !h.Stop() {
		t.Fatal("Stop should report cancellation")
	}
	if h.Stop() {
		t.Fatal("second Stop should report false")
	}
	c.Advance(200 * time.Millisecond)
	if fired {
		t.Fatal("cancelled timer must not fire")
	}
	if c.Active() != 0 {
		t.Fatalf("active timers = %d, want 0", c.Active())
	}
}

func TestFakeClockTimerScheduledDuringCallback(t *testing.T) {
	c := NewFakeClock()
	var steps []int
	c.After(100*time.Millisecond, func() {
		steps = append(steps, 100)
		// A timer scheduled at the firing deadline with delay 0 must fire in
		// the same Advance window.
		c.After(0, func() { steps = append(steps, 101) })
		c.After(50*time.Millisecond, func() { steps = append(steps, 150) })
	})
	c.Advance(100 * time.Millisecond)
	// The 50ms child deadline is 150 > target 100, so it must NOT fire yet;
	// the zero-delay child at 100 must fire.
	want := []int{100, 101}
	if len(steps) != 2 || steps[0] != want[0] || steps[1] != want[1] {
		t.Fatalf("steps = %v, want %v", steps, want)
	}
	c.Advance(50 * time.Millisecond)
	if len(steps) != 3 || steps[2] != 150 {
		t.Fatalf("steps after second advance = %v, want [100 101 150]", steps)
	}
}
