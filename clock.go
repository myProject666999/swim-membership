package swim

import (
	"container/heap"
	"time"
)

// Timer is a cancellable scheduled callback.
type Timer interface {
	// Stop cancels the timer. It reports whether the timer was cancelled before
	// it fired. Stop is idempotent.
	Stop() bool
}

// Clock is the time source used by a Node. The library never calls
// time.Now/sleep directly; tests inject a *FakeClock so every deadline is
// driven deterministically. A production driver may supply a clock backed by
// time.AfterFunc as long as it serializes callbacks onto the Node's event
// loop.
type Clock interface {
	// Now returns the current clock time on the same duration axis used by
	// After. For FakeClock this is the virtual elapsed time since construction.
	Now() time.Duration
	// After schedules fn to run after d. Timers with equal deadlines fire in
	// insertion order (stable FIFO tie-break).
	After(d time.Duration, fn func()) Timer
}

// fakeTimerEntry is a heap entry ordered by deadline then insertion sequence.
type fakeTimerEntry struct {
	deadline  time.Duration
	seq       uint64
	fn        func()
	cancelled bool
	index     int
}

func (e *fakeTimerEntry) Stop() bool {
	if e.cancelled {
		return false
	}
	e.cancelled = true
	return true
}

type timerHeap []*fakeTimerEntry

func (h timerHeap) Len() int { return len(h) }
func (h timerHeap) Less(i, j int) bool {
	if h[i].deadline != h[j].deadline {
		return h[i].deadline < h[j].deadline
	}
	return h[i].seq < h[j].seq
}
func (h timerHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *timerHeap) Push(x any) {
	e := x.(*fakeTimerEntry)
	e.index = len(*h)
	*h = append(*h, e)
}
func (h *timerHeap) Pop() any {
	old := *h
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	e.index = -1
	*h = old[:n-1]
	return e
}

// FakeClock is a manual virtual clock. Advance moves time forward and fires
// every timer whose deadline is reached, in deadline order (and insertion
// order for equal deadlines). While a timer callback runs, Now reports that
// timer's deadline, so callbacks observe the event time at which they fire.
//
// FakeClock is intended for single-goroutine simulation drivers; it needs no
// locking because the Node and the test driver share one driving goroutine.
type FakeClock struct {
	now  time.Duration
	seq  uint64
	heap timerHeap
}

// NewFakeClock creates a clock at virtual time zero.
func NewFakeClock() *FakeClock {
	c := &FakeClock{}
	heap.Init(&c.heap)
	return c
}

// Now returns the current virtual time.
func (c *FakeClock) Now() time.Duration { return c.now }

// After schedules fn at now+d.
func (c *FakeClock) After(d time.Duration, fn func()) Timer {
	c.seq++
	e := &fakeTimerEntry{
		deadline: c.now + d,
		seq:      c.seq,
		fn:       fn,
	}
	heap.Push(&c.heap, e)
	return e
}

// At schedules fn at the absolute virtual time t.
func (c *FakeClock) At(t time.Duration, fn func()) Timer {
	if t < c.now {
		t = c.now
	}
	return c.After(t-c.now, fn)
}

// Advance advances virtual time by d and fires all due timers. Timers
// scheduled by callbacks at deadlines within the advanced window are also
// fired.
func (c *FakeClock) Advance(d time.Duration) {
	if d < 0 {
		d = 0
	}
	target := c.now + d
	for c.heap.Len() > 0 {
		e := c.heap[0]
		if e.deadline > target {
			break
		}
		heap.Pop(&c.heap)
		if e.cancelled {
			continue
		}
		// Report the firing deadline as the current time so protocol code and
		// link rules observe the exact event timestamp.
		c.now = e.deadline
		e.fn()
	}
	c.now = target
}

// Active returns the number of scheduled timers that have not been cancelled
// or fired. Useful for leak assertions after Node.Stop.
func (c *FakeClock) Active() int {
	n := 0
	for _, e := range c.heap {
		if !e.cancelled {
			n++
		}
	}
	return n
}
