package swim

import (
	"testing"
	"time"
)

// TestSuspectTimerUsesMembershipAtMarkTime verifies the timer deadline is
// computed once from the alive+suspect count at the moment of marking and is
// not recomputed when membership later changes.
func TestSuspectTimerUsesMembershipAtMarkTime(t *testing.T) {
	clk := NewFakeClock()
	n := NewNode(Config{
		ID:          1,
		Clock:       clk,
		Transport:   discardTransport{},
		Incarnation: 1,
		Members: []Member{
			{ID: 2, State: StateAlive, Incarnation: 1},
			{ID: 3, State: StateAlive, Incarnation: 1},
			{ID: 4, State: StateAlive, Incarnation: 1},
			{ID: 5, State: StateAlive, Incarnation: 1},
		},
	})

	// Mark B=2 suspect at t=0 with N=5 -> window 12s -> deadline 12000ms.
	n.ingest(Update{Target: 2, State: StateSuspect, Incarnation: 1})
	if h := n.suspectTimers[2]; h == nil {
		t.Fatal("suspect timer not armed")
	}

	// Membership grows to N=9 (which would give a 16s window if recomputed).
	for id := ID(6); id <= 9; id++ {
		n.members[id] = &Member{ID: id, State: StateAlive, Incarnation: 1}
	}

	clk.Advance(12 * time.Second)
	rec, ok := n.Member(2)
	if !ok || rec.State != StateDead {
		t.Fatalf("B after 12s = %+v ok=%v, want Dead (original 12s timer)", rec, ok)
	}
}

// TestHigherIncarnationAliveCancelsSuspectTimer proves the cancellation rule.
func TestHigherIncarnationAliveCancelsSuspectTimer(t *testing.T) {
	clk := NewFakeClock()
	events := 0
	n := NewNode(Config{
		ID:          1,
		Clock:       clk,
		Transport:   discardTransport{},
		OnEvent:     func(Event) { events++ },
		Incarnation: 1,
		Members:     []Member{{ID: 2, State: StateAlive, Incarnation: 1}},
	})
	n.ingest(Update{Target: 2, State: StateSuspect, Incarnation: 1}) // N=2 -> 4s
	if n.suspectTimers[2] == nil {
		t.Fatal("suspect timer not armed")
	}
	n.ingest(Update{Target: 2, State: StateAlive, Incarnation: 2}) // cancels
	if h := n.suspectTimers[2]; h != nil {
		t.Fatal("suspect timer handle should be cleared after higher Alive")
	}
	clk.Advance(10 * time.Second)
	rec, _ := n.Member(2)
	if rec.State != StateAlive || rec.Incarnation != 2 {
		t.Fatalf("B = %+v, want Alive(2); cancelled timer must not fire", rec)
	}
}

// TestRevivalFromDeadCancelsRetentionTimer checks the 5-minute purge is disarmed
// when a genuinely newer Alive resurrects a Dead record.
func TestRevivalFromDeadCancelsRetentionTimer(t *testing.T) {
	clk := NewFakeClock()
	n := NewNode(Config{
		ID:        1,
		Clock:     clk,
		Transport: discardTransport{},
		Members:   []Member{{ID: 2, State: StateAlive, Incarnation: 1}},
	})
	// Dead(1) over Alive(1) is accepted and arms the retention timer.
	n.ingest(Update{Target: 2, State: StateDead, Incarnation: 1})
	if n.retainTimers[2] == nil {
		t.Fatal("retention timer not armed for Dead record")
	}
	// Alive(2) over Dead(1) is accepted and must cancel the purge.
	n.ingest(Update{Target: 2, State: StateAlive, Incarnation: 2})
	if h := n.retainTimers[2]; h != nil {
		t.Fatal("retention timer should be cancelled on Dead->Alive revival")
	}
	clk.Advance(6 * time.Minute)
	if _, ok := n.Member(2); !ok {
		t.Fatal("revived record must not be purged by the old retention timer")
	}
}

// TestStopCancelsTrackedTimersAtNodeLevel verifies shutdown clears the node's
// timer registry and marks the node stopped.
func TestStopCancelsTrackedTimersAtNodeLevel(t *testing.T) {
	clk := NewFakeClock()
	n := NewNode(Config{
		ID:        1,
		Clock:     clk,
		Transport: discardTransport{},
		Members:   []Member{{ID: 2, State: StateAlive, Incarnation: 1}},
	})
	n.Start()
	if len(n.tracked) == 0 {
		t.Fatal("Start should register cycle/direct timers")
	}
	n.Stop()
	if !n.stopped {
		t.Fatal("stopped flag not set")
	}
	if len(n.tracked) != 0 {
		t.Fatalf("tracked timers after Stop = %d, want 0", len(n.tracked))
	}
	if active := clk.Active(); active != 0 {
		t.Fatalf("clock still has %d active timers after Stop", active)
	}
}
