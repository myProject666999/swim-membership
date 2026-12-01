package swim_test

import (
	"sync"
	"testing"
	"time"

	"swim-membership"
)

// nopNet is a minimal Transport for unit-level Node tests that do not need a
// routed network.
type nopTransport struct{}

func (nopTransport) Send(*swim.Message) error { return nil }

// singleNode builds one node with a fake clock and a spy-able in-memory network
// (peers are not bound, so outgoing probes are observed via spy).
func singleNode(t *testing.T, id swim.ID, members []swim.Member, inc uint64) (*swim.Node, *swim.FakeClock, *spyTransport, *recorder) {
	t.Helper()
	clk := swim.NewFakeClock()
	net := swim.NewMemoryNetwork(clk)
	spy := &spyTransport{inner: net}
	rec := &recorder{clk: clk}
	n := swim.NewNode(swim.Config{
		ID:          id,
		Clock:       clk,
		Transport:   spy,
		OnEvent:     rec.sink(),
		Incarnation: inc,
		Members:     members,
	})
	return n, clk, spy, rec
}

func aliveMsg(from, to swim.ID, seq uint64, u swim.Update) *swim.Message {
	return &swim.Message{Type: swim.MsgProbe, From: from, To: to, Seq: seq, Updates: []swim.Update{u}}
}

// TestBoundaryAck999And1000 pins the end-of-cycle ordering: a confirmation at
// 999ms keeps the target alive; one at exactly 1000ms is processed after the
// cycle-end judgment and must not revive the target (an ack carries no
// incarnation). A late-ish ack at 350ms (after the 300ms direct timeout) is
// still valid before the cycle end.
func TestBoundaryAck999And1000(t *testing.T) {
	t.Run("ack at 999 keeps alive", func(t *testing.T) {
		n, clk, spy, rec := singleNode(t, 1, []swim.Member{{ID: 2, State: swim.StateAlive, Incarnation: 1}}, 1)
		n.Start()
		if len(spy.sent) != 1 {
			t.Fatalf("expected one probe, got %d", len(spy.sent))
		}
		probeSeq := spy.sent[0].Seq
		ack := &swim.Message{Type: swim.MsgAck, From: 2, To: 1, Seq: probeSeq}
		clk.At(999*time.Millisecond, func() { n.Receive(ack) })
		clk.Advance(1000 * time.Millisecond)

		if evs := rec.forMember(2); len(evs) != 0 {
			t.Fatalf("ack@999 must not produce membership events, got %+v", evs)
		}
		got, ok := n.Member(2)
		if !ok || got.State != swim.StateAlive || got.Incarnation != 1 {
			t.Fatalf("B = %+v ok=%v, want Alive(1)", got, ok)
		}
	})

	t.Run("ack at 350 after direct timeout still valid", func(t *testing.T) {
		n, clk, spy, rec := singleNode(t, 1, []swim.Member{{ID: 2, State: swim.StateAlive, Incarnation: 1}}, 1)
		n.Start()
		probeSeq := spy.sent[0].Seq
		ack := &swim.Message{Type: swim.MsgAck, From: 2, To: 1, Seq: probeSeq}
		clk.At(350*time.Millisecond, func() { n.Receive(ack) })
		clk.Advance(1000 * time.Millisecond)
		if evs := rec.forMember(2); len(evs) != 0 {
			t.Fatalf("ack@350 must confirm before cycle end, got %+v", evs)
		}
		if got, _ := n.Member(2); got.State != swim.StateAlive {
			t.Fatalf("B state = %s, want alive", got.State)
		}
	})

	t.Run("ack at 1000 is too late; judgment first", func(t *testing.T) {
		n, clk, spy, rec := singleNode(t, 1, []swim.Member{{ID: 2, State: swim.StateAlive, Incarnation: 1}}, 1)
		n.Start()
		probeSeq := spy.sent[0].Seq
		ack := &swim.Message{Type: swim.MsgAck, From: 2, To: 1, Seq: probeSeq}
		// Scheduled after Start, so the cycle-end timer (registered inside
		// Start) has the earlier insertion sequence and fires first at 1000.
		clk.At(1000*time.Millisecond, func() { n.Receive(ack) })
		clk.Advance(1000 * time.Millisecond)

		evs := rec.forMember(2)
		if len(evs) != 1 {
			t.Fatalf("expected exactly one Suspect event at 1000, got %+v", evs)
		}
		if evs[0].State != swim.StateSuspect || evs[0].Incarnation != 1 || evs[0].at != 1000*time.Millisecond {
			t.Fatalf("unexpected event %+v", evs[0])
		}
		if got, _ := n.Member(2); got.State != swim.StateSuspect {
			t.Fatalf("late ack must not revive B; state=%s", got.State)
		}

		// N=2 suspicion window is 4s from the 1000ms mark -> Dead at 5000ms.
		clk.Advance(4 * time.Second)
		evs = rec.forMember(2)
		if len(evs) != 2 || evs[1].State != swim.StateDead || evs[1].at != 5000*time.Millisecond {
			t.Fatalf("expected Dead@5000 as second event, got %+v", evs)
		}
	})
}

// TestOneWayLossIndirectConfirms: A->B is a one-way loss while B->A and all
// other links are healthy. A's direct probe is lost; C, D, E relay indirect
// probes; B acks the helpers and the confirmation is relayed back to A. B must
// never be suspected.
func TestOneWayLossIndirectConfirms(t *testing.T) {
	c := newCluster(t, 5)
	c.net.SetLoss(1, 2, true) // A -> B directed drop only
	c.startAll()
	c.advance(2 * time.Second)

	evs := c.eventsFrom(1, 2)
	if len(evs) != 0 {
		t.Fatalf("B must not produce events on A under one-way loss, got %+v", evs)
	}
	b, ok := c.node(1).Member(2)
	if !ok || b.State != swim.StateAlive || b.Incarnation != 1 {
		t.Fatalf("A's view of B = %+v ok=%v, want Alive(1)", b, ok)
	}

	var indirectReq, indirectAck int
	for _, m := range c.net.Sent() {
		if m.Type == swim.MsgIndirectProbe && m.From == 1 && m.Target == 2 {
			indirectReq++
			if m.To != 3 && m.To != 4 && m.To != 5 {
				t.Errorf("indirect helper for A->B = %d, want C/D/E (3/4/5)", m.To)
			}
		}
		if m.Type == swim.MsgIndirectAck && m.To == 1 && m.Target == 2 {
			indirectAck++
		}
	}
	if indirectReq < 3 {
		t.Errorf("expected indirect requests to C,D,E, saw %d", indirectReq)
	}
	if indirectAck < 1 {
		t.Errorf("expected relayed indirect ack back to A, saw %d", indirectAck)
	}
	c.assertPiggybackBound()
	c.assertLogsDontLeakMetadata()
}

// TestFullIsolationTimeline: B is unreachable from every node. A marks B
// suspect at 1000ms and declares it dead at 13000ms (N=5 -> 4*ceil(log2 5)*1s
// = 12s window).
func TestFullIsolationTimeline(t *testing.T) {
	c := newCluster(t, 5)
	c.net.SetDropFunc(func(from, to swim.ID, _ *swim.Message) bool {
		return from == 2 || to == 2 // B fully isolated
	})
	c.startAll()
	c.advance(13 * time.Second)

	evs := c.eventsFrom(1, 2)
	if len(evs) != 2 {
		t.Fatalf("A->B event sequence = %+v, want [Suspect@1000(1), Dead@13000(1)]", evs)
	}
	if evs[0].State != swim.StateSuspect || evs[0].Incarnation != 1 || evs[0].at != 1000*time.Millisecond {
		t.Errorf("first event = %+v, want Suspect(1)@1000", evs[0])
	}
	if evs[1].State != swim.StateDead || evs[1].Incarnation != 1 || evs[1].at != 13000*time.Millisecond {
		t.Errorf("second event = %+v, want Dead(1)@13000", evs[1])
	}
	b, ok := c.node(1).Member(2)
	if !ok || b.State != swim.StateDead || b.Incarnation != 1 {
		t.Fatalf("A's view of B = %+v ok=%v, want Dead(1)", b, ok)
	}
	c.assertPiggybackBound()
	c.assertLogsDontLeakMetadata()
}

// TestRecoveryViaRebuttalBeforeFailure is the headline scenario: B is isolated
// until 11000ms, then connectivity returns. B receives the Suspect(1)
// announcement, rebuts with Alive(2), and A must observe Suspect@1000 then
// Alive(2)@11000 with no Dead, well before the 13000ms failure deadline.
func TestRecoveryViaRebuttalBeforeFailure(t *testing.T) {
	c := newCluster(t, 5)
	c.net.SetDropFunc(func(from, to swim.ID, _ *swim.Message) bool {
		// Time-based recovery at exactly 11000ms: while the virtual clock is
		// before that instant every envelope touching B is dropped.
		if c.clk.Now() >= 11000*time.Millisecond {
			return false
		}
		return from == 2 || to == 2
	})
	c.startAll()
	c.advance(13 * time.Second)

	evs := c.eventsFrom(1, 2)
	if len(evs) != 2 {
		t.Fatalf("A->B event sequence = %+v, want exactly [Suspect(1)@1000, Alive(2)@11000]", evs)
	}
	if evs[0].State != swim.StateSuspect || evs[0].Incarnation != 1 || evs[0].at != 1000*time.Millisecond {
		t.Errorf("event[0] = %+v, want Suspect(1)@1000", evs[0])
	}
	if evs[1].State != swim.StateAlive || evs[1].Incarnation != 2 || evs[1].at != 11000*time.Millisecond {
		t.Errorf("event[1] = %+v, want Alive(2)@11000", evs[1])
	}
	for _, e := range evs {
		if e.State == swim.StateDead {
			t.Fatalf("B must not be declared dead: %+v", e)
		}
	}
	b, ok := c.node(1).Member(2)
	if !ok || b.State != swim.StateAlive || b.Incarnation != 2 {
		t.Fatalf("A's final view of B = %+v ok=%v, want Alive(2)", b, ok)
	}
	self := c.node(2).Self()
	if self.State != swim.StateAlive || self.Incarnation != 2 {
		t.Fatalf("B self record = %+v, want Alive(2)", self)
	}

	// Advancing far past the original 13000ms deadline must not produce a
	// failure: the higher-incarnation Alive cancelled A's suspicion timer.
	c.advance(20 * time.Second)
	evs = c.eventsFrom(1, 2)
	for _, e := range evs {
		if e.State == swim.StateDead {
			t.Fatalf("B became dead after the deadline: %+v", e)
		}
	}
	if got, _ := c.node(1).Member(2); got.State != swim.StateAlive || got.Incarnation != 2 {
		t.Fatalf("B final = %+v, want Alive(2)", got)
	}
	c.assertPiggybackBound()
	c.assertLogsDontLeakMetadata()
}

// arrivalFence is a two-party rendezvous barrier used to stage both inbound
// updates before either is dispatched to the node. The test then releases them
// in an explicitly chosen order, so convergence is proven for arbitrary
// arrival orders rather than a fixed network delivery sequence.
type arrivalFence struct {
	wg      sync.WaitGroup
	release chan struct{}
}

func newArrivalFence() *arrivalFence {
	f := &arrivalFence{release: make(chan struct{})}
	f.wg.Add(2)
	return f
}

// stage marks one arrival at the barrier and waits until both arrivals have
// staged and the test opens the fence.
func (f *arrivalFence) stage() {
	f.wg.Done()
	f.wg.Wait()
	<-f.release
}

func (f *arrivalFence) open() { close(f.release) }

// TestArrivalOrderConvergence uses a barrier to construct both possible
// arrival orders for the two tricky incarnation pairs.
func TestArrivalOrderConvergence(t *testing.T) {
	cases := []struct {
		name      string
		first     swim.Update
		second    swim.Update
		wantState swim.State
		wantInc   uint64
	}{
		{"Suspect(1) then Alive(2)", swim.Update{Target: 2, State: swim.StateSuspect, Incarnation: 1}, swim.Update{Target: 2, State: swim.StateAlive, Incarnation: 2}, swim.StateAlive, 2},
		{"Alive(2) then Suspect(1)", swim.Update{Target: 2, State: swim.StateAlive, Incarnation: 2}, swim.Update{Target: 2, State: swim.StateSuspect, Incarnation: 1}, swim.StateAlive, 2},
		{"Suspect(2) then Alive(2)", swim.Update{Target: 2, State: swim.StateSuspect, Incarnation: 2}, swim.Update{Target: 2, State: swim.StateAlive, Incarnation: 2}, swim.StateSuspect, 2},
		{"Alive(2) then Suspect(2)", swim.Update{Target: 2, State: swim.StateAlive, Incarnation: 2}, swim.Update{Target: 2, State: swim.StateSuspect, Incarnation: 2}, swim.StateSuspect, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := swim.NewFakeClock()
			rec := &recorder{clk: clk}
			n := swim.NewNode(swim.Config{
				ID:          1,
				Clock:       clk,
				Transport:   nopTransport{},
				OnEvent:     rec.sink(),
				Incarnation: 1,
			})
			m1 := aliveMsg(3, 1, 101, tc.first)
			m2 := aliveMsg(4, 1, 102, tc.second)

			fence := newArrivalFence()
			go fence.stage()
			go fence.stage()
			fence.wg.Wait() // both arrivals have reached the barrier

			// Dispatch in the case's chosen order only after the fence joins.
			n.Receive(m1)
			n.Receive(m2)
			fence.open()

			got, ok := n.Member(2)
			if !ok {
				t.Fatal("member 2 missing")
			}
			if got.State != tc.wantState || got.Incarnation != tc.wantInc {
				t.Fatalf("final = (%s,%d), want (%s,%d); events=%+v",
					got.State, got.Incarnation, tc.wantState, tc.wantInc, rec.events)
			}
		})
	}
}

// TestSelfRebuttalDedup: after a Suspect(self) triggers the incarnation bump
// to i+1, a second identical Suspect in the same round must not increment
// again. The same rule applies to Dead(self).
func TestSelfRebuttalDedup(t *testing.T) {
	t.Run("duplicate Suspect does not double-bump", func(t *testing.T) {
		n, _, _, rec := singleNode(t, 2, nil, 1)
		sus := swim.Update{Target: 2, State: swim.StateSuspect, Incarnation: 1}
		msg := aliveMsg(1, 2, 1, sus)

		n.Receive(msg)
		if got := n.Self(); got.Incarnation != 2 || got.State != swim.StateAlive {
			t.Fatalf("after first Suspect self = %+v, want Alive(2)", got)
		}
		n.Receive(msg) // identical copy, same round / repeated gossip
		if got := n.Self(); got.Incarnation != 2 {
			t.Fatalf("duplicate Suspect bumped incarnation again: %d", got.Incarnation)
		}
		var rebuttals int
		for _, e := range rec.events {
			if e.ID == 2 && e.State == swim.StateAlive && e.Incarnation == 2 {
				rebuttals++
			}
		}
		if rebuttals != 1 {
			t.Fatalf("expected exactly one rebuttal event, got %d (%+v)", rebuttals, rec.events)
		}
	})

	t.Run("Dead(self) rebuts with i+1; older ignored", func(t *testing.T) {
		n, _, _, rec := singleNode(t, 2, nil, 3)
		n.Receive(aliveMsg(1, 2, 1, swim.Update{Target: 2, State: swim.StateDead, Incarnation: 5}))
		if got := n.Self(); got.Incarnation != 6 {
			t.Fatalf("Dead(5) vs local inc3 -> want inc6, got %d", got.Incarnation)
		}
		// An older announcement after the bump is ignored.
		n.Receive(aliveMsg(1, 2, 2, swim.Update{Target: 2, State: swim.StateSuspect, Incarnation: 2}))
		if got := n.Self(); got.Incarnation != 6 {
			t.Fatalf("older self announcement changed inc to %d", got.Incarnation)
		}
		if len(rec.events) != 1 || rec.events[0].Incarnation != 6 {
			t.Fatalf("rebuttal events = %+v, want one Alive(6)", rec.events)
		}
	})
}
