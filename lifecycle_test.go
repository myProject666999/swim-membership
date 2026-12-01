package swim_test

import (
	"strings"
	"testing"
	"time"

	"swim-membership"
)

// TestLeaveBroadcastsDeadAndStops verifies the dedicated Leave path: the
// leaver sends MsgLeave carrying Dead(self) to every peer, peers apply it,
// and the leaver stops sending and never rebuts later announcements.
func TestLeaveBroadcastsDeadAndStops(t *testing.T) {
	c := newCluster(t, 3)
	c.startAll()
	c.advance(100 * time.Millisecond) // let the t=0 probe burst settle

	a := c.node(1)
	if err := a.Leave(); err != nil {
		t.Fatalf("Leave: %v", err)
	}
	if !a.Stopped() {
		t.Fatal("node A should report stopped after Leave")
	}
	// Delivery is clock-queued; flush the zero-delay Leave deliveries.
	c.advance(0)

	var leaves []*swim.Message
	for _, m := range c.net.Sent() {
		if m.Type == swim.MsgLeave && m.From == 1 {
			leaves = append(leaves, m)
			if len(m.Updates) != 1 || m.Updates[0].Target != 1 || m.Updates[0].State != swim.StateDead || m.Updates[0].Incarnation != 1 {
				t.Fatalf("Leave payload wrong: %+v", m.Updates)
			}
		}
	}
	if len(leaves) != 2 { // A -> B(2), A -> C(3)
		t.Fatalf("expected 2 Leave broadcasts, got %d", len(leaves))
	}

	// Peers recorded A as Dead(1).
	for _, observer := range []int{2, 3} {
		evs := c.eventsFrom(observer, 1)
		if len(evs) != 1 || evs[0].State != swim.StateDead || evs[0].Incarnation != 1 {
			t.Fatalf("node %d events for A = %+v, want [Dead(1)]", observer, evs)
		}
		if rec, ok := c.node(observer).Member(1); !ok || rec.State != swim.StateDead {
			t.Fatalf("node %d view of A = %+v ok=%v, want Dead", observer, rec, ok)
		}
	}

	// No further envelopes from A after Leave, even after advancing well past
	// several cycle boundaries.
	before := countFrom(c.net.Sent(), 1)
	c.advance(5 * time.Second)
	after := countFrom(c.net.Sent(), 1)
	if after != before {
		t.Fatalf("stopped leaver sent %d more messages (%d -> %d)", after-before, before, after)
	}

	// A stopped node ignores inbound suspicion about itself (no rebuttal).
	a.Receive(aliveMsg(2, 1, 999, swim.Update{Target: 1, State: swim.StateSuspect, Incarnation: 1}))
	if got := a.Self(); got.Incarnation != 1 {
		t.Fatalf("left node rebutted after stop: incarnation=%d", got.Incarnation)
	}
	c.assertLogsDontLeakMetadata()
}

// TestStopCancelsTimersAndFreezesGossip verifies the resource-cleanup
// requirement on a single node: after Stop the fake clock has no active
// timers owned by the node and advancing time produces no new outbound
// messages; the queue does not keep growing/retransmitting.
func TestStopCancelsTimersAndFreezesGossip(t *testing.T) {
	clk := swim.NewFakeClock()
	net := swim.NewMemoryNetwork(clk)
	n := swim.NewNode(swim.Config{
		ID:        1,
		Clock:     clk,
		Transport: net,
		Members:   []swim.Member{{ID: 2, State: swim.StateAlive, Incarnation: 1}},
	})
	net.Bind(n)
	n.Start()
	clk.Advance(1000 * time.Millisecond) // cycle end marks B suspect + arms timer
	if active := clk.Active(); active == 0 {
		t.Fatal("expected pending cycle/suspect timers before Stop")
	}

	sentBefore := len(net.Sent())
	n.Stop()
	if !n.Stopped() {
		t.Fatal("Stopped() false after Stop")
	}
	if active := clk.Active(); active != 0 {
		t.Fatalf("active timers after Stop = %d, want 0", active)
	}
	clk.Advance(10 * time.Minute)
	if sentAfter := len(net.Sent()); sentAfter != sentBefore {
		t.Fatalf("messages grew after Stop: %d -> %d", sentBefore, sentAfter)
	}
}

// TestDeadRetentionAndStaleAlive verifies the 5-minute retention: a Dead
// record rejects stale equal/older Alive updates; it is purged after the
// retention window. A genuinely newer Alive is accepted by the coverage rules
// (and cancels the purge timer, checked in the internal lifecycle test).
func TestDeadRetentionAndStaleAlive(t *testing.T) {
	t.Run("stale alive rejected; purged after 5 minutes", func(t *testing.T) {
		clk := swim.NewFakeClock()
		net := swim.NewMemoryNetwork(clk)
		rec := &recorder{clk: clk}
		n := swim.NewNode(swim.Config{
			ID: 1, Clock: clk, Transport: net, OnEvent: rec.sink(), Incarnation: 1,
			Members: []swim.Member{{ID: 2, State: swim.StateAlive, Incarnation: 1}},
		})
		net.Bind(n)
		n.Start()

		// N=2 -> suspicion window 4s from the 1000ms mark -> Dead at 5000ms.
		clk.Advance(5 * time.Second)
		got, ok := n.Member(2)
		if !ok || got.State != swim.StateDead || got.Incarnation != 1 {
			t.Fatalf("B after 5s = %+v ok=%v, want Dead(1)", got, ok)
		}

		// Stale Alives during retention cannot revive.
		n.Receive(aliveMsg(3, 1, 1, swim.Update{Target: 2, State: swim.StateAlive, Incarnation: 0}))
		n.Receive(aliveMsg(3, 1, 2, swim.Update{Target: 2, State: swim.StateAlive, Incarnation: 1}))
		if got, _ := n.Member(2); got.State != swim.StateDead {
			t.Fatalf("stale Alive revived dead record: %+v", got)
		}

		// Just under the retention deadline (Dead@5000 + 5min = 305000): still
		// present.
		clk.Advance(5*time.Minute - time.Millisecond)
		if _, ok := n.Member(2); !ok {
			t.Fatal("dead record purged before the 5-minute retention")
		}
		// Crossing the deadline purges it.
		clk.Advance(2 * time.Millisecond)
		if _, ok := n.Member(2); ok {
			t.Fatal("dead record should be purged after 5-minute retention")
		}
	})

	t.Run("newer incarnation alive revives dead record", func(t *testing.T) {
		clk := swim.NewFakeClock()
		n := swim.NewNode(swim.Config{
			ID: 1, Clock: clk, Transport: nopTransport{}, Incarnation: 1,
			Members: []swim.Member{{ID: 2, State: swim.StateDead, Incarnation: 5}},
		})
		n.Receive(aliveMsg(3, 1, 1, swim.Update{Target: 2, State: swim.StateAlive, Incarnation: 5}))
		if got, _ := n.Member(2); got.State != swim.StateDead {
			t.Fatal("Alive(5) over Dead(5) must be ignored")
		}
		n.Receive(aliveMsg(3, 1, 2, swim.Update{Target: 2, State: swim.StateAlive, Incarnation: 6}))
		got, ok := n.Member(2)
		if !ok || got.State != swim.StateAlive || got.Incarnation != 6 {
			t.Fatalf("Alive(6) over Dead(5) must be accepted, got %+v ok=%v", got, ok)
		}
	})
}

// TestJoinFullSync verifies the join-time full-table synchronization against a
// seed: the joiner receives the complete table and the seed registers the
// joiner from the sync request; subsequent gossip spreads the new member.
func TestJoinFullSync(t *testing.T) {
	c := newCluster(t, 5) // bootstrap metadata is attached to every record
	c.startAll()
	c.advance(500 * time.Millisecond)

	clk := c.clk
	frec := &recorder{clk: clk}
	f := swim.NewNode(swim.Config{
		ID:          6,
		Clock:       clk,
		Transport:   c.net,
		OnEvent:     frec.sink(),
		Incarnation: 1,
		Metadata:    []byte("joiner-credential"),
	})
	c.net.Bind(f)
	f.Start()

	if err := f.Join(1); err != nil {
		t.Fatalf("Join seed A: %v", err)
	}
	// The sync request/response is delivered through the clock queue; flush the
	// zero-delay round trip.
	c.advance(0)

	table := f.Members()
	if len(table) != 6 {
		t.Fatalf("joiner table size = %d, want 6: %+v", len(table), table)
	}
	ids := map[swim.ID]bool{}
	for _, m := range table {
		ids[m.ID] = true
		if m.State != swim.StateAlive || m.Incarnation != 1 {
			t.Fatalf("unexpected table entry %+v", m)
		}
	}
	for i := swim.ID(1); i <= 6; i++ {
		if !ids[i] {
			t.Fatalf("full table missing member %d", i)
		}
	}

	// The seed learned the joiner from the SyncRequest's self record.
	if _, ok := c.node(1).Member(6); !ok {
		t.Fatal("seed A did not register joining node F")
	}

	// The sync table carries metadata lengths to events (content never in
	// Event). Seed A's own table entry uses A's self metadata
	// "CREDENTIAL-SECRET-TOKEN-self-1" (len 30); entries for B..E use their
	// bootstrap metadata "...-member-2" (len 32).
	wantSelfMetaLen := len("CREDENTIAL-SECRET-TOKEN-self-1")
	wantMemberMetaLen := len("CREDENTIAL-SECRET-TOKEN-member-2")
	var sawSelfMetaLen, sawMemberMetaLen bool
	for _, e := range frec.events {
		if e.ID == 1 && e.MetadataLen == wantSelfMetaLen {
			sawSelfMetaLen = true
		}
		if e.ID == 2 && e.MetadataLen == wantMemberMetaLen {
			sawMemberMetaLen = true
		}
		if e.MetadataLen > 0 && strings.Contains(e.String(), "CREDENTIAL") {
			t.Fatalf("event string leaked metadata: %s", e.String())
		}
	}
	if !sawSelfMetaLen {
		t.Fatalf("joiner events did not report seed self metadata length %d: %+v", wantSelfMetaLen, frec.events)
	}
	if !sawMemberMetaLen {
		t.Fatalf("joiner events did not report member metadata length %d: %+v", wantMemberMetaLen, frec.events)
	}

	// Advance two rounds: A's piggyback gossip spreads F to B..E.
	c.advance(2 * time.Second)
	for i := 1; i <= 5; i++ {
		if _, ok := c.node(i).Member(6); !ok {
			t.Errorf("node %d has not learned joiner F after gossip", i)
		}
	}
	c.assertPiggybackBound()
	c.assertLogsDontLeakMetadata()
}

// TestJoinStaleSnapshotUsesCoverageRules is the documented full-sync tradeoff
// counterexample end-to-end: the seed's complete table contains Suspect(4) for
// member B while the joiner already holds the newer Alive(5). Applying the
// shared coverage rules must keep Alive(5); blindly overwriting with the
// snapshot would regress B to Suspect(4).
func TestJoinStaleSnapshotUsesCoverageRules(t *testing.T) {
	clk := swim.NewFakeClock()
	net := swim.NewMemoryNetwork(clk)

	seed := swim.NewNode(swim.Config{
		ID:          1,
		Clock:       clk,
		Transport:   net,
		Incarnation: 1,
		Members:     []swim.Member{{ID: 2, State: swim.StateSuspect, Incarnation: 4}},
	})
	joiner := swim.NewNode(swim.Config{
		ID:          3,
		Clock:       clk,
		Transport:   net,
		Incarnation: 1,
		// The joiner has a newer view of B than the seed's stale snapshot.
		Members: []swim.Member{{ID: 2, State: swim.StateAlive, Incarnation: 5}},
	})
	net.Bind(seed)
	net.Bind(joiner)

	if err := joiner.Join(1); err != nil {
		t.Fatalf("Join: %v", err)
	}
	clk.Advance(0) // flush the queued sync request/response
	got, ok := joiner.Member(2)
	if !ok {
		t.Fatal("joiner missing B after sync")
	}
	if got.State != swim.StateAlive || got.Incarnation != 5 {
		t.Fatalf("stale snapshot overwrote newer local view: B=%+v, want Alive(5)", got)
	}
	if _, ok := seed.Member(3); !ok {
		t.Fatal("seed did not learn joiner 3")
	}
}

// TestShuffleOrderPerRound verifies the injectable shuffle: the sorted list is
// passed in ascending order each round, the shuffle decides probe order, and
// the list is rebuilt and re-shuffled for every traversal. The default
// (nil shuffle) is identity ascending order.
func TestShuffleOrderPerRound(t *testing.T) {
	t.Run("reverse shuffle orders probes and reshuffles each round", func(t *testing.T) {
		clk := swim.NewFakeClock()
		net := swim.NewMemoryNetwork(clk)
		spy := &spyTransport{inner: net}
		var inputs [][]swim.ID
		shuf := func(ids []swim.ID) []swim.ID {
			cp := append([]swim.ID(nil), ids...)
			// Record an independent snapshot: cp is reversed in place below
			// and returned as the probe order.
			inputs = append(inputs, append([]swim.ID(nil), cp...))
			for i, j := 0, len(cp)-1; i < j; i, j = i+1, j-1 {
				cp[i], cp[j] = cp[j], cp[i]
			}
			return cp
		}
		n := swim.NewNode(swim.Config{
			ID: 1, Clock: clk, Transport: spy, Shuffle: shuf, Incarnation: 1,
			Members: []swim.Member{
				{ID: 2, State: swim.StateAlive, Incarnation: 1},
				{ID: 3, State: swim.StateAlive, Incarnation: 1},
				{ID: 4, State: swim.StateAlive, Incarnation: 1},
				{ID: 5, State: swim.StateAlive, Incarnation: 1},
			},
		})
		n.Start()

		directProbes := func() []swim.ID {
			var out []swim.ID
			for _, m := range spy.sent {
				if m.Type == swim.MsgProbe {
					out = append(out, m.To)
				}
			}
			return out
		}
		if got := directProbes(); len(got) != 4 || got[0] != 5 || got[3] != 2 {
			t.Fatalf("round-1 probe order = %v, want [5 4 3 2]", got)
		}
		if len(inputs) != 1 || inputs[0][0] != 2 || inputs[0][3] != 5 {
			t.Fatalf("shuffle input = %v, want sorted [2 3 4 5]", inputs)
		}

		clk.Advance(2 * time.Second) // rounds end at 1000 and 2000
		if len(inputs) != 3 {
			t.Fatalf("shuffle calls = %d, want 3 (initial + two round rebuilds)", len(inputs))
		}
		for i, in := range inputs {
			if len(in) != 4 || in[0] != 2 || in[3] != 5 {
				t.Fatalf("round %d shuffle input not freshly sorted: %v", i, in)
			}
		}
		probes := directProbes()
		// 3 rounds x 4 direct probes; every round must follow the reversed order.
		if len(probes) != 12 {
			t.Fatalf("direct probe count = %d, want 12", len(probes))
		}
		for r := 0; r < 3; r++ {
			chunk := probes[r*4 : r*4+4]
			if chunk[0] != 5 || chunk[1] != 4 || chunk[2] != 3 || chunk[3] != 2 {
				t.Fatalf("round %d order = %v, want [5 4 3 2]", r+1, chunk)
			}
		}
	})

	t.Run("default shuffle is identity ascending", func(t *testing.T) {
		n, _, spy, _ := singleNode(t, 1, []swim.Member{
			{ID: 5, State: swim.StateAlive, Incarnation: 1},
			{ID: 2, State: swim.StateAlive, Incarnation: 1},
			{ID: 3, State: swim.StateAlive, Incarnation: 1},
		}, 1)
		n.Start()
		var order []swim.ID
		for _, m := range spy.sent {
			if m.Type == swim.MsgProbe {
				order = append(order, m.To)
			}
		}
		if len(order) != 3 || order[0] != 2 || order[1] != 3 || order[2] != 5 {
			t.Fatalf("identity probe order = %v, want [2 3 5] (sorted despite config order)", order)
		}
	})
}

// TestEventStringDoesNotContainMetadata proves the event's string form only
// carries the metadata length.
func TestEventStringDoesNotContainMetadata(t *testing.T) {
	e := swim.Event{ID: 7, State: swim.StateSuspect, Incarnation: 4, MetadataLen: 42}
	s := e.String()
	if !strings.Contains(s, "metadata_len=42") {
		t.Fatalf("event string %q missing metadata length", s)
	}
	if strings.Contains(s, "credential") {
		t.Fatalf("event string leaked metadata: %q", s)
	}
}
