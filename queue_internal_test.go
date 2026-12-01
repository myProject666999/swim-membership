package swim

import "testing"

// TestQueueSelectionExample reproduces the specification's worked queue
// example: six updates u1..u6 with already-sent counts 2,0,5,0,1,1 must make
// the next outbound message carry u2, u4, u5, u6 (lowest send counts; ties
// broken by enqueue order).
func TestQueueSelectionExample(t *testing.T) {
	q := newPiggybackQueue()
	counts := []int{2, 0, 5, 0, 1, 1}
	for i, sends := range counts {
		id := ID(i + 1) // u_{i+1} keyed by target id
		q.enqueue(Update{Target: id, State: StateAlive, Incarnation: uint64(i + 1)})
		q.items[id].sends = sends
	}

	picked := q.choose(MaxPiggybackUpdates)
	var got []ID
	for _, it := range picked {
		got = append(got, it.upd.Target)
	}
	want := []ID{2, 4, 5, 6} // u2, u4, u5, u6
	if len(got) != len(want) {
		t.Fatalf("picked %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("selection order = %v, want %v", got, want)
		}
	}
}

func TestQueueReplacementResetsCountAndOrder(t *testing.T) {
	q := newPiggybackQueue()
	q.enqueue(Update{Target: 7, State: StateSuspect, Incarnation: 1}) // seq 1
	q.items[7].sends = 5
	// A newer update for the same member replaces the old item.
	q.enqueue(Update{Target: 7, State: StateAlive, Incarnation: 2}) // seq 2
	it := q.items[7]
	if it.sends != 0 {
		t.Fatalf("replacement must reset sends, got %d", it.sends)
	}
	if it.upd.State != StateAlive || it.upd.Incarnation != 2 {
		t.Fatalf("replacement content wrong: %+v", it.upd)
	}
	if it.seq != 2 {
		t.Fatalf("replacement must get a new enqueue seq, got %d", it.seq)
	}

	// Equal send counts now follow the NEW enqueue order: item 7 (seq 2) vs a
	// freshly enqueued item 8 (seq 3): 7 precedes 8.
	q.enqueue(Update{Target: 8, State: StateAlive, Incarnation: 1})
	picked := q.choose(4)
	if picked[0].upd.Target != 7 || picked[1].upd.Target != 8 {
		t.Fatalf("tie order after replacement = %v, %v; want 7 then 8",
			picked[0].upd.Target, picked[1].upd.Target)
	}
}

func TestQueueMarkSentAndCap(t *testing.T) {
	q := newPiggybackQueue()
	q.enqueue(Update{Target: 1, State: StateAlive, Incarnation: 1})
	it := q.items[1]

	picked := q.choose(4)
	q.markSent(picked, 3)
	if it.sends != 1 || q.len() != 1 {
		t.Fatalf("after first send: sends=%d len=%d", it.sends, q.len())
	}
	q.markSent(q.choose(4), 3) // sends 2
	q.markSent(q.choose(4), 3) // sends 3 -> reaches cap, removed
	if q.len() != 0 {
		t.Fatalf("item should be removed at cap, len=%d", q.len())
	}

	// maxCarries <= 0 means unlimited.
	q.enqueue(Update{Target: 2, State: StateAlive, Incarnation: 1})
	for i := 0; i < 20; i++ {
		q.markSent(q.choose(4), 0)
	}
	if q.len() != 1 || q.items[2].sends != 20 {
		t.Fatalf("unlimited cap broken: len=%d sends=%d", q.len(), q.items[2].sends)
	}
}
