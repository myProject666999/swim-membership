package swim

import (
	"testing"
	"time"
)

func TestCeilLog2MinOne(t *testing.T) {
	cases := map[int]int{
		0: 1, 1: 1, 2: 1, 3: 2, 4: 2, 5: 3, 7: 3, 8: 3, 9: 4, 100: 7, 128: 7, 129: 8,
	}
	for n, want := range cases {
		if got := ceilLog2MinOne(n); got != want {
			t.Errorf("ceilLog2MinOne(%d) = %d, want %d", n, got, want)
		}
	}
}

func TestSuspectTimeoutValues(t *testing.T) {
	cases := map[int]time.Duration{
		1:   4 * time.Second, // factor clamped to 1
		2:   4 * time.Second,
		5:   12 * time.Second,
		8:   12 * time.Second,
		9:   16 * time.Second,
		100: 28 * time.Second,
	}
	for n, want := range cases {
		if got := SuspectTimeout(n); got != want {
			t.Errorf("SuspectTimeout(%d) = %v, want %v", n, got, want)
		}
	}
}

func TestGossipRetransmitLimitValues(t *testing.T) {
	cases := map[int]int{
		1:   3,
		7:   9,
		8:   12,
		100: 21,
		5:   9, // bits.Len(5) == 3
	}
	for n, want := range cases {
		if got := GossipRetransmitLimit(n); got != want {
			t.Errorf("GossipRetransmitLimit(%d) = %d, want %d", n, got, want)
		}
	}
}

// TestCoverageRulesTable exercises every cell of the specification's merge
// table.
func TestCoverageRulesTable(t *testing.T) {
	type tc struct {
		name    string
		local   Member
		in      Update
		accept  bool
		want    State
		wantInc uint64
	}
	cases := []tc{
		// Alive(j) local.
		{"Alive5 + Alive6", Member{ID: 1, State: StateAlive, Incarnation: 5}, Update{1, StateAlive, 6}, true, StateAlive, 6},
		{"Alive5 + Alive5 equal", Member{ID: 1, State: StateAlive, Incarnation: 5}, Update{1, StateAlive, 5}, false, StateAlive, 5},
		{"Alive5 + Alive4 older", Member{ID: 1, State: StateAlive, Incarnation: 5}, Update{1, StateAlive, 4}, false, StateAlive, 5},
		{"Alive5 + Suspect5 equal inc accepted", Member{ID: 1, State: StateAlive, Incarnation: 5}, Update{1, StateSuspect, 5}, true, StateSuspect, 5},
		{"Alive5 + Suspect6 newer", Member{ID: 1, State: StateAlive, Incarnation: 5}, Update{1, StateSuspect, 6}, true, StateSuspect, 6},
		{"Alive5 + Suspect4 older ignored", Member{ID: 1, State: StateAlive, Incarnation: 5}, Update{1, StateSuspect, 4}, false, StateAlive, 5},
		{"Alive5 + Dead5 equal accepted", Member{ID: 1, State: StateAlive, Incarnation: 5}, Update{1, StateDead, 5}, true, StateDead, 5},
		{"Alive5 + Dead6 newer accepted", Member{ID: 1, State: StateAlive, Incarnation: 5}, Update{1, StateDead, 6}, true, StateDead, 6},
		{"Alive5 + Dead4 older ignored", Member{ID: 1, State: StateAlive, Incarnation: 5}, Update{1, StateDead, 4}, false, StateAlive, 5},

		// Suspect(j) local.
		{"Suspect5 + Alive5 equal ignored", Member{ID: 1, State: StateSuspect, Incarnation: 5}, Update{1, StateAlive, 5}, false, StateSuspect, 5},
		{"Suspect5 + Alive6 accepted", Member{ID: 1, State: StateSuspect, Incarnation: 5}, Update{1, StateAlive, 6}, true, StateAlive, 6},
		{"Suspect5 + Alive4 older ignored", Member{ID: 1, State: StateSuspect, Incarnation: 5}, Update{1, StateAlive, 4}, false, StateSuspect, 5},
		{"Suspect5 + Suspect5 equal ignored", Member{ID: 1, State: StateSuspect, Incarnation: 5}, Update{1, StateSuspect, 5}, false, StateSuspect, 5},
		{"Suspect5 + Suspect6 newer accepted", Member{ID: 1, State: StateSuspect, Incarnation: 5}, Update{1, StateSuspect, 6}, true, StateSuspect, 6},
		{"Suspect5 + Suspect4 older ignored", Member{ID: 1, State: StateSuspect, Incarnation: 5}, Update{1, StateSuspect, 4}, false, StateSuspect, 5},
		{"Suspect5 + Dead5 equal accepted", Member{ID: 1, State: StateSuspect, Incarnation: 5}, Update{1, StateDead, 5}, true, StateDead, 5},
		{"Suspect5 + Dead6 accepted", Member{ID: 1, State: StateSuspect, Incarnation: 5}, Update{1, StateDead, 6}, true, StateDead, 6},
		{"Suspect5 + Dead4 older ignored", Member{ID: 1, State: StateSuspect, Incarnation: 5}, Update{1, StateDead, 4}, false, StateSuspect, 5},

		// Dead(j) local.
		{"Dead5 + Alive5 stale ignored", Member{ID: 1, State: StateDead, Incarnation: 5}, Update{1, StateAlive, 5}, false, StateDead, 5},
		{"Dead5 + Alive4 older ignored", Member{ID: 1, State: StateDead, Incarnation: 5}, Update{1, StateAlive, 4}, false, StateDead, 5},
		{"Dead5 + Alive6 newer accepted", Member{ID: 1, State: StateDead, Incarnation: 5}, Update{1, StateAlive, 6}, true, StateAlive, 6},
		{"Dead5 + Suspect5 ignored", Member{ID: 1, State: StateDead, Incarnation: 5}, Update{1, StateSuspect, 5}, false, StateDead, 5},
		{"Dead5 + Suspect9 ignored", Member{ID: 1, State: StateDead, Incarnation: 5}, Update{1, StateSuspect, 9}, false, StateDead, 5},
		{"Dead5 + Dead5 ignored", Member{ID: 1, State: StateDead, Incarnation: 5}, Update{1, StateDead, 5}, false, StateDead, 5},
		{"Dead5 + Dead9 ignored", Member{ID: 1, State: StateDead, Incarnation: 5}, Update{1, StateDead, 9}, false, StateDead, 5},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := tc.local
			got := applyUpdate(&rec, tc.in)
			if got != tc.accept {
				t.Fatalf("applyUpdate accepted=%v, want %v", got, tc.accept)
			}
			if got {
				rec.State = tc.in.State
				rec.Incarnation = tc.in.Incarnation
			}
			if rec.State != tc.want || rec.Incarnation != tc.wantInc {
				t.Fatalf("record = (%s,%d), want (%s,%d)", rec.State, rec.Incarnation, tc.want, tc.wantInc)
			}
		})
	}
}

// TestSpecWorkedRuleExamples pins the exact examples from the prompt.
func TestSpecWorkedRuleExamples(t *testing.T) {
	// Local Alive(5) receives Suspect(5): accepted.
	rec := &Member{State: StateAlive, Incarnation: 5}
	if !applyUpdate(rec, Update{State: StateSuspect, Incarnation: 5}) {
		t.Fatal("Alive(5) + Suspect(5) must be accepted")
	}
	// Local Suspect(5) receives Alive(5): ignored; Alive(6): accepted.
	rec = &Member{State: StateSuspect, Incarnation: 5}
	if applyUpdate(rec, Update{State: StateAlive, Incarnation: 5}) {
		t.Fatal("Suspect(5) + Alive(5) must be ignored")
	}
	if !applyUpdate(rec, Update{State: StateAlive, Incarnation: 6}) {
		t.Fatal("Suspect(5) + Alive(6) must be accepted")
	}
	// Local Dead(5): Alive(5) ignored, Alive(6) accepted.
	rec = &Member{State: StateDead, Incarnation: 5}
	if applyUpdate(rec, Update{State: StateAlive, Incarnation: 5}) {
		t.Fatal("Dead(5) + Alive(5) must be ignored")
	}
	if !applyUpdate(rec, Update{State: StateAlive, Incarnation: 6}) {
		t.Fatal("Dead(5) + Alive(6) must be accepted")
	}
}

func TestIndirectHelpersCanonicalRing(t *testing.T) {
	ring := []ID{1, 2, 3, 4, 5} // A..E
	got := indirectHelpers(ring, 2, 1)
	want := []ID{3, 4, 5} // C, D, E
	if len(got) != len(want) {
		t.Fatalf("helpers = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("helpers = %v, want %v", got, want)
		}
	}
}

func TestIndirectHelpersExclusionsAndSmallRing(t *testing.T) {
	// Two-member ring: target B=2, self A=1 -> no eligible helper.
	if got := indirectHelpers([]ID{1, 2}, 2, 1); len(got) != 0 {
		t.Fatalf("2-node ring helpers = %v, want empty", got)
	}
	// Three-member ring A=1,B=2,C=3: after B comes C (eligible), then A=self
	// skipped, then B=target skipped -> only C.
	got := indirectHelpers([]ID{1, 2, 3}, 2, 1)
	if len(got) != 1 || got[0] != 3 {
		t.Fatalf("3-node ring helpers = %v, want [3]", got)
	}
	// Six-member ring where self sits inside the immediate successor window of
	// target 2: ring [1..6], self=3, target=2. Walking successors: 3(self,
	// skip), 4, 5 -> first three eligible are 4,5,6.
	got = indirectHelpers([]ID{1, 2, 3, 4, 5, 6}, 2, 3)
	want := []ID{4, 5, 6}
	if len(got) != 3 {
		t.Fatalf("helpers = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("helpers = %v, want %v", got, want)
		}
	}
	// Unknown target -> nil.
	if got := indirectHelpers([]ID{1, 2}, 9, 1); got != nil {
		t.Fatalf("unknown target helpers = %v, want nil", got)
	}
}
