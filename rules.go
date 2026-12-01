package swim

import (
	"math/bits"
	"sort"
	"time"
)

// ceilLog2MinOne returns ceil(log2(n)) computed with integer bit operations,
// clamped to a minimum of 1. For n >= 1:
//
//	ceil(log2(n)) == bits.Len(uint(n-1))
//
// examples: n=1 -> 1 (clamped; bits.Len(0)=0), n=2 -> 1, n=5 -> 3,
// n=8 -> 3, n=9 -> 4, n=100 -> 7.
func ceilLog2MinOne(n int) int {
	if n <= 1 {
		return 1
	}
	return bits.Len(uint(n - 1))
}

// SuspectTimeout is the suspicion window for a cluster view of N alive and
// suspect members including the local node:
//
//	4 * ceil(log2(N)) * ProbeInterval,  log2 term >= 1.
//
// The value is computed with integer bit operations (no floating point):
//
//	N=2   -> 4s   (factor 1)
//	N=5   -> 12s  (factor 3)
//	N=8   -> 12s  (factor 3; 8 is exactly a power of two)
//	N=9   -> 16s  (factor 4)
//	N=100 -> 28s  (factor 7)
func SuspectTimeout(n int) time.Duration {
	return time.Duration(4*ceilLog2MinOne(n)) * ProbeInterval
}

// GossipRetransmitLimit is the maximum number of piggyback carries (send
// generations) an update may make per queue generation:
//
//	3 * ceil(log2(N+1)) == 3 * bits.Len(uint(N))
//
// The bits.Len form avoids the floating-point boundary mistake at powers of
// two (N=7 and N=8 sit on opposite sides of the log2 boundary):
//
//	N=1   -> 3   (bits.Len(1)=1)
//	N=7   -> 9   (bits.Len(7)=3)
//	N=8   -> 12  (bits.Len(8)=4)
//	N=100 -> 21  (bits.Len(100)=7)
func GossipRetransmitLimit(n int) int {
	if n <= 0 {
		n = 1
	}
	return 3 * bits.Len(uint(n))
}

// applyUpdate decides whether incoming update u overrides the local record rec
// under the incarnation coverage rules. It does not mutate rec; the caller
// assigns the new state/incarnation when accepted. A nil rec means the member
// is unknown and any update creates it (handled by the caller).
//
// The complete rule table (rows = local state with incarnation j, columns =
// incoming update with incarnation i):
//
//	local \ incoming   Alive(i)            Suspect(i)                 Dead(i)
//	Alive(j)            accept if i >  j    accept if i >= j           accept if i >= j
//	Suspect(j)          accept if i >  j    accept if i >  j           accept if i >= j
//	Dead(j)             accept if i >  j    ignore                     ignore
//
// Everything else is ignored. In particular:
//
//   - local Alive(5) + Suspect(5) is accepted (i == j is enough for Suspect
//     over Alive);
//   - local Suspect(5) + Alive(5) is ignored (Alive must be strictly newer),
//     while Alive(6) is accepted;
//   - local Dead(5) + Alive(5) is ignored (a stale Alive cannot revive a dead
//     record), while Alive(6) is accepted (a genuinely newer incarnation can).
func applyUpdate(rec *Member, u Update) bool {
	if rec == nil {
		return true
	}
	switch rec.State {
	case StateAlive:
		switch u.State {
		case StateAlive:
			return u.Incarnation > rec.Incarnation
		case StateSuspect:
			return u.Incarnation >= rec.Incarnation
		case StateDead:
			return u.Incarnation >= rec.Incarnation
		}
	case StateSuspect:
		switch u.State {
		case StateAlive:
			return u.Incarnation > rec.Incarnation
		case StateSuspect:
			return u.Incarnation > rec.Incarnation
		case StateDead:
			return u.Incarnation >= rec.Incarnation
		}
	case StateDead:
		if u.State == StateAlive {
			return u.Incarnation > rec.Incarnation
		}
	}
	return false
}

// sortedIDs returns a sorted copy of ids.
func sortedIDs(ids []ID) []ID {
	out := append([]ID(nil), ids...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// indirectHelpers selects the indirect-probe helpers for target on the numeric
// ring formed by ring (all alive+suspect members including self and target,
// sorted by ID).
//
// The ring positions immediately after target are walked forward (wrapping),
// and the first IndirectCount members that are neither self nor target are
// returned, in ring order. When fewer than IndirectCount eligible members
// exist (small cluster or self inside the window), all eligible members are
// returned.
//
// For the canonical five-node cluster A=1, B=2, C=3, D=4, E=5 with A probing
// B, the successors after B are C, D, E, so the helpers are exactly C, D, E.
func indirectHelpers(ring []ID, target, self ID) []ID {
	sorted := sortedIDs(ring)
	pos := -1
	for i, id := range sorted {
		if id == target {
			pos = i
			break
		}
	}
	if pos < 0 || len(sorted) == 0 {
		return nil
	}
	helpers := make([]ID, 0, IndirectCount)
	// Walk the whole ring once so exclusion of self/target never leaves the
	// caller with a missing helper when the immediate window contains self.
	for step := 1; step <= len(sorted) && len(helpers) < IndirectCount; step++ {
		cand := sorted[(pos+step)%len(sorted)]
		if cand == target || cand == self {
			continue
		}
		helpers = append(helpers, cand)
	}
	return helpers
}
