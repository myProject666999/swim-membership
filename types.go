// Package swim implements a SWIM-style (Scalable Weakly-consistent Infection-style
// process group Membership) gossip membership protocol as a deterministic,
// injectable library.
//
// # Execution model
//
// The Node is a synchronous event-driven core: all protocol state is mutated on
// the goroutine that drives the injected Clock and calls Receive. There are no
// internal goroutines and no time.Sleep calls. Tests drive a *FakeClock and an
// in-memory MemoryNetwork; a production deployment would serialize clock and
// transport callbacks onto one event loop.
//
// Time parameters are fixed by the protocol specification:
//
//   - ProbeInterval        = 1000ms   (one probe round)
//   - DirectProbeTimeout    = 300ms    (wait for a direct ack before indirect)
//   - IndirectCount        = 3        (indirect helpers per target)
//   - DeadRetention         = 5min     (dead records are retained)
//   - MaxPiggybackUpdates  = 4        (updates per outbound message)
//
// Suspicion timeout is 4 * ceil(log2(N)) * ProbeInterval with the log2 term
// clamped to at least 1 and computed with integer bit operations. The gossip
// retransmission cap is 3 * bits.Len(N).
package swim

import (
	"fmt"
	"time"
)

// ID is a member number. The protocol orders members by this value when building
// probe rounds and the number ring used for indirect-probe selection.
type ID int64

// State is the membership state of a member record.
type State uint8

const (
	// StateAlive means the member is believed reachable and current.
	StateAlive State = 1
	// StateSuspect means the member failed direct and indirect probes in a round
	// and is inside its suspicion window.
	StateSuspect State = 2
	// StateDead means the suspicion window expired without a rebuttal. The
	// record is retained for DeadRetention so stale updates cannot revive it
	// through the incarnation rules.
	StateDead State = 3
)

// String returns the canonical lower-case state name. It never contains member
// metadata.
func (s State) String() string {
	switch s {
	case StateAlive:
		return "alive"
	case StateSuspect:
		return "suspect"
	case StateDead:
		return "dead"
	default:
		return "unknown"
	}
}

// Update is one versioned membership announcement: member Target in State with
// the given Incarnation. The coverage rules in rules.go decide how an Update
// merges into a local record.
type Update struct {
	Target      ID
	State       State
	Incarnation uint64
}

// Member is a local membership record: state plus incarnation plus opaque
// metadata. Metadata may contain credentials; it is never placed in Event
// values (only its length is exposed) and never written to logs.
type Member struct {
	ID          ID
	State       State
	Incarnation uint64
	Metadata    []byte
}

// Event is delivered to Config.OnEvent whenever a member record changes in a
// way the protocol reports. Metadata content is intentionally absent; only the
// metadata length is visible so subscribers can size/audit without leaking
// credentials.
type Event struct {
	ID          ID
	State       State
	Incarnation uint64
	MetadataLen int
}

// String renders the event without any metadata content.
func (e Event) String() string {
	return fmt.Sprintf("event{member=%d state=%s incarnation=%d metadata_len=%d}",
		e.ID, e.State, e.Incarnation, e.MetadataLen)
}

// EventFunc receives membership events. Implementations must be safe to call
// from the Node's driving goroutine.
type EventFunc func(Event)

// MessageType identifies the wire (in-memory) message kind.
type MessageType uint8

const (
	// MsgProbe is a direct ping: From probes To, correlated by Seq.
	MsgProbe MessageType = 1
	// MsgAck answers a MsgProbe, echoing Seq.
	MsgAck MessageType = 2
	// MsgIndirectProbe is sent by a prober to a helper, asking it to probe
	// Target on the prober's behalf. Seq is the prober's round correlation id.
	MsgIndirectProbe MessageType = 3
	// MsgIndirectAck relays a confirmed target from a helper back to the
	// original prober. Seq is the original round correlation id.
	MsgIndirectAck MessageType = 4
	// MsgSyncRequest is the join-time full-table request sent to a seed. Its
	// Updates carry the joining node's own Alive record for registration.
	MsgSyncRequest MessageType = 5
	// MsgSyncResponse returns the seed's complete member table.
	MsgSyncResponse MessageType = 6
	// MsgLeave is the dedicated graceful-leave broadcast carrying the leaver's
	// Dead record. A leaver stops probing and never rebuts.
	MsgLeave MessageType = 7
)

// String returns the message type name for logs.
func (t MessageType) String() string {
	switch t {
	case MsgProbe:
		return "probe"
	case MsgAck:
		return "ack"
	case MsgIndirectProbe:
		return "indirect-probe"
	case MsgIndirectAck:
		return "indirect-ack"
	case MsgSyncRequest:
		return "sync-request"
	case MsgSyncResponse:
		return "sync-response"
	case MsgLeave:
		return "leave"
	default:
		return "unknown"
	}
}

// Message is the single envelope transported by a Transport. Every message may
// carry up to MaxPiggybackUpdates incremental updates; MsgSyncResponse additionally
// carries a complete Table.
type Message struct {
	Type MessageType
	From ID
	To   ID
	// Seq correlates probes with acks within a probe round (or a relayed probe).
	Seq uint64
	// Target is the member being indirectly probed/confirmed.
	Target ID
	// Updates are piggybacked incremental membership updates (max 4 selected by
	// the gossip queue policy).
	Updates []Update
	// Table is the full membership snapshot returned by a sync seed.
	Table []Member
}

// Fixed protocol timing and bounds. These are part of the protocol
// specification and are not configurable.
const (
	// ProbeInterval is the length of one probe round.
	ProbeInterval = 1000 * time.Millisecond
	// DirectProbeTimeout is how long a direct probe waits for an ack before the
	// prober fans out indirect probe requests.
	DirectProbeTimeout = 300 * time.Millisecond
	// IndirectCount is the number of indirect helpers selected per target.
	IndirectCount = 3
	// DeadRetention is how long a Dead record is retained after failure.
	DeadRetention = 5 * time.Minute
	// MaxPiggybackUpdates is the maximum number of incremental updates carried
	// by a single outbound message.
	MaxPiggybackUpdates = 4
)
