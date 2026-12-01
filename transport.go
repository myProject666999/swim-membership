package swim

import (
	"errors"
	"sync"
	"time"
)

// ErrUnknownPeer is returned by MemoryNetwork.Send when no Node is bound to the
// destination ID.
var ErrUnknownPeer = errors.New("swim: unknown peer")

// Transport is the injection point for message delivery. The library only
// requires Send; inbound messages enter a Node through Node.Receive, which the
// transport/driver invokes (synchronously for the in-memory network).
type Transport interface {
	Send(msg *Message) error
}

// DropFunc decides whether a message is dropped. It receives the envelope
// (including its Target for indirect messages) so rules can key on routing
// endpoints or on protocol target.
type DropFunc func(from, to ID, msg *Message) bool

// DelayFunc returns a delivery delay for a message; zero means immediate
// (synchronous) delivery. Delayed messages are scheduled on the network's
// Clock and delivered when the clock advances.
type DelayFunc func(from, to ID, msg *Message) time.Duration

// MemoryNetwork is a deterministic in-process Transport for tests. Nodes bind
// themselves by ID; Send applies directed loss rules and optional delays, then
// delivers synchronously (or via the clock) to the destination Node.
//
// All state is driven by one simulation goroutine; the network itself needs no
// locking for the deterministic tests. A mutex guards only the sent-message
// log so test observers may read it after the simulation has quiesced.
type MemoryNetwork struct {
	clock Clock

	mu    sync.Mutex
	nodes map[ID]*Node
	sent  []*Message

	// Directed loss table keyed "from->to".
	loss map[linkKey]bool
	// Optional programmable rules.
	drop  DropFunc
	delay DelayFunc

	statsSent      int
	statsDelivered int
	statsDropped   int
}

type linkKey struct {
	from ID
	to   ID
}

// NewMemoryNetwork creates a network backed by clk (typically a *FakeClock).
func NewMemoryNetwork(clk Clock) *MemoryNetwork {
	if clk == nil {
		clk = NewFakeClock()
	}
	return &MemoryNetwork{
		clock: clk,
		nodes: make(map[ID]*Node),
		loss:  make(map[linkKey]bool),
	}
}

// Bind registers node as the destination for its ID.
func (n *MemoryNetwork) Bind(node *Node) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.nodes[node.ID()] = node
}

// SetLoss configures directed loss for the exact link from->to. true drops
// every envelope routed on that direction; false clears the override.
func (n *MemoryNetwork) SetLoss(from, to ID, drop bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	k := linkKey{from: from, to: to}
	if drop {
		n.loss[k] = true
	} else {
		delete(n.loss, k)
	}
}

// SetPairLoss configures loss in both directions between a and b.
func (n *MemoryNetwork) SetPairLoss(a, b ID, drop bool) {
	n.SetLoss(a, b, drop)
	n.SetLoss(b, a, drop)
}

// SetDropFunc installs a programmable drop rule. The rule is consulted after
// the explicit directed-loss table; either one dropping causes a drop.
func (n *MemoryNetwork) SetDropFunc(f DropFunc) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.drop = f
}

// SetDelayFunc installs a programmable per-message delivery delay.
func (n *MemoryNetwork) SetDelayFunc(f DelayFunc) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.delay = f
}

// Send implements Transport. Every delivery (including zero-delay) is queued
// on the clock as a discrete event: a zero-delay message is scheduled at the
// current virtual time and therefore ordered after timers already registered
// at that timestamp. This gives the simulation deterministic same-timestamp
// ordering (for example, all cycle-end judgments at a boundary run before the
// new round's probe deliveries) instead of nested synchronous cascades.
func (n *MemoryNetwork) Send(msg *Message) error {
	if msg == nil {
		return nil
	}
	n.mu.Lock()
	n.sent = append(n.sent, msg)
	n.statsSent++
	loss := n.loss[linkKey{from: msg.From, to: msg.To}]
	dropFn := n.drop
	delayFn := n.delay
	n.mu.Unlock()

	if loss || (dropFn != nil && dropFn(msg.From, msg.To, msg)) {
		n.mu.Lock()
		n.statsDropped++
		n.mu.Unlock()
		return nil
	}

	var d time.Duration
	if delayFn != nil {
		d = delayFn(msg.From, msg.To, msg)
	}
	if d < 0 {
		d = 0
	}
	n.clock.After(d, func() { n.deliver(msg) })
	return nil
}

func (n *MemoryNetwork) deliver(msg *Message) {
	n.mu.Lock()
	dst := n.nodes[msg.To]
	n.mu.Unlock()
	if dst == nil {
		return
	}
	n.mu.Lock()
	n.statsDelivered++
	n.mu.Unlock()
	dst.Receive(msg)
}

// Sent returns a copy of every envelope handed to the network, in send order.
// The pointers are shared with the protocol; nodes do not mutate messages after
// sending.
func (n *MemoryNetwork) Sent() []*Message {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]*Message, len(n.sent))
	copy(out, n.sent)
	return out
}

// Stats returns cumulative (sent, delivered, dropped) envelope counts.
func (n *MemoryNetwork) Stats() (sent, delivered, dropped int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.statsSent, n.statsDelivered, n.statsDropped
}
