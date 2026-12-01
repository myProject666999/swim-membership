package swim

import (
	"errors"
	"sort"
	"time"
)

// ErrStopped is returned by Join/Leave when the node has already stopped.
var ErrStopped = errors.New("swim: node stopped")

// ShuffleFunc permutes a sorted list of member IDs for one probe round. The
// protocol calls it once per round on a fresh sorted slice; tests inject the
// identity function to get deterministic numeric order.
type ShuffleFunc func(ids []ID) []ID

// IdentityShuffle is the default probe ordering: the sorted order is unchanged.
// Deterministic tests inject it explicitly so probe order is exactly numeric.
func IdentityShuffle(ids []ID) []ID { return ids }

// Config configures a Node. The fixed protocol timing constants are not
// configurable.
type Config struct {
	// ID is this node's member number.
	ID ID
	// Clock drives all timers. Required for deterministic tests; defaults to a
	// new FakeClock when nil.
	Clock Clock
	// Transport carries messages. Defaults to a discard transport when nil.
	Transport Transport
	// Shuffle orders each probe round. nil means identity (sorted order).
	Shuffle ShuffleFunc
	// OnEvent receives membership transitions. nil discards events.
	OnEvent EventFunc
	// Logf receives diagnostic lines. Implementations must not print member
	// metadata contents; the library only ever logs metadata lengths. nil
	// discards logs.
	Logf func(format string, args ...any)
	// Incarnation is this node's initial incarnation. The protocol worked
	// example starts every member at 1 so a Suspect(1) rebuttal produces
	// Alive(2); the zero value is the conventional fresh start.
	Incarnation uint64
	// Metadata is this node's opaque metadata (may contain credentials). It is
	// exposed to events only via its length.
	Metadata []byte
	// Members is the trusted bootstrap membership table (cluster configuration
	// or a preloaded view). The local ID is always re-created as Alive with
	// Config.Incarnation; entries for other IDs seed the record table.
	Members []Member
}

type discardTransport struct{}

func (discardTransport) Send(*Message) error { return nil }

// cycle is one probe round.
type cycle struct {
	id           uint64
	start        time.Duration
	targets      []ID
	confirmed    map[ID]bool
	directTimers map[ID]Timer
	// probeSeq maps each target to the node-wide unique sequence of the direct
	// probe sent to it in this round, so acks correlate by (source, seq).
	probeSeq map[ID]uint64
}

type relayReq struct {
	requester ID
	origSeq   uint64
	target    ID
}

// Node is one SWIM-style membership participant. A Node is a synchronous
// event-driven core: the driver advances the Clock and delivers messages via
// Receive; all state access happens on that driving goroutine.
type Node struct {
	cfg       Config
	clock     Clock
	transport Transport
	logf      func(format string, args ...any)
	event     EventFunc
	shuffle   ShuffleFunc

	id      ID
	members map[ID]*Member
	q       *piggybackQueue

	// tracked is every live timer registered through schedule(); Stop cancels
	// all of them.
	tracked map[Timer]struct{}

	suspectTimers map[ID]Timer
	retainTimers  map[ID]Timer

	cur             *cycle
	cycleSeq        uint64
	msgSeq          uint64
	indirectPending map[uint64]relayReq

	started bool
	stopped bool
}

// NewNode constructs a Node from cfg. It does not start the probe loop; call
// Start (or drive Receive/Join directly in unit tests).
func NewNode(cfg Config) *Node {
	clock := cfg.Clock
	if clock == nil {
		clock = NewFakeClock()
	}
	tr := cfg.Transport
	if tr == nil {
		tr = discardTransport{}
	}
	logf := cfg.Logf
	if logf == nil {
		logf = func(string, ...any) {}
	}
	onEvent := cfg.OnEvent
	if onEvent == nil {
		onEvent = func(Event) {}
	}
	shuffle := cfg.Shuffle
	if shuffle == nil {
		shuffle = IdentityShuffle
	}

	n := &Node{
		cfg:             cfg,
		clock:           clock,
		transport:       tr,
		logf:            logf,
		event:           onEvent,
		shuffle:         shuffle,
		id:              cfg.ID,
		members:         make(map[ID]*Member),
		q:               newPiggybackQueue(),
		tracked:         make(map[Timer]struct{}),
		suspectTimers:   make(map[ID]Timer),
		retainTimers:    make(map[ID]Timer),
		indirectPending: make(map[uint64]relayReq),
	}

	n.members[cfg.ID] = &Member{
		ID:          cfg.ID,
		State:       StateAlive,
		Incarnation: cfg.Incarnation,
		Metadata:    append([]byte(nil), cfg.Metadata...),
	}
	for _, m := range cfg.Members {
		if m.ID == cfg.ID {
			continue // self record is authoritative
		}
		mm := m
		mm.Metadata = append([]byte(nil), m.Metadata...)
		n.members[m.ID] = &mm
	}
	return n
}

// ID returns the node's member number.
func (n *Node) ID() ID { return n.id }

// Stopped reports whether Stop or Leave has shut the node down.
func (n *Node) Stopped() bool { return n.stopped }

// Self returns a snapshot of the local member record.
func (n *Node) Self() Member {
	if rec := n.members[n.id]; rec != nil {
		return snapshotMember(rec)
	}
	return Member{ID: n.id, State: StateAlive}
}

// Member returns a snapshot of the record for id.
func (n *Node) Member(id ID) (Member, bool) {
	rec := n.members[id]
	if rec == nil {
		return Member{}, false
	}
	return snapshotMember(rec), true
}

// Members returns all records sorted by ID, with metadata copied.
func (n *Node) Members() []Member { return n.snapshotTable() }

func snapshotMember(rec *Member) Member {
	return Member{
		ID:          rec.ID,
		State:       rec.State,
		Incarnation: rec.Incarnation,
		Metadata:    append([]byte(nil), rec.Metadata...),
	}
}

func (n *Node) snapshotTable() []Member {
	ids := make([]ID, 0, len(n.members))
	for id := range n.members {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	table := make([]Member, 0, len(ids))
	for _, id := range ids {
		table = append(table, snapshotMember(n.members[id]))
	}
	return table
}

// Start begins the periodic probe loop. The first round starts immediately at
// the clock's current time (tests construct the clock at zero).
func (n *Node) Start() {
	if n.started || n.stopped {
		return
	}
	n.started = true
	n.logf("node %d: start at clock=%v", n.id, n.clock.Now())
	n.beginCycle()
}

// Stop shuts the node down without a leave announcement: every scheduled timer
// is cancelled and no further messages are sent. The core creates no goroutines,
// so there is nothing else to join.
func (n *Node) Stop() { n.shutdown() }

// Leave performs a graceful departure: it broadcasts a dedicated Leave message
// carrying its own Dead record to every known peer, then stops probing and
// cancels all timers. A leaving node never rebuts suspicion about itself and
// ignores later inbound messages.
func (n *Node) Leave() error {
	if n.stopped {
		return nil
	}
	self := n.members[n.id]
	inc := uint64(0)
	if self != nil {
		inc = self.Incarnation
	}
	dead := Update{Target: n.id, State: StateDead, Incarnation: inc}
	peers := 0
	for id := range n.members {
		if id == n.id {
			continue
		}
		peers++
		msg := &Message{
			Type:    MsgLeave,
			From:    n.id,
			To:      id,
			Updates: []Update{dead},
		}
		n.send(msg)
	}
	n.logf("node %d: leave announced dead inc=%d to %d peers at %v", n.id, inc, peers, n.clock.Now())
	n.shutdown()
	return nil
}

// Join performs one full-table synchronization with seed: it sends a
// MsgSyncRequest (carrying its own Alive record for registration) and applies
// the seed's MsgSyncResponse through the same coverage rules as piggyback
// updates. With the clock-queued MemoryNetwork the round trip is driven by
// advancing the fake clock by zero (or by the delivery delay); with a
// synchronous custom Transport it may complete inside the call.
func (n *Node) Join(seed ID) error {
	if n.stopped {
		return ErrStopped
	}
	inc := uint64(0)
	if self := n.members[n.id]; self != nil {
		inc = self.Incarnation
	}
	req := &Message{
		Type:    MsgSyncRequest,
		From:    n.id,
		To:      seed,
		Updates: []Update{{Target: n.id, State: StateAlive, Incarnation: inc}},
	}
	return n.transport.Send(req)
}

func (n *Node) shutdown() {
	n.stopped = true
	n.cur = nil
	for h := range n.tracked {
		h.Stop()
	}
	n.tracked = make(map[Timer]struct{})
}

// schedule registers fn on the clock and tracks the handle so Stop can cancel
// every outstanding timer.
func (n *Node) schedule(d time.Duration, fn func()) Timer {
	var h Timer
	h = n.clock.After(d, func() {
		delete(n.tracked, h)
		fn()
	})
	n.tracked[h] = struct{}{}
	return h
}

// Receive delivers an inbound envelope from the transport/driver.
func (n *Node) Receive(m *Message) {
	if n.stopped || m == nil {
		return
	}
	n.logf("node %d: recv %s from=%d to=%d seq=%d target=%d piggyback=%d table=%d",
		n.id, m.Type, m.From, m.To, m.Seq, m.Target, len(m.Updates), len(m.Table))

	// Piggybacked incremental updates are applied before the message-specific
	// action so that, for example, a Suspect(self) carried on a Probe triggers
	// the rebuttal before the Ack reply is built (and the reply can carry the
	// fresh Alive incarnation).
	for i := range m.Updates {
		u := m.Updates[i]
		n.logf("  piggyback from=%d via=%s: target=%d state=%s inc=%d", m.From, m.Type, u.Target, u.State, u.Incarnation)
		n.ingest(u)
	}

	switch m.Type {
	case MsgProbe:
		n.replyAck(m)
	case MsgAck:
		n.onAck(m)
	case MsgIndirectProbe:
		n.onIndirectProbe(m)
	case MsgIndirectAck:
		n.onIndirectAck(m)
	case MsgSyncRequest:
		n.onSyncRequest(m)
	case MsgSyncResponse:
		n.onSyncResponse(m)
	case MsgLeave:
		// The Dead announcement was applied through the piggyback loop.
	}
}

// ingest applies one piggyback/gossip update.
func (n *Node) ingest(u Update) {
	rec, accepted := n.acceptUpdate(u, nil)
	if !accepted {
		return
	}
	n.afterAccepted(rec, u)
}

// acceptUpdate merges u into the table. Suspect/Dead announcements targeting
// the local node are handled by the rebuttal rule instead of ordinary merge.
// When accepted and meta is non-empty (full sync), the record metadata is
// replaced.
func (n *Node) acceptUpdate(u Update, meta []byte) (*Member, bool) {
	if u.Target == n.id && (u.State == StateSuspect || u.State == StateDead) {
		n.rebut(u)
		return nil, false
	}
	rec := n.members[u.Target]
	if rec == nil {
		rec = &Member{ID: u.Target}
		n.members[u.Target] = rec
	} else if !applyUpdate(rec, u) {
		return rec, false
	}
	rec.State = u.State
	rec.Incarnation = u.Incarnation
	if len(meta) > 0 {
		rec.Metadata = append([]byte(nil), meta...)
	}
	return rec, true
}

// afterAccepted emits the event, queues the update for piggyback propagation,
// and maintains the per-member suspicion/retention timers.
func (n *Node) afterAccepted(rec *Member, u Update) {
	n.event(Event{
		ID:          rec.ID,
		State:       rec.State,
		Incarnation: rec.Incarnation,
		MetadataLen: len(rec.Metadata),
	})
	n.q.enqueue(u)

	switch u.State {
	case StateSuspect:
		if h := n.suspectTimers[rec.ID]; h != nil {
			h.Stop()
		}
		nCount := n.aliveSuspectCount()
		id := rec.ID
		timeout := SuspectTimeout(nCount)
		n.suspectTimers[id] = n.schedule(timeout, func() { n.onSuspectTimeout(id) })
		n.logf("node %d: member %d -> suspect inc=%d meta_len=%d; timeout=%v N=%d at %v",
			n.id, id, u.Incarnation, len(rec.Metadata), timeout, nCount, n.clock.Now())
	case StateAlive:
		if h := n.suspectTimers[rec.ID]; h != nil {
			h.Stop()
			delete(n.suspectTimers, rec.ID)
		}
		if h := n.retainTimers[rec.ID]; h != nil {
			h.Stop()
			delete(n.retainTimers, rec.ID)
		}
		n.logf("node %d: member %d -> alive inc=%d meta_len=%d at %v",
			n.id, rec.ID, u.Incarnation, len(rec.Metadata), n.clock.Now())
	case StateDead:
		if h := n.suspectTimers[rec.ID]; h != nil {
			h.Stop()
			delete(n.suspectTimers, rec.ID)
		}
		id := rec.ID
		n.retainTimers[id] = n.schedule(DeadRetention, func() { n.purgeDead(id) })
		n.logf("node %d: member %d -> dead inc=%d meta_len=%d; retain=%v at %v",
			n.id, id, u.Incarnation, len(rec.Metadata), DeadRetention, n.clock.Now())
	}
}

// rebut implements the self-rebuttal rule for Suspect/Dead announcements about
// the local node: if the announced incarnation i is >= the local incarnation,
// bump to i+1 and announce Alive(i+1) via the piggyback queue; otherwise
// ignore. Because the local incarnation is bumped immediately, a second copy of
// the same announcement in the same round carries a smaller incarnation and is
// ignored, so the counter never increments twice for one suspicion.
func (n *Node) rebut(u Update) {
	self := n.members[n.id]
	if self == nil {
		return
	}
	if u.Incarnation < self.Incarnation {
		n.logf("node %d: ignore self %s inc=%d (local inc=%d) at %v",
			n.id, u.State, u.Incarnation, self.Incarnation, n.clock.Now())
		return
	}
	newInc := u.Incarnation + 1
	self.State = StateAlive
	self.Incarnation = newInc
	n.logf("node %d: rebut %s(self) inc=%d -> alive inc=%d meta_len=%d at %v",
		n.id, u.State, u.Incarnation, newInc, len(self.Metadata), n.clock.Now())
	n.event(Event{
		ID:          n.id,
		State:       StateAlive,
		Incarnation: newInc,
		MetadataLen: len(self.Metadata),
	})
	n.q.enqueue(Update{Target: n.id, State: StateAlive, Incarnation: newInc})
}

func (n *Node) onSuspectTimeout(id ID) {
	if n.stopped {
		return
	}
	rec := n.members[id]
	if rec == nil || rec.State != StateSuspect {
		return
	}
	n.logf("node %d: suspicion window elapsed for %d at %v -> dead", n.id, id, n.clock.Now())
	n.ingest(Update{Target: id, State: StateDead, Incarnation: rec.Incarnation})
}

func (n *Node) purgeDead(id ID) {
	if n.stopped {
		return
	}
	rec := n.members[id]
	if rec == nil || rec.State != StateDead {
		return
	}
	delete(n.members, id)
	delete(n.suspectTimers, id)
	delete(n.retainTimers, id)
	n.q.remove(id)
	n.logf("node %d: purged dead member %d after %v retention at %v", n.id, id, DeadRetention, n.clock.Now())
}

// roundTargets builds the ordered probe list for one round: all alive and
// suspect members except self, sorted by ID and then passed through the
// injected shuffle. The list is rebuilt and re-shuffled every round.
func (n *Node) roundTargets() []ID {
	ids := make([]ID, 0, len(n.members))
	for id, rec := range n.members {
		if id == n.id {
			continue
		}
		if rec.State == StateAlive || rec.State == StateSuspect {
			ids = append(ids, id)
		}
	}
	return n.shuffle(sortedIDs(ids))
}

func (n *Node) beginCycle() {
	if n.stopped {
		return
	}
	n.cycleSeq++
	c := &cycle{
		id:           n.cycleSeq,
		start:        n.clock.Now(),
		confirmed:    make(map[ID]bool),
		directTimers: make(map[ID]Timer),
		probeSeq:     make(map[ID]uint64),
	}
	c.targets = n.roundTargets()
	n.cur = c

	// The boundary judgment timer is registered before the per-target timers
	// and probes so that, at an equal deadline, stable insertion order puts the
	// cycle-end judgment before any same-timestamp message delivery scheduled
	// by the driver.
	n.schedule(ProbeInterval, func() { n.onCycleEnd(c) })

	for _, target := range c.targets {
		t := target
		// Every originated probe gets a node-wide unique sequence, shared by
		// direct and helper-relayed probes, so ack correlation never collides
		// between the two namespaces.
		n.msgSeq++
		seq := n.msgSeq
		c.probeSeq[t] = seq
		// Register the direct timeout before sending the probe so a
		// synchronously delivered ack can cancel it.
		h := n.schedule(DirectProbeTimeout, func() { n.onDirectTimeout(c, t) })
		c.directTimers[t] = h
		n.sendProbe(t, seq)
	}
}

func (n *Node) onCycleEnd(c *cycle) {
	if n.stopped || n.cur != c {
		return
	}
	n.logf("node %d: cycle %d end at %v (targets=%d)", n.id, c.id, n.clock.Now(), len(c.targets))

	// Explicit end-of-round judgment, in target order. A target with any valid
	// confirmation (direct ack or relayed indirect ack) stays as-is.
	for _, id := range c.targets {
		if c.confirmed[id] {
			continue
		}
		rec := n.members[id]
		if rec == nil {
			continue
		}
		switch rec.State {
		case StateAlive:
			// First failed round: transition to Suspect with the record's
			// current incarnation and arm the fixed suspicion window.
			n.markSuspect(id, rec.Incarnation)
		case StateSuspect:
			// Still unconfirmed inside its window: refresh the gossip queue
			// generation so the Suspect announcement keeps propagating. The
			// existing suspicion timer is intentionally left untouched; its
			// deadline was fixed at the first mark and is never recomputed.
			n.q.enqueue(Update{Target: id, State: StateSuspect, Incarnation: rec.Incarnation})
		case StateDead:
			// Already failed; retention/purge handles the record.
		}
	}

	// Traversal complete: build the next round with a fresh sort and shuffle.
	n.beginCycle()
}

func (n *Node) markSuspect(id ID, inc uint64) {
	u := Update{Target: id, State: StateSuspect, Incarnation: inc}
	rec, accepted := n.acceptUpdate(u, nil)
	if !accepted {
		return
	}
	n.afterAccepted(rec, u)
}

func (n *Node) onDirectTimeout(c *cycle, target ID) {
	if n.stopped || n.cur != c {
		return
	}
	if c.confirmed[target] {
		return
	}
	ring := make([]ID, 0, len(n.members))
	for id, rec := range n.members {
		if rec.State == StateAlive || rec.State == StateSuspect {
			ring = append(ring, id)
		}
	}
	helpers := indirectHelpers(ring, target, n.id)
	n.logf("node %d: direct probe to %d unanswered at %v; indirect fan-out to %v",
		n.id, target, n.clock.Now(), helpers)
	for _, h := range helpers {
		n.sendIndirectProbe(h, target, c.id)
	}
}

func (n *Node) confirm(id ID) {
	if n.cur == nil {
		return
	}
	if n.cur.confirmed[id] {
		return
	}
	n.cur.confirmed[id] = true
	if h := n.cur.directTimers[id]; h != nil {
		h.Stop()
		n.cur.directTimers[id] = nil
	}
	n.logf("node %d: cycle %d confirmed member %d at %v", n.id, n.cur.id, id, n.clock.Now())
}

func (n *Node) send(m *Message) {
	if n.stopped {
		return
	}
	if err := n.transport.Send(m); err != nil {
		n.logf("node %d: transport error sending %s to %d: %v", n.id, m.Type, m.To, err)
	}
}

// piggyback selects and accounts for the updates attached to one outbound
// message.
func (n *Node) piggyback() []Update {
	picked := n.q.choose(MaxPiggybackUpdates)
	if len(picked) == 0 {
		return nil
	}
	ups := make([]Update, 0, len(picked))
	for _, it := range picked {
		ups = append(ups, it.upd)
	}
	n.q.markSent(picked, GossipRetransmitLimit(n.aliveSuspectCount()))
	return ups
}

func (n *Node) aliveSuspectCount() int {
	count := 0
	for _, rec := range n.members {
		if rec.State == StateAlive || rec.State == StateSuspect {
			count++
		}
	}
	if count == 0 {
		return 1 // the local node always exists
	}
	return count
}

func (n *Node) sendProbe(target ID, seq uint64) {
	n.send(&Message{
		Type:    MsgProbe,
		From:    n.id,
		To:      target,
		Seq:     seq,
		Updates: n.piggyback(),
	})
}

func (n *Node) replyAck(in *Message) {
	n.send(&Message{
		Type:    MsgAck,
		From:    n.id,
		To:      in.From,
		Seq:     in.Seq,
		Updates: n.piggyback(),
	})
}

func (n *Node) sendIndirectProbe(helper, target ID, origSeq uint64) {
	n.send(&Message{
		Type:    MsgIndirectProbe,
		From:    n.id,
		To:      helper,
		Seq:     origSeq,
		Target:  target,
		Updates: n.piggyback(),
	})
}

func (n *Node) onIndirectProbe(m *Message) {
	// Allocate a node-wide unique sequence for the probe we relay so the
	// target's ack correlates to this pending relay without colliding with
	// direct round probes. The original requester cycle id is preserved for the
	// IndirectAck back to the requester.
	n.msgSeq++
	relaySeq := n.msgSeq
	n.indirectPending[relaySeq] = relayReq{
		requester: m.From,
		origSeq:   m.Seq,
		target:    m.Target,
	}
	n.send(&Message{
		Type:    MsgProbe,
		From:    n.id,
		To:      m.Target,
		Seq:     relaySeq,
		Updates: n.piggyback(),
	})
}

func (n *Node) onAck(m *Message) {
	// Acknowledgements for probes we relayed on behalf of another node are
	// correlated by the unique sequence we assigned to the relay probe. The
	// sequence space is shared with direct probes (one node-wide counter), so
	// the pending lookup cannot collide with a current round's direct acks.
	if req, ok := n.indirectPending[m.Seq]; ok {
		delete(n.indirectPending, m.Seq)
		n.send(&Message{
			Type:    MsgIndirectAck,
			From:    n.id,
			To:      req.requester,
			Seq:     req.origSeq,
			Target:  req.target,
			Updates: n.piggyback(),
		})
		return
	}
	// Direct ack for the current round: correlate by both source and the
	// per-target probe sequence. The ack itself carries no incarnation, so it
	// only marks reachability for the end-of-round judgment; it never changes
	// a member's state.
	if n.cur != nil {
		if wantSeq, ok := n.cur.probeSeq[m.From]; ok && wantSeq == m.Seq {
			n.confirm(m.From)
		}
	}
}

func (n *Node) onIndirectAck(m *Message) {
	if n.cur != nil && m.Seq == n.cur.id {
		n.confirm(m.Target)
	}
}

func (n *Node) onSyncRequest(m *Message) {
	// The requester's own Alive record was applied from m.Updates above, so the
	// snapshot already includes the joining node.
	n.send(&Message{
		Type:    MsgSyncResponse,
		From:    n.id,
		To:      m.From,
		Table:   n.snapshotTable(),
		Updates: n.piggyback(),
	})
}

func (n *Node) onSyncResponse(m *Message) {
	for i := range m.Table {
		e := m.Table[i]
		u := Update{Target: e.ID, State: e.State, Incarnation: e.Incarnation}
		rec, accepted := n.acceptUpdate(u, e.Metadata)
		if !accepted {
			continue
		}
		n.afterAccepted(rec, u)
	}
}
