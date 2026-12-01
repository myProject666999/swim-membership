package swim_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"swim-membership"
)

// stampedEvent is an Event with the virtual clock time at which the callback
// fired.
type stampedEvent struct {
	swim.Event
	at time.Duration
}

type recorder struct {
	clk    *swim.FakeClock
	events []stampedEvent
}

func (r *recorder) sink() swim.EventFunc {
	return func(e swim.Event) {
		r.events = append(r.events, stampedEvent{Event: e, at: r.clk.Now()})
	}
}

func (r *recorder) forMember(id swim.ID) []stampedEvent {
	var out []stampedEvent
	for _, e := range r.events {
		if e.ID == id {
			out = append(out, e)
		}
	}
	return out
}

// cluster is a deterministic 5-ish node simulation: one shared FakeClock and
// MemoryNetwork, all nodes pre-bootstrapped with the full ID ring at
// Alive(incarnation=1), each carrying secret-ish metadata so log-leak checks
// have something to guard.
type cluster struct {
	t      *testing.T
	clk    *swim.FakeClock
	net    *swim.MemoryNetwork
	nodes  map[swim.ID]*swim.Node
	recs   map[swim.ID]*recorder
	logs   map[swim.ID]*strings.Builder
	secret string
}

type clusterOption func(*clusterConfig)

type clusterConfig struct {
	shuffle swim.ShuffleFunc
	meta    bool
}

func withShuffle(s swim.ShuffleFunc) clusterOption {
	return func(c *clusterConfig) { c.shuffle = s }
}

func withoutMetadata() clusterOption {
	return func(c *clusterConfig) { c.meta = false }
}

// newCluster builds n nodes with IDs 1..n. Every node bootstraps the complete
// ring at Alive incarnation 1 (the setup that makes the spec's
// Suspect(1) -> rebuttal Alive(2) timeline exact).
func newCluster(t *testing.T, n int, opts ...clusterOption) *cluster {
	t.Helper()
	cfg := clusterConfig{meta: true, shuffle: swim.IdentityShuffle}
	for _, o := range opts {
		o(&cfg)
	}

	clk := swim.NewFakeClock()
	net := swim.NewMemoryNetwork(clk)
	c := &cluster{
		t:      t,
		clk:    clk,
		net:    net,
		nodes:  make(map[swim.ID]*swim.Node),
		recs:   make(map[swim.ID]*recorder),
		logs:   make(map[swim.ID]*strings.Builder),
		secret: "CREDENTIAL-SECRET-TOKEN",
	}

	ring := make([]swim.Member, 0, n)
	for i := 1; i <= n; i++ {
		m := swim.Member{ID: swim.ID(i), State: swim.StateAlive, Incarnation: 1}
		if cfg.meta {
			m.Metadata = []byte(fmt.Sprintf("%s-member-%d", c.secret, i))
		}
		ring = append(ring, m)
	}

	for i := 1; i <= n; i++ {
		id := swim.ID(i)
		rec := &recorder{clk: clk}
		var log strings.Builder
		var selfMeta []byte
		if cfg.meta {
			selfMeta = []byte(fmt.Sprintf("%s-self-%d", c.secret, i))
		}
		node := swim.NewNode(swim.Config{
			ID:          id,
			Clock:       clk,
			Transport:   net,
			Shuffle:     cfg.shuffle, // defaults to swim.IdentityShuffle
			OnEvent:     rec.sink(),
			Logf:        func(format string, args ...any) { fmt.Fprintf(&log, format+"\n", args...) },
			Incarnation: 1,
			Metadata:    selfMeta,
			Members:     ring,
		})
		net.Bind(node)
		c.nodes[id] = node
		c.recs[id] = rec
		c.logs[id] = &log
	}
	return c
}

func (c *cluster) startAll() {
	c.t.Helper()
	for i := 1; i <= len(c.nodes); i++ {
		c.nodes[swim.ID(i)].Start()
	}
}

func (c *cluster) advance(d time.Duration) {
	c.t.Helper()
	c.clk.Advance(d)
}

func (c *cluster) node(id int) *swim.Node {
	c.t.Helper()
	n := c.nodes[swim.ID(id)]
	if n == nil {
		c.t.Fatalf("no node %d", id)
	}
	return n
}

func (c *cluster) events(id int) []stampedEvent {
	c.t.Helper()
	return c.recs[swim.ID(id)].forMember(swim.ID(id))
}

// eventsFrom returns all events recorded by node observer about target.
func (c *cluster) eventsFrom(observer, target int) []stampedEvent {
	c.t.Helper()
	return c.recs[swim.ID(observer)].forMember(swim.ID(target))
}

// assertNoSecretInLogs fails if any node's captured log contains the metadata
// secret.
func (c *cluster) assertLogsDontLeakMetadata() {
	c.t.Helper()
	for id, b := range c.logs {
		if strings.Contains(b.String(), c.secret) {
			c.t.Errorf("node %d log leaked metadata content:\n%s", id, b.String())
		}
	}
}

// assertEveryMessagePiggybackBound checks the hard 4-update cap on every
// envelope the network observed.
func (c *cluster) assertPiggybackBound() {
	c.t.Helper()
	for _, m := range c.net.Sent() {
		if len(m.Updates) > swim.MaxPiggybackUpdates {
			c.t.Errorf("message %s %d->%d carries %d updates (> %d)",
				m.Type, m.From, m.To, len(m.Updates), swim.MaxPiggybackUpdates)
		}
	}
}

// spyTransport records all messages sent through it and delegates to inner.
type spyTransport struct {
	inner swim.Transport
	sent  []*swim.Message
}

func (s *spyTransport) Send(m *swim.Message) error {
	s.sent = append(s.sent, m)
	return s.inner.Send(m)
}

// countFrom counts envelopes in log with From == id.
func countFrom(msgs []*swim.Message, id swim.ID) int {
	n := 0
	for _, m := range msgs {
		if m.From == id {
			n++
		}
	}
	return n
}

func containsState(evs []stampedEvent, state swim.State, inc uint64) bool {
	for _, e := range evs {
		if e.State == state && e.Incarnation == inc {
			return true
		}
	}
	return false
}
