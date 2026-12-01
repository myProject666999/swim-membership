package swim

import "sort"

// queueItem is one queued incremental update for a single target member.
// At most one live item exists per target: a newer update for the same member
// replaces the old item, resets its send count, and gets a fresh enqueue
// sequence (so tie-breaking among equal send counts follows the new enqueue
// time).
type queueItem struct {
	upd   Update
	seq   uint64 // monotonically increasing enqueue order
	sends int    // number of outbound messages that carried this item
}

// piggybackQueue implements the outbound piggyback selection policy:
// each outbound message carries at most MaxPiggybackUpdates updates, preferring
// items with the smallest send count; ties are broken by enqueue order (FIFO).
type piggybackQueue struct {
	items   map[ID]*queueItem
	nextSeq uint64
}

func newPiggybackQueue() *piggybackQueue {
	return &piggybackQueue{items: make(map[ID]*queueItem)}
}

// enqueue inserts u, replacing any existing queued update for the same target.
// Replacement resets the send count and assigns a new enqueue sequence.
func (q *piggybackQueue) enqueue(u Update) {
	q.nextSeq++
	q.items[u.Target] = &queueItem{
		upd:   u,
		seq:   q.nextSeq,
		sends: 0,
	}
}

// choose returns up to max items ordered by (sends ascending, enqueue seq
// ascending). The returned pointers remain owned by the queue; callers pass
// them to markSent after the message is handed to the transport.
func (q *piggybackQueue) choose(max int) []*queueItem {
	all := make([]*queueItem, 0, len(q.items))
	for _, it := range q.items {
		all = append(all, it)
	}
	sort.SliceStable(all, func(i, j int) bool {
		if all[i].sends != all[j].sends {
			return all[i].sends < all[j].sends
		}
		return all[i].seq < all[j].seq
	})
	if len(all) > max {
		all = all[:max]
	}
	return all
}

// markSent records that picked items were carried by an outbound message.
// Items whose carry count reaches maxCarries are removed from the queue.
// maxCarries <= 0 means no cap.
func (q *piggybackQueue) markSent(picked []*queueItem, maxCarries int) {
	for _, it := range picked {
		it.sends++
		if maxCarries > 0 && it.sends >= maxCarries {
			delete(q.items, it.upd.Target)
		}
	}
}

// remove drops the queued item for target (used when a Dead record is purged).
func (q *piggybackQueue) remove(target ID) {
	delete(q.items, target)
}

// len returns the number of queued items.
func (q *piggybackQueue) len() int { return len(q.items) }
