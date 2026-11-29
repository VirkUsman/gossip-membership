package swim

import "sort"

// queued is an update waiting to be piggybacked, with how many times it has
// been sent so far.
type queued struct {
	u         Update
	transmits int
	order     uint64
}

// broadcastQueue holds at most one pending update per member. A newer update
// about the same member replaces the older one, because the older one is
// already superseded and sending it would only spread stale news.
type broadcastQueue struct {
	items map[string]*queued
	next  uint64
}

func newBroadcastQueue() *broadcastQueue {
	return &broadcastQueue{items: make(map[string]*queued)}
}

func (q *broadcastQueue) len() int { return len(q.items) }

// add queues u with a fresh transmit count, replacing any pending update about
// the same member.
func (q *broadcastQueue) add(u Update) {
	q.next++
	q.items[u.ID] = &queued{u: u, order: q.next}
}

// retransmitLimit is how many times one update is piggybacked: mult times the
// base-10 log of the cluster size, rounded up, never below one. This is the
// bound that keeps dissemination cost per update O(log n) while still
// reaching every member with high probability.
func retransmitLimit(mult, n int) int {
	scale := 1
	for p := 10; p <= n; p *= 10 {
		scale++
	}
	// ceil(log10(n+1)) for n >= 1 is the number of decimal digits of n
	l := mult * scale
	if l < 1 {
		l = 1
	}
	return l
}

// take returns the updates to send in one packet. Updates sent the fewest
// times come first (newest first on ties), so fresh news is never starved by
// old news. fits is asked about each candidate in turn and stops the
// selection at the first one that does not fit. Selected updates have their
// transmit count raised and are dropped once they reach limit.
func (q *broadcastQueue) take(limit int, fits func(Update) bool) []Update {
	if len(q.items) == 0 {
		return nil
	}
	all := make([]*queued, 0, len(q.items))
	for _, it := range q.items {
		all = append(all, it)
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].transmits != all[j].transmits {
			return all[i].transmits < all[j].transmits
		}
		return all[i].order > all[j].order
	})
	var out []Update
	for _, it := range all {
		if !fits(it.u) {
			break
		}
		out = append(out, it.u)
		it.transmits++
		if it.transmits >= limit {
			delete(q.items, it.u.ID)
		}
	}
	return out
}
