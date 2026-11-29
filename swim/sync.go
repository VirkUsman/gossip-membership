package swim

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// syncPayload is the full membership table exchanged on join and during
// anti-entropy.
type syncPayload struct {
	Updates []Update `json:"u"`
}

// snapshot lists every table row, ours included, as updates. Callers hold n.mu.
func (n *Node) snapshot() []Update {
	self := Update{ID: n.cfg.ID, State: StateAlive, Incarnation: n.inc}
	if n.left {
		self.State = StateLeft
	}
	out := make([]Update, 0, len(n.list)+1)
	out = append(out, self)
	for _, m := range n.list {
		u := Update{ID: m.id, State: m.state, Incarnation: m.inc}
		if m.state == StateSuspect && m.susp != nil {
			u.From = n.cfg.ID
		}
		out = append(out, u)
	}
	return out
}

// HandleSync is the server side of a state exchange: merge the caller's
// table, answer with ours. Merged news is gossiped on.
func (n *Node) HandleSync(req []byte) []byte {
	var in syncPayload
	if err := json.Unmarshal(req, &in); err != nil {
		return nil
	}
	n.mu.Lock()
	if n.left {
		n.mu.Unlock()
		return nil
	}
	for _, u := range in.Updates {
		n.apply(u, true)
	}
	out, _ := json.Marshal(syncPayload{Updates: n.snapshot()})
	evs := n.takeEvents()
	n.mu.Unlock()
	n.flush(evs)
	return out
}

// syncWith pushes our table to target and merges its answer.
func (n *Node) syncWith(ctx context.Context, target string) error {
	n.mu.Lock()
	req, _ := json.Marshal(syncPayload{Updates: n.snapshot()})
	n.mu.Unlock()
	resp, err := n.tr.Sync(ctx, target, req)
	if err != nil {
		return fmt.Errorf("swim: sync with %s: %w", target, err)
	}
	var in syncPayload
	if err := json.Unmarshal(resp, &in); err != nil {
		return fmt.Errorf("swim: sync with %s: %w", target, err)
	}
	n.mu.Lock()
	for _, u := range in.Updates {
		// what the remote side told us is already spread by it; queuing
		// the whole table again would only fill every packet
		n.apply(u, false)
	}
	evs := n.takeEvents()
	n.mu.Unlock()
	n.flush(evs)
	return nil
}

// Join contacts the seeds in order and stops at the first one that answers.
func (n *Node) Join(ctx context.Context, seeds []string) error {
	var errs []error
	for _, s := range seeds {
		if s == n.cfg.ID {
			continue
		}
		err := n.syncWith(ctx, s)
		if err == nil {
			return nil
		}
		errs = append(errs, err)
	}
	if len(errs) == 0 {
		return errors.New("swim: no seed to join")
	}
	return errors.Join(errs...)
}

// Leave announces a graceful departure to a few members directly and stops
// the node. Gossip carries the news on from there.
func (n *Node) Leave() {
	n.mu.Lock()
	if n.left {
		n.mu.Unlock()
		return
	}
	n.inc++
	u := Update{ID: n.cfg.ID, State: StateLeft, Incarnation: n.inc}
	n.q.add(u)
	for _, t := range n.randomMembers(n.cfg.IndirectChecks + 1) {
		n.send(t, &Message{Type: MsgPing, Seq: n.nextSeq()})
	}
	n.left = true
	n.mu.Unlock()
}

// housekeeping: reap dead members, probe a dead one, run anti-entropy.
func (n *Node) housekeeping(now time.Time) {
	if !now.Before(n.nextReap) {
		n.nextReap = now.Add(time.Second)
		var gone []*member
		for _, m := range n.list {
			if m.state.Down() && now.Sub(m.since) >= n.cfg.DeadRetention {
				gone = append(gone, m)
			}
		}
		for _, m := range gone {
			n.removeMember(m)
		}
	}
	if n.cfg.DeadProbeInterval > 0 && !now.Before(n.nextDead) {
		n.nextDead = now.Add(n.cfg.DeadProbeInterval)
		n.probeDead()
	}
	if n.cfg.SyncInterval > 0 && !now.Before(n.nextSync) {
		n.nextSync = now.Add(n.cfg.SyncInterval)
		if t := n.randomMembers(1); len(t) == 1 {
			target := t[0]
			// run after the lock is released: syncWith takes it again
			n.deferred = append(n.deferred, func() {
				ctx, cancel := context.WithTimeout(context.Background(), n.cfg.ProbeInterval*5)
				defer cancel()
				_ = n.syncWith(ctx, target)
			})
		}
	}
}

// probeDead pings one member we consider dead, with our record of it
// attached. A member that was only cut off by a partition sees that it is
// presumed dead, refutes with a higher incarnation, and the ack that comes
// back brings it to life again here. A member that really is gone says nothing.
func (n *Node) probeDead() {
	var pool []*member
	for _, m := range n.list {
		if m.state == StateDead {
			pool = append(pool, m)
		}
	}
	if len(pool) == 0 {
		return
	}
	m := pool[n.cfg.Rand.Intn(len(pool))]
	n.send(m.id, &Message{Type: MsgPing, Seq: n.nextSeq()}, Update{ID: m.id, State: StateDead, Incarnation: m.inc})
}
