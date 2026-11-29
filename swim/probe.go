package swim

import (
	"sort"
	"time"
)

type probe struct {
	target       string
	seq          uint32
	timeoutAt    time.Time
	endAt        time.Time
	indirectSent bool
	acked        bool
	nacks        int
	expected     int
}

// relay remembers a ping we sent on behalf of another member (ping-req).
type relay struct {
	origin   string
	origSeq  uint32
	deadline time.Time
}

// scale stretches a duration by local health: a node that has recently
// missed acks or had to refute gives its peers more time.
func (n *Node) scale(d time.Duration) time.Duration {
	return d * time.Duration(n.health+1)
}

// send packs a message with queued updates and hands it to the transport.
// mandatory updates ride in the packet whether or not they were queued.
func (n *Node) send(to string, m *Message, mandatory ...Update) {
	m.From, m.To = n.cfg.ID, to
	m.Updates = append([]Update(nil), mandatory...)
	limit := retransmitLimit(n.cfg.RetransmitMult, n.up)
	b, err := Pack(m, n.cfg.MaxPacketSize, func(fits func(Update) bool) []Update {
		return n.q.take(limit, fits)
	})
	if err != nil {
		return
	}
	_ = n.tr.Send(to, b)
}

func (n *Node) nextSeq() uint32 {
	n.seq++
	return n.seq
}

// pickTarget walks a shuffled list of members so that every member is probed
// once per pass, which bounds how long a failure can go unnoticed.
func (n *Node) pickTarget() (string, bool) {
	for tries := 0; tries < 2; tries++ {
		for n.probeIdx < len(n.probeOrder) {
			id := n.probeOrder[n.probeIdx]
			n.probeIdx++
			if m := n.table[id]; m != nil && !m.state.Down() {
				return id, true
			}
		}
		n.probeOrder = n.probeOrder[:0]
		for _, m := range n.list {
			if !m.state.Down() {
				n.probeOrder = append(n.probeOrder, m.id)
			}
		}
		n.cfg.Rand.Shuffle(len(n.probeOrder), func(i, j int) {
			n.probeOrder[i], n.probeOrder[j] = n.probeOrder[j], n.probeOrder[i]
		})
		n.probeIdx = 0
	}
	return "", false
}

// randomMembers returns up to k distinct live members, excluding the ids given.
func (n *Node) randomMembers(k int, exclude ...string) []string {
	skip := map[string]bool{n.cfg.ID: true}
	for _, e := range exclude {
		skip[e] = true
	}
	var pool []string
	for _, m := range n.list {
		if !m.state.Down() && !skip[m.id] {
			pool = append(pool, m.id)
		}
	}
	n.cfg.Rand.Shuffle(len(pool), func(i, j int) { pool[i], pool[j] = pool[j], pool[i] })
	if len(pool) > k {
		pool = pool[:k]
	}
	return pool
}

// Tick advances the protocol. Call it several times per probe interval.
func (n *Node) Tick() {
	n.mu.Lock()
	n.tick()
	evs := n.takeEvents()
	jobs := n.deferred
	n.deferred = nil
	n.mu.Unlock()
	n.flush(evs)
	for _, f := range jobs {
		n.cfg.Go(f)
	}
}

func (n *Node) tick() {
	if n.left {
		return
	}
	now := n.cfg.Now()
	n.advanceProbe(now)
	n.expireSuspicions(now)
	n.expireRelays(now)
	n.housekeeping(now)
}

func (n *Node) advanceProbe(now time.Time) {
	if p := n.cur; p != nil {
		if !p.acked && !p.indirectSent && !now.Before(p.timeoutAt) {
			p.indirectSent = true
			helpers := n.randomMembers(n.cfg.IndirectChecks, p.target)
			p.expected = len(helpers)
			for _, h := range helpers {
				n.send(h, &Message{Type: MsgPingReq, Seq: p.seq, Target: p.target})
			}
		}
		if !now.Before(p.endAt) {
			n.finishProbe(now)
		}
	}
	if n.cur == nil && !now.Before(n.nextProbe) {
		n.startProbe(now)
	}
}

func (n *Node) startProbe(now time.Time) {
	target, ok := n.pickTarget()
	if !ok {
		n.nextProbe = now.Add(n.cfg.ProbeInterval)
		return
	}
	iv := n.scale(n.cfg.ProbeInterval)
	n.cur = &probe{
		target:    target,
		seq:       n.nextSeq(),
		timeoutAt: now.Add(n.scale(n.cfg.ProbeTimeout)),
		endAt:     now.Add(iv),
	}
	n.nextProbe = now.Add(iv)
	n.send(target, &Message{Type: MsgPing, Seq: n.cur.seq})
}

func (n *Node) finishProbe(now time.Time) {
	p := n.cur
	n.cur = nil
	if p.acked {
		n.bumpHealth(-1)
		return
	}
	// no ack, direct or relayed: a failed probe costs health, and so does
	// every helper that stayed silent, since silence from helpers points at
	// our own network rather than at the target
	n.bumpHealth(1 + (p.expected - p.nacks))
	if m := n.table[p.target]; m != nil && (m.state == StateAlive || m.state == StateSuspect) {
		n.apply(Update{ID: p.target, State: StateSuspect, Incarnation: m.inc, From: n.cfg.ID}, true)
	}
}

func (n *Node) expireSuspicions(now time.Time) {
	var due []string
	for id, m := range n.suspect {
		if m.susp != nil && !now.Before(m.susp.deadline()) {
			due = append(due, id)
		}
	}
	sort.Strings(due)
	for _, id := range due {
		m := n.table[id]
		n.apply(Update{ID: id, State: StateDead, Incarnation: m.inc, From: n.cfg.ID}, true)
	}
}

func (n *Node) expireRelays(now time.Time) {
	var due []uint32
	for seq, r := range n.relays {
		if !now.Before(r.deadline) {
			due = append(due, seq)
		}
	}
	sort.Slice(due, func(i, j int) bool { return due[i] < due[j] })
	for _, seq := range due {
		r := n.relays[seq]
		delete(n.relays, seq)
		// tell the requester we tried and heard nothing, so it can tell
		// "target is silent" from "my helpers are silent"
		n.send(r.origin, &Message{Type: MsgNack, Seq: r.origSeq})
	}
}

// HandlePacket processes one datagram from the transport.
func (n *Node) HandlePacket(data []byte) {
	m, err := Decode(data)
	if err != nil {
		return
	}
	n.mu.Lock()
	n.handle(m)
	evs := n.takeEvents()
	n.mu.Unlock()
	n.flush(evs)
}

func (n *Node) handle(m *Message) {
	if n.left || m.From == n.cfg.ID || (m.To != "" && m.To != n.cfg.ID) {
		return
	}
	// merge first, so a refutation produced by the merge rides on the reply
	for _, u := range m.Updates {
		n.apply(u, true)
	}
	// A datagram from a member we have never heard of is proof it exists.
	// Without this, a node whose join announcement used up its retransmits
	// before reaching us stays invisible to us for good when anti-entropy
	// is off: we never probe it, and it only ever probes us.
	if _, known := n.table[m.From]; !known && m.From != "" {
		n.apply(Update{ID: m.From, State: StateAlive}, true)
	}
	switch m.Type {
	case MsgPing:
		n.send(m.From, &Message{Type: MsgAck, Seq: m.Seq})
	case MsgPingReq:
		n.handlePingReq(m)
	case MsgAck:
		n.handleAck(m)
	case MsgNack:
		if p := n.cur; p != nil && p.seq == m.Seq {
			p.nacks++
		}
	}
}

func (n *Node) handlePingReq(m *Message) {
	if m.Target == "" || m.Target == n.cfg.ID {
		return
	}
	seq := n.nextSeq()
	n.relays[seq] = &relay{origin: m.From, origSeq: m.Seq, deadline: n.cfg.Now().Add(n.cfg.ProbeTimeout)}
	n.send(m.Target, &Message{Type: MsgPing, Seq: seq})
}

func (n *Node) handleAck(m *Message) {
	if p := n.cur; p != nil && p.seq == m.Seq && (m.From == p.target || m.Target == p.target) {
		p.acked = true
		return
	}
	if r, ok := n.relays[m.Seq]; ok {
		delete(n.relays, m.Seq)
		// forward as an ack for the requester's own probe; From is the
		// target so the requester can match it
		n.sendRelayedAck(r, m.From)
	}
}

func (n *Node) sendRelayedAck(r *relay, target string) {
	msg := &Message{Type: MsgAck, Seq: r.origSeq, Target: target}
	n.send(r.origin, msg)
}
