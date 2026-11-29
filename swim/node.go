package swim

import (
	"sort"
	"sync"
	"time"
)

// member is one row of the membership table.
type member struct {
	id    string
	state State
	inc   uint64
	since time.Time
	susp  *suspicion
	idx   int
}

// Node is one participant in the cluster. All methods are safe for
// concurrent use.
type Node struct {
	cfg Config
	tr  Transport

	mu      sync.Mutex
	inc     uint64 // our own incarnation
	left    bool
	table   map[string]*member
	list    []*member // every member except us, in insertion order
	up      int       // members not down, including us
	suspect map[string]*member
	q       *broadcastQueue
	events  []Event
	// deferred work to start once the lock is released
	deferred []func()

	// probing, see probe.go
	probeOrder []string
	probeIdx   int
	cur        *probe
	nextProbe  time.Time
	seq        uint32
	relays     map[uint32]*relay
	health     int
	nextDead   time.Time
	nextSync   time.Time
	nextReap   time.Time
}

// New creates a node. It knows only itself until Join or gossip tells it more.
func New(cfg Config, tr Transport) (*Node, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	n := &Node{
		cfg:     cfg,
		tr:      tr,
		table:   make(map[string]*member),
		suspect: make(map[string]*member),
		relays:  make(map[uint32]*relay),
		q:       newBroadcastQueue(),
		up:      1,
	}
	now := cfg.Now()
	n.nextProbe = now.Add(cfg.ProbeInterval)
	if cfg.DeadProbeInterval > 0 {
		n.nextDead = now.Add(cfg.DeadProbeInterval)
	}
	if cfg.SyncInterval > 0 {
		n.nextSync = now.Add(cfg.SyncInterval)
	}
	n.nextReap = now.Add(time.Second)
	// announce ourselves so the first packets carry our own record
	n.q.add(Update{ID: cfg.ID, State: StateAlive, Incarnation: 0})
	return n, nil
}

// ID returns the node's identity.
func (n *Node) ID() string { return n.cfg.ID }

// Incarnation returns our own incarnation number.
func (n *Node) Incarnation() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.inc
}

// Members returns a snapshot of the table, including this node, sorted by ID.
func (n *Node) Members() []Member {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]Member, 0, len(n.list)+1)
	self := StateAlive
	if n.left {
		self = StateLeft
	}
	out = append(out, Member{ID: n.cfg.ID, State: self, Incarnation: n.inc})
	for _, m := range n.list {
		out = append(out, Member{ID: m.id, State: m.state, Incarnation: m.inc})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// State returns what this node believes about id.
func (n *Node) State(id string) (Member, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if id == n.cfg.ID {
		st := StateAlive
		if n.left {
			st = StateLeft
		}
		return Member{ID: id, State: st, Incarnation: n.inc}, true
	}
	m, ok := n.table[id]
	if !ok {
		return Member{}, false
	}
	return Member{ID: m.id, State: m.state, Incarnation: m.inc}, true
}

// NumUp counts members believed alive or suspect, including this node.
func (n *Node) NumUp() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.up
}

// LocalHealth returns the Lifeguard health score; 0 is healthy.
func (n *Node) LocalHealth() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.health
}

func (n *Node) emit(m *member) {
	n.events = append(n.events, Event{ID: m.id, State: m.state, Incarnation: m.inc, Observer: n.cfg.ID})
}

// flush delivers queued events. Call it without holding n.mu.
func (n *Node) flush(evs []Event) {
	if n.cfg.OnEvent == nil {
		return
	}
	for _, e := range evs {
		n.cfg.OnEvent(e)
	}
}

// takeEvents must be called with n.mu held.
func (n *Node) takeEvents() []Event {
	evs := n.events
	n.events = nil
	return evs
}

func (n *Node) setState(m *member, st State, inc uint64, now time.Time) {
	wasUp := !m.state.Down() && m.state != 0
	m.state, m.inc, m.since = st, inc, now
	isUp := !st.Down()
	switch {
	case isUp && !wasUp:
		n.up++
	case !isUp && wasUp:
		n.up--
	}
	if st != StateSuspect {
		m.susp = nil
		delete(n.suspect, m.id)
	}
}

func (n *Node) addMember(id string) *member {
	m := &member{id: id, idx: len(n.list)}
	n.table[id] = m
	n.list = append(n.list, m)
	return m
}

func (n *Node) removeMember(m *member) {
	last := n.list[len(n.list)-1]
	n.list[m.idx] = last
	last.idx = m.idx
	n.list = n.list[:len(n.list)-1]
	delete(n.table, m.id)
	delete(n.suspect, m.id)
}

// apply merges one update into the table following the SWIM override rules,
// and queues it for dissemination if it changed anything and gossip is true.
// It reports whether the table changed. Callers hold n.mu.
func (n *Node) apply(u Update, gossip bool) bool {
	if !u.valid() {
		return false
	}
	now := n.cfg.Now()
	if u.ID == n.cfg.ID {
		return n.applySelf(u)
	}
	m := n.table[u.ID]
	if m == nil {
		if u.State != StateAlive {
			// nothing to override, and a stale dead entry must not
			// create a row that later gossip could trip over
			return false
		}
		m = n.addMember(u.ID)
		n.setState(m, StateAlive, u.Incarnation, now)
		n.emit(m)
		if gossip {
			n.q.add(u)
		}
		return true
	}
	changed := false
	switch u.State {
	case StateAlive:
		if u.Incarnation > m.inc {
			n.setState(m, StateAlive, u.Incarnation, now)
			changed = true
		}
	case StateSuspect:
		switch {
		case m.state == StateAlive && u.Incarnation >= m.inc:
			n.setState(m, StateSuspect, u.Incarnation, now)
			n.startSuspicion(m, u.From, now)
			changed = true
		case m.state == StateSuspect && u.Incarnation > m.inc:
			n.setState(m, StateSuspect, u.Incarnation, now)
			n.startSuspicion(m, u.From, now)
			changed = true
		case m.state == StateSuspect && u.Incarnation == m.inc:
			if m.susp != nil && m.susp.confirm(u.From) && gossip {
				// a new independent accuser: pass it on, and the
				// timer has just shortened
				n.q.add(u)
			}
			return false
		}
	case StateDead:
		if !m.state.Down() && u.Incarnation >= m.inc {
			n.setState(m, StateDead, u.Incarnation, now)
			changed = true
		}
	case StateLeft:
		if m.state != StateLeft && u.Incarnation >= m.inc {
			n.setState(m, StateLeft, u.Incarnation, now)
			changed = true
		}
	}
	if changed {
		n.emit(m)
		if gossip {
			n.q.add(u)
		}
	}
	return changed
}

func (n *Node) startSuspicion(m *member, from string, now time.Time) {
	min, max := suspicionBounds(n.cfg.SuspicionMult, n.cfg.SuspicionMaxTimeoutMult, n.up, n.cfg.ProbeInterval)
	k := n.cfg.SuspicionMult - 2
	m.susp = newSuspicion(now, from, min, max, k)
	n.suspect[m.id] = m
}

// applySelf handles a statement about this node. Anything that says we are
// not alive, at our incarnation or newer, is refuted by outbidding it.
func (n *Node) applySelf(u Update) bool {
	if n.left {
		return false
	}
	if u.State == StateAlive || u.Incarnation < n.inc {
		return false
	}
	n.refute(u.Incarnation)
	return true
}

func (n *Node) refute(seen uint64) {
	if seen >= n.inc {
		n.inc = seen + 1
	}
	n.q.add(Update{ID: n.cfg.ID, State: StateAlive, Incarnation: n.inc})
	n.bumpHealth(1)
	n.events = append(n.events, Event{ID: n.cfg.ID, State: StateAlive, Incarnation: n.inc, Observer: n.cfg.ID})
}

func (n *Node) bumpHealth(d int) {
	if n.cfg.LocalHealthMax == 0 {
		return
	}
	n.health += d
	if n.health < 0 {
		n.health = 0
	}
	if n.health > n.cfg.LocalHealthMax {
		n.health = n.cfg.LocalHealthMax
	}
}
