package swim

import (
	"context"
	"encoding/json"
	"math/rand"
	"sort"
	"testing"
	"time"
)

// router is a hand-cranked network: packets sit in a queue until pump
// delivers them, and any directed link can be blocked.
type router struct {
	t       *testing.T
	clk     *fakeClock
	nodes   map[string]*Node
	blocked map[[2]string]bool
	queue   []queuedPkt
	seen    map[MsgType]int
}

type queuedPkt struct {
	to   string
	data []byte
}

type endpoint struct {
	id string
	r  *router
}

func (e *endpoint) Send(to string, pkt []byte) error {
	if e.r.blocked[[2]string{e.id, to}] {
		return nil
	}
	if m, err := Decode(pkt); err == nil {
		e.r.seen[m.Type]++
	}
	e.r.queue = append(e.r.queue, queuedPkt{to, append([]byte(nil), pkt...)})
	return nil
}

func (e *endpoint) Sync(_ context.Context, to string, req []byte) ([]byte, error) {
	if e.r.blocked[[2]string{e.id, to}] || e.r.blocked[[2]string{to, e.id}] {
		return nil, context.DeadlineExceeded
	}
	return e.r.nodes[to].HandleSync(req), nil
}

func newRouter(t *testing.T, ids ...string) *router {
	r := &router{t: t, clk: &fakeClock{t: time.Unix(5000, 0)}, nodes: map[string]*Node{},
		blocked: map[[2]string]bool{}, seen: map[MsgType]int{}}
	for i, id := range ids {
		cfg := DefaultConfig(id)
		cfg.Now = r.clk.now
		cfg.Rand = rand.New(rand.NewSource(int64(i + 1)))
		cfg.Go = func(f func()) { f() }
		cfg.SyncInterval = 0
		n, err := New(cfg, &endpoint{id, r})
		if err != nil {
			t.Fatal(err)
		}
		r.nodes[id] = n
	}
	return r
}

// meet makes every node know every other, without any packets.
func (r *router) meet() {
	for _, a := range r.nodes {
		for id := range r.nodes {
			if id != a.cfg.ID {
				a.mu.Lock()
				a.apply(Update{ID: id, State: StateAlive}, false)
				a.takeEvents()
				a.mu.Unlock()
			}
		}
	}
}

func (r *router) pump() {
	for i := 0; i < 10000 && len(r.queue) > 0; i++ {
		p := r.queue[0]
		r.queue = r.queue[1:]
		if n := r.nodes[p.to]; n != nil {
			n.HandlePacket(p.data)
		}
	}
}

// advance moves the clock in 50ms steps, ticking nodes in a fixed order.
func (r *router) advance(d time.Duration) {
	ids := make([]string, 0, len(r.nodes))
	for id := range r.nodes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for end := r.clk.t.Add(d); r.clk.t.Before(end); {
		r.clk.t = r.clk.t.Add(50 * time.Millisecond)
		for _, id := range ids {
			r.nodes[id].Tick()
		}
		r.pump()
	}
}

func TestIndirectProbeKeepsMemberAliveWhenDirectLinkIsCut(t *testing.T) {
	r := newRouter(t, "a", "b", "h")
	r.meet()
	r.blocked[[2]string{"a", "b"}] = true // a cannot reach b; h can reach both
	r.advance(60 * time.Second)
	if m, _ := r.nodes["a"].State("b"); m.State != StateAlive {
		t.Fatalf("a believes b is %v although h can reach it", m.State)
	}
	if r.seen[MsgPingReq] == 0 {
		t.Fatal("a never asked h for an indirect probe, so the test did not exercise the path")
	}
}

func TestHelperNacksWhenTargetIsSilentToIt(t *testing.T) {
	r := newRouter(t, "a", "b", "h")
	r.meet()
	r.blocked[[2]string{"a", "b"}] = true
	r.blocked[[2]string{"h", "b"}] = true // b is cut from both a and h
	r.advance(10 * time.Second)
	if r.seen[MsgNack] == 0 {
		t.Fatal("helper never reported that it could not reach b")
	}
	if m, _ := r.nodes["a"].State("b"); m.State == StateAlive {
		t.Fatal("a still trusts b although no path reaches it")
	}
}

func TestLocalHealthRisesOnFailuresAndRecovers(t *testing.T) {
	r := newRouter(t, "a", "b", "c")
	r.meet()
	// everything a sends is lost: it gets no acks at all
	r.blocked[[2]string{"a", "b"}] = true
	r.blocked[[2]string{"a", "c"}] = true
	r.advance(20 * time.Second)
	bad := r.nodes["a"].LocalHealth()
	if bad < 3 {
		t.Fatalf("local health %d after 20s of total packet loss, expected it to climb", bad)
	}
	r.blocked = map[[2]string]bool{}
	r.advance(60 * time.Second)
	if h := r.nodes["a"].LocalHealth(); h >= bad {
		t.Fatalf("local health did not recover: %d then %d", bad, h)
	}
}

func TestDeadProbeRevivesAWronglyDeclaredNode(t *testing.T) {
	r := newRouter(t, "a", "b")
	r.meet()
	a := r.nodes["a"]
	a.mu.Lock()
	a.apply(Update{ID: "b", State: StateDead, Incarnation: 0}, false)
	a.mu.Unlock()
	if m, _ := a.State("b"); m.State != StateDead {
		t.Fatal("setup failed")
	}
	r.advance(30 * time.Second)
	m, _ := a.State("b")
	if m.State != StateAlive || m.Incarnation != 1 {
		t.Fatalf("a sees b as %v inc %d, want alive inc 1", m.State, m.Incarnation)
	}
}

func TestLeaveReachesPeersAndSilencesTheNode(t *testing.T) {
	r := newRouter(t, "a", "b", "c")
	r.meet()
	r.nodes["a"].Leave()
	r.pump()
	for _, id := range []string{"b", "c"} {
		if m, _ := r.nodes[id].State("a"); m.State != StateLeft {
			t.Fatalf("%s sees a as %v", id, m.State)
		}
	}
	before := len(r.queue)
	r.nodes["a"].Tick()
	if len(r.queue) != before {
		t.Fatal("a node that has left kept probing")
	}
}

func TestJoinSyncsBothDirections(t *testing.T) {
	r := newRouter(t, "seed", "x", "newbie")
	seed := r.nodes["seed"]
	seed.mu.Lock()
	seed.apply(Update{ID: "x", State: StateAlive, Incarnation: 4}, false)
	seed.mu.Unlock()
	if err := r.nodes["newbie"].Join(context.Background(), []string{"seed"}); err != nil {
		t.Fatal(err)
	}
	if m, ok := r.nodes["newbie"].State("x"); !ok || m.Incarnation != 4 {
		t.Fatalf("newbie did not learn x from the seed: %+v %v", m, ok)
	}
	if _, ok := seed.State("newbie"); !ok {
		t.Fatal("seed did not learn the newcomer")
	}
}

func TestJoinFailsWhenNoSeedAnswers(t *testing.T) {
	r := newRouter(t, "seed", "newbie")
	r.blocked[[2]string{"newbie", "seed"}] = true
	if err := r.nodes["newbie"].Join(context.Background(), []string{"seed"}); err == nil {
		t.Fatal("join succeeded through a blocked link")
	}
	if err := r.nodes["newbie"].Join(context.Background(), nil); err == nil {
		t.Fatal("join with no seeds should be an error")
	}
}

func TestRestartedNodeOutbidsItsOwnDeathRecord(t *testing.T) {
	r := newRouter(t, "seed", "x")
	seed := r.nodes["seed"]
	seed.mu.Lock()
	seed.apply(Update{ID: "x", State: StateAlive, Incarnation: 6}, false)
	seed.apply(Update{ID: "x", State: StateDead, Incarnation: 6}, false)
	seed.mu.Unlock()
	// x restarted with no memory: incarnation 0
	if err := r.nodes["x"].Join(context.Background(), []string{"seed"}); err != nil {
		t.Fatal(err)
	}
	if inc := r.nodes["x"].Incarnation(); inc != 7 {
		t.Fatalf("restarted node incarnation %d, want 7", inc)
	}
	r.advance(10 * time.Second)
	if m, _ := seed.State("x"); m.State != StateAlive || m.Incarnation != 7 {
		t.Fatalf("seed sees x as %v inc %d", m.State, m.Incarnation)
	}
}

func TestPacketsStayWithinTheSizeBudget(t *testing.T) {
	r := newRouter(t, "a", "b")
	a := r.nodes["a"]
	a.mu.Lock()
	for i := 0; i < 400; i++ {
		a.apply(Update{ID: "member-" + string(rune('a'+i%26)) + string(rune('a'+i/26)), State: StateAlive}, true)
	}
	a.mu.Unlock()
	r.advance(5 * time.Second)
	for _, p := range r.queue {
		if len(p.data) > a.cfg.MaxPacketSize {
			t.Fatalf("packet of %d bytes", len(p.data))
		}
	}
	if r.seen[MsgPing] == 0 {
		t.Fatal("no traffic")
	}
}

func FuzzDecode(f *testing.F) {
	seedMsg, _ := json.Marshal(&Message{Type: MsgPing, Seq: 1, From: "a", Updates: []Update{{ID: "b", State: StateAlive}}})
	f.Add(seedMsg)
	f.Add([]byte(`{"t":4,"u":[{"i":"x","s":2,"n":18446744073709551615}]}`))
	f.Fuzz(func(t *testing.T, data []byte) {
		n := newFuzzNode()
		n.HandlePacket(data)
		n.HandleSync(data)
	})
}

func newFuzzNode() *Node {
	cfg := DefaultConfig("fuzz")
	n, _ := New(cfg, &nullTransport{})
	return n
}
