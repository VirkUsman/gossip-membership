package swim

import (
	"context"
	"math/rand"
	"testing"
	"time"
)

type nullTransport struct{ sent []string }

func (t *nullTransport) Send(to string, _ []byte) error { t.sent = append(t.sent, to); return nil }
func (t *nullTransport) Sync(context.Context, string, []byte) ([]byte, error) {
	return nil, context.DeadlineExceeded
}

type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time { return c.t }

func newTestNode(t *testing.T, id string, clk *fakeClock) *Node {
	t.Helper()
	cfg := DefaultConfig(id)
	cfg.Now = clk.now
	cfg.Rand = rand.New(rand.NewSource(1))
	cfg.Go = func(f func()) { f() }
	n, err := New(cfg, &nullTransport{})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func stateOf(t *testing.T, n *Node, id string) Member {
	t.Helper()
	m, ok := n.State(id)
	if !ok {
		t.Fatalf("%s unknown", id)
	}
	return m
}

func TestMergeRules(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1000, 0)}
	type step struct {
		u    Update
		want State
		inc  uint64
	}
	cases := []struct {
		name  string
		steps []step
	}{
		{"alive higher incarnation wins", []step{
			{Update{ID: "x", State: StateAlive, Incarnation: 1}, StateAlive, 1},
			{Update{ID: "x", State: StateAlive, Incarnation: 0}, StateAlive, 1},
			{Update{ID: "x", State: StateAlive, Incarnation: 3}, StateAlive, 3},
		}},
		{"suspect needs same or newer incarnation", []step{
			{Update{ID: "x", State: StateAlive, Incarnation: 2}, StateAlive, 2},
			{Update{ID: "x", State: StateSuspect, Incarnation: 1, From: "y"}, StateAlive, 2},
			{Update{ID: "x", State: StateSuspect, Incarnation: 2, From: "y"}, StateSuspect, 2},
		}},
		{"alive at same incarnation does not clear suspicion", []step{
			{Update{ID: "x", State: StateAlive, Incarnation: 2}, StateAlive, 2},
			{Update{ID: "x", State: StateSuspect, Incarnation: 2, From: "y"}, StateSuspect, 2},
			{Update{ID: "x", State: StateAlive, Incarnation: 2}, StateSuspect, 2},
			{Update{ID: "x", State: StateAlive, Incarnation: 3}, StateAlive, 3},
		}},
		{"dead overrides suspect and only a newer alive revives", []step{
			{Update{ID: "x", State: StateAlive, Incarnation: 0}, StateAlive, 0},
			{Update{ID: "x", State: StateSuspect, Incarnation: 0, From: "y"}, StateSuspect, 0},
			{Update{ID: "x", State: StateDead, Incarnation: 0}, StateDead, 0},
			{Update{ID: "x", State: StateSuspect, Incarnation: 5, From: "z"}, StateDead, 0},
			{Update{ID: "x", State: StateAlive, Incarnation: 0}, StateDead, 0},
			{Update{ID: "x", State: StateAlive, Incarnation: 1}, StateAlive, 1},
		}},
		{"left is final until a newer incarnation", []step{
			{Update{ID: "x", State: StateAlive, Incarnation: 4}, StateAlive, 4},
			{Update{ID: "x", State: StateLeft, Incarnation: 4}, StateLeft, 4},
			{Update{ID: "x", State: StateDead, Incarnation: 9}, StateLeft, 4},
			{Update{ID: "x", State: StateAlive, Incarnation: 5}, StateAlive, 5},
		}},
		{"stale dead for an unknown member creates nothing", []step{
			{Update{ID: "ghost", State: StateDead, Incarnation: 1}, 0, 0},
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			n := newTestNode(t, "self", clk)
			for i, s := range c.steps {
				n.mu.Lock()
				n.apply(s.u, true)
				n.mu.Unlock()
				id := s.u.ID
				if s.want == 0 {
					if _, ok := n.State(id); ok {
						t.Fatalf("step %d: %s should not exist", i, id)
					}
					continue
				}
				got := stateOf(t, n, id)
				if got.State != s.want || got.Incarnation != s.inc {
					t.Fatalf("step %d: got %v/%d want %v/%d", i, got.State, got.Incarnation, s.want, s.inc)
				}
			}
		})
	}
}

func TestSelfRefutesSuspicionAndDeath(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1000, 0)}
	n := newTestNode(t, "self", clk)
	n.mu.Lock()
	n.apply(Update{ID: "self", State: StateSuspect, Incarnation: 0, From: "y"}, true)
	n.mu.Unlock()
	if n.Incarnation() != 1 {
		t.Fatalf("incarnation %d, want 1", n.Incarnation())
	}
	if n.LocalHealth() != 1 {
		t.Fatalf("a refutation should cost local health, got %d", n.LocalHealth())
	}
	// stale accusation: no second bump
	n.mu.Lock()
	n.apply(Update{ID: "self", State: StateSuspect, Incarnation: 0, From: "z"}, true)
	n.mu.Unlock()
	if n.Incarnation() != 1 {
		t.Fatalf("stale suspicion bumped incarnation to %d", n.Incarnation())
	}
	// a dead record from a previous life with a high incarnation
	n.mu.Lock()
	n.apply(Update{ID: "self", State: StateDead, Incarnation: 7}, true)
	n.mu.Unlock()
	if n.Incarnation() != 8 {
		t.Fatalf("incarnation %d, want 8", n.Incarnation())
	}
}

func TestEventsFireOnTransitions(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1000, 0)}
	var got []State
	cfg := DefaultConfig("self")
	cfg.Now = clk.now
	cfg.OnEvent = func(e Event) { got = append(got, e.State) }
	n, _ := New(cfg, &nullTransport{})
	n.mu.Lock()
	n.apply(Update{ID: "x", State: StateAlive}, true)
	n.apply(Update{ID: "x", State: StateSuspect, From: "y"}, true)
	n.apply(Update{ID: "x", State: StateDead}, true)
	evs := n.takeEvents()
	n.mu.Unlock()
	n.flush(evs)
	want := []State{StateAlive, StateSuspect, StateDead}
	if len(got) != 3 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("events %v want %v", got, want)
	}
	if n.NumUp() != 1 {
		t.Fatalf("NumUp %d, want 1 after x died", n.NumUp())
	}
}

func TestMalformedUpdatesAreIgnored(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1000, 0)}
	n := newTestNode(t, "self", clk)
	n.mu.Lock()
	for _, u := range []Update{{ID: "", State: StateAlive}, {ID: "x", State: 0}, {ID: "x", State: 9}} {
		if n.apply(u, true) {
			t.Errorf("accepted %+v", u)
		}
	}
	n.mu.Unlock()
	if len(n.Members()) != 1 {
		t.Fatalf("table grew from malformed input: %+v", n.Members())
	}
}
