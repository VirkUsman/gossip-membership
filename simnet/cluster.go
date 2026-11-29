package simnet

import (
	"context"
	"fmt"
	"time"

	"github.com/VirkUsman/gossip-membership/swim"
)

// Name returns the ID Bootstrap gives to the i-th node.
func Name(i int) string { return fmt.Sprintf("n%d", i) }

// Bootstrap adds count nodes, each joining through n0, and runs the clock
// until every node lists every other as alive. It returns the elapsed
// virtual time or an error if the cluster did not form within max.
func (n *Network) Bootstrap(count int, max time.Duration) (time.Duration, error) {
	for i := 0; i < count; i++ {
		h := n.Add(Name(i))
		if i > 0 {
			if err := h.Node.Join(context.Background(), []string{Name(0)}); err != nil {
				return 0, err
			}
		}
	}
	d, ok := n.RunUntil(max, func() bool { return n.AllSee(n.IDs(), swim.StateAlive) })
	if !ok {
		return d, fmt.Errorf("simnet: %d nodes did not converge within %v", count, max)
	}
	return d, nil
}

// IDs lists every live host.
func (n *Network) IDs() []string {
	var out []string
	for _, h := range n.Live() {
		out = append(out, h.ID)
	}
	return out
}

// AllSee reports whether every live host believes every id in ids is in
// state st. A host is not asked about itself.
func (n *Network) AllSee(ids []string, st swim.State) bool {
	for _, h := range n.Live() {
		for _, id := range ids {
			if id == h.ID {
				continue
			}
			m, ok := h.Node.State(id)
			if !ok || m.State != st {
				return false
			}
		}
	}
	return true
}

// AllSeeDown reports whether every live host believes every id is dead or
// has left (or has already forgotten it).
func (n *Network) AllSeeDown(ids []string) bool {
	for _, h := range n.Live() {
		for _, id := range ids {
			if id == h.ID {
				continue
			}
			if m, ok := h.Node.State(id); ok && !m.State.Down() {
				return false
			}
		}
	}
	return true
}

// AgreeOnLive reports whether every live host has exactly the live set as
// its up-members and every other known member down.
func (n *Network) AgreeOnLive() bool {
	live := map[string]bool{}
	for _, h := range n.Live() {
		live[h.ID] = true
	}
	for _, h := range n.Live() {
		for _, m := range h.Node.Members() {
			if m.State.Down() == live[m.ID] {
				return false
			}
		}
		for id := range live {
			if _, ok := h.Node.State(id); !ok {
				return false
			}
		}
	}
	return true
}
