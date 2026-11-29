package simnet_test

import (
	"testing"
	"time"

	"github.com/VirkUsman/gossip-membership/simnet"
	"github.com/VirkUsman/gossip-membership/swim"
)

// A node whose outgoing packets are lost for a few rounds gets suspected,
// hears the accusation, and must clear its name with a higher incarnation
// before the suspicion timer runs out.
func TestSuspectedNodeRefutesWithHigherIncarnation(t *testing.T) {
	net := simnet.New(3)
	if _, err := net.Bootstrap(20, 3*time.Minute); err != nil {
		t.Fatal(err)
	}
	victim := simnet.Name(7)
	var deaths, suspects int
	net.OnEvent = func(e swim.Event) {
		if e.ID == victim && e.Observer != victim {
			switch e.State {
			case swim.StateDead:
				deaths++
			case swim.StateSuspect:
				suspects++
			}
		}
	}
	for _, h := range net.Live() {
		if h.ID != victim {
			net.Block(victim, h.ID) // it can hear, but nobody hears it
		}
	}
	net.RunFor(3 * time.Second)
	for _, h := range net.Live() {
		net.Unblock(victim, h.ID)
	}
	if _, ok := net.RunUntil(time.Minute, func() bool {
		return net.Host(victim).Node.Incarnation() > 0 && net.AllSee([]string{victim}, swim.StateAlive)
	}); !ok {
		t.Fatalf("victim never cleared its name: incarnation %d", net.Host(victim).Node.Incarnation())
	}
	if suspects == 0 {
		t.Fatal("scenario never produced a suspicion, so it proved nothing")
	}
	if deaths != 0 {
		t.Fatalf("victim was declared dead %d times despite refuting", deaths)
	}
	for _, h := range net.Live() {
		m, _ := h.Node.State(victim)
		if h.ID != victim && m.Incarnation != net.Host(victim).Node.Incarnation() {
			t.Errorf("%s sees incarnation %d, victim is at %d", h.ID, m.Incarnation, net.Host(victim).Node.Incarnation())
		}
	}
}

// Without a refutation the same silence ends in a death verdict, which is
// what makes the test above meaningful.
func TestSilenceWithoutRefutationEndsInDeath(t *testing.T) {
	net := simnet.New(3)
	if _, err := net.Bootstrap(20, 3*time.Minute); err != nil {
		t.Fatal(err)
	}
	victim := simnet.Name(7)
	for _, h := range net.Live() {
		if h.ID != victim {
			net.Block(victim, h.ID)
		}
	}
	if _, ok := net.RunUntil(2*time.Minute, func() bool {
		for _, h := range net.Live() {
			if h.ID == victim {
				continue
			}
			if m, _ := h.Node.State(victim); m.State != swim.StateDead {
				return false
			}
		}
		return true
	}); !ok {
		t.Fatal("a node nobody can hear was never declared dead")
	}
}
