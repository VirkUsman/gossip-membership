package simnet_test

import (
	"testing"
	"time"

	"github.com/VirkUsman/gossip-membership/simnet"
	"github.com/VirkUsman/gossip-membership/swim"
)

func names(from, to int) []string {
	var out []string
	for i := from; i < to; i++ {
		out = append(out, simnet.Name(i))
	}
	return out
}

func seesDown(net *simnet.Network, observers, targets []string) bool {
	for _, o := range observers {
		for _, id := range targets {
			if m, ok := net.Host(o).Node.State(id); !ok || !m.State.Down() {
				return false
			}
		}
	}
	return true
}

func TestPartitionHeals(t *testing.T) {
	net := simnet.New(5)
	if _, err := net.Bootstrap(20, 3*time.Minute); err != nil {
		t.Fatal(err)
	}
	a, b := names(0, 10), names(10, 20)
	net.Partition(a, b)
	if _, ok := net.RunUntil(3*time.Minute, func() bool { return seesDown(net, a, b) && seesDown(net, b, a) }); !ok {
		t.Fatal("each side should have declared the other dead")
	}
	net.Heal()
	d, ok := net.RunUntil(3*time.Minute, func() bool { return net.AllSee(net.IDs(), swim.StateAlive) })
	if !ok {
		t.Fatal("cluster did not re-merge after the partition healed")
	}
	t.Logf("re-merged %v after the heal", d)
}

// A cannot be heard by B, but A hears B. Indirect probes through the rest of
// the cluster must keep both of them alive in everyone's table.
func TestAsymmetricPartitionKeepsEveryoneAlive(t *testing.T) {
	net := simnet.New(9)
	if _, err := net.Bootstrap(15, 3*time.Minute); err != nil {
		t.Fatal(err)
	}
	var deaths int
	net.OnEvent = func(e swim.Event) {
		if e.State == swim.StateDead {
			deaths++
		}
	}
	net.Block("n1", "n2") // n2 never receives from n1
	net.Block("n4", "n3") // and the other way round for another pair
	net.RunFor(5 * time.Minute)
	if deaths != 0 {
		t.Fatalf("%d death verdicts although every node stayed reachable through others", deaths)
	}
	if !net.AllSee(net.IDs(), swim.StateAlive) {
		t.Fatal("tables disagree about who is alive")
	}
}

// One whole group goes deaf in one direction: its packets reach nobody, while
// it still hears everyone. Both sides end up convinced the other is gone,
// then must recover when the link is repaired.
func TestOneWayGroupPartitionRecovers(t *testing.T) {
	net := simnet.New(13)
	if _, err := net.Bootstrap(16, 3*time.Minute); err != nil {
		t.Fatal(err)
	}
	mute, rest := names(0, 5), names(5, 16)
	for _, m := range mute {
		for _, r := range rest {
			net.Block(m, r)
		}
	}
	if _, ok := net.RunUntil(3*time.Minute, func() bool { return seesDown(net, rest, mute) }); !ok {
		t.Fatal("the rest of the cluster never gave up on the muted group")
	}
	net.Heal()
	if _, ok := net.RunUntil(3*time.Minute, func() bool { return net.AllSee(net.IDs(), swim.StateAlive) }); !ok {
		t.Fatal("muted group did not rejoin after the link was repaired")
	}
}
