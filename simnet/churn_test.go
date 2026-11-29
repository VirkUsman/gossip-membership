package simnet_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/VirkUsman/gossip-membership/simnet"
	"github.com/VirkUsman/gossip-membership/swim"
)

type churnResult struct {
	trace     string
	settle    time.Duration
	crashes   int
	restarts  int
	joins     int
	leaves    int
	finalLive int
	net       *simnet.Network
}

// runChurn bootstraps 30 nodes, then for 120 rounds crashes, restarts, adds
// and retires nodes at random (never dropping below 12 live), and finally
// lets the cluster settle.
func runChurn(t *testing.T, seed int64) churnResult {
	t.Helper()
	net := simnet.New(seed)
	if _, err := net.Bootstrap(30, 3*time.Minute); err != nil {
		t.Fatal(err)
	}
	h := sha256.New()
	net.OnEvent = func(e swim.Event) {
		fmt.Fprintf(h, "%d|%s|%s|%s|%d\n", net.Elapsed()/time.Millisecond, e.Observer, e.ID, e.State, e.Incarnation)
	}
	rng := rand.New(rand.NewSource(seed))
	res := churnResult{net: net}
	next := 30
	var down []string
	seed0 := func() []string {
		var s []string
		for _, l := range net.Live() {
			s = append(s, l.ID)
		}
		rng.Shuffle(len(s), func(i, j int) { s[i], s[j] = s[j], s[i] })
		if len(s) > 3 {
			s = s[:3]
		}
		return s
	}
	for round := 0; round < 120; round++ {
		live := net.Live()
		switch r := rng.Float64(); {
		case r < 0.25 && len(live) > 12:
			id := live[rng.Intn(len(live))].ID
			net.Crash(id)
			down = append(down, id)
			res.crashes++
		case r < 0.40 && len(live) > 12:
			id := live[rng.Intn(len(live))].ID
			net.Leave(id)
			down = append(down, id)
			res.leaves++
		case r < 0.60 && len(down) > 0:
			i := rng.Intn(len(down))
			id := down[i]
			down = append(down[:i], down[i+1:]...)
			nh := net.Restart(id)
			if err := nh.Node.Join(context.Background(), seed0()); err != nil {
				t.Fatal(err)
			}
			res.restarts++
		case r < 0.75:
			nh := net.Add(simnet.Name(next))
			next++
			if err := nh.Node.Join(context.Background(), seed0()); err != nil {
				t.Fatal(err)
			}
			res.joins++
		}
		net.RunFor(time.Second)
	}
	d, ok := net.RunUntil(5*time.Minute, net.AgreeOnLive)
	if !ok {
		t.Fatalf("seed %d: cluster did not settle within 5 minutes of the churn stopping", seed)
	}
	res.settle = d
	res.finalLive = len(net.Live())
	res.trace = fmt.Sprintf("%x", h.Sum(nil))
	return res
}

func TestChurnSettlesToTheTrueLiveSet(t *testing.T) {
	for _, seed := range []int64{1, 2, 3} {
		r := runChurn(t, seed)
		t.Logf("seed %d: %d crashes, %d leaves, %d restarts, %d new nodes; %d live; agreed %v after churn stopped",
			seed, r.crashes, r.leaves, r.restarts, r.joins, r.finalLive, r.settle)
	}
}

func TestSameSeedSameRun(t *testing.T) {
	a := runChurn(t, 21)
	b := runChurn(t, 21)
	c := runChurn(t, 22)
	if a.trace != b.trace {
		t.Fatal("two runs with the same seed produced different event traces")
	}
	if a.trace == c.trace {
		t.Fatal("different seeds produced the same trace; the seed is not used")
	}
}
