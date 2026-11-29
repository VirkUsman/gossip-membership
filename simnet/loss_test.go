package simnet_test

import (
	"testing"
	"time"

	"github.com/VirkUsman/gossip-membership/simnet"
	"github.com/VirkUsman/gossip-membership/swim"
)

type falsePositives struct {
	suspicions int // suspect events about nodes that are up
	deaths     int // dead events about nodes that are up
}

// watch counts suspicions and death verdicts passed on nodes that are in
// fact running, as seen by every observer.
func watch(net *simnet.Network) *falsePositives {
	fp := &falsePositives{}
	net.OnEvent = func(e swim.Event) {
		h := net.Host(e.ID)
		if h == nil || !h.Up() || e.Observer == e.ID {
			return
		}
		switch e.State {
		case swim.StateSuspect:
			fp.suspicions++
		case swim.StateDead:
			fp.deaths++
		}
	}
	return fp
}

func runLossy(t *testing.T, size int, loss float64, indirect int, rounds int) *falsePositives {
	t.Helper()
	net := simnet.New(11)
	net.NewConfig = func(id string) swim.Config {
		c := swim.DefaultConfig(id)
		c.IndirectChecks = indirect
		return c
	}
	if _, err := net.Bootstrap(size, 3*time.Minute); err != nil {
		t.Fatal(err)
	}
	fp := watch(net)
	net.SetLoss(loss)
	net.RunFor(time.Duration(rounds) * time.Second)
	return fp
}

func TestNoFalseDeathsUnderModerateLoss(t *testing.T) {
	for _, loss := range []float64{0.05, 0.10} {
		fp := runLossy(t, 30, loss, 3, 300)
		t.Logf("30 nodes, %2.0f%% loss, 300 rounds: %d suspicions, %d false deaths", loss*100, fp.suspicions, fp.deaths)
		if fp.deaths != 0 {
			t.Errorf("loss %.0f%%: %d live nodes were declared dead", loss*100, fp.deaths)
		}
	}
}

// At 20% loss in each direction a plain SWIM probe fails more than a third of
// the time, so some wrong verdicts are expected. The test pins the rate,
// observer-events per node per round, below one percent; the 30% row is only
// logged so the figure in the README can be reproduced.
func TestFalseDeathRateUnderHeavyLoss(t *testing.T) {
	const size, rounds = 30, 300
	for _, loss := range []float64{0.20, 0.30} {
		fp := runLossy(t, size, loss, 3, rounds)
		rate := float64(fp.deaths) / float64(size*rounds)
		t.Logf("%d nodes, %2.0f%% loss, %d rounds: %d suspicions, %d death verdicts on live nodes (%.4f per node-round)", size, loss*100, rounds, fp.suspicions, fp.deaths, rate)
		if loss == 0.20 && rate > 0.01 {
			t.Errorf("false death rate %.4f at 20%% loss", rate)
		}
	}
}

func TestIndirectProbesCutSuspicions(t *testing.T) {
	without := runLossy(t, 30, 0.10, 0, 300)
	with := runLossy(t, 30, 0.10, 3, 300)
	t.Logf("10%% loss, 300 rounds: %d suspicions with k=0, %d with k=3", without.suspicions, with.suspicions)
	if with.suspicions*5 > without.suspicions {
		t.Fatalf("indirect probes should cut suspicions at least fivefold: k=0 %d, k=3 %d", without.suspicions, with.suspicions)
	}
}
