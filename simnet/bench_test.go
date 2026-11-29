package simnet_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/VirkUsman/gossip-membership/simnet"
	"github.com/VirkUsman/gossip-membership/swim"
)

var benchSizes = []int{10, 50, 100}

// One round is one probe interval, 1s of virtual time with the defaults, so
// "rounds" and "virtual seconds" are the same number here. Time is measured
// in 50ms steps (the simulator's tick), so each figure has that resolution.
const round = time.Second

type stat struct{ sum, max float64 }

// quietNet is a network whose nodes run no periodic anti-entropy, so the
// numbers are the probe and piggyback path alone.
func quietNet(seed int64) *simnet.Network {
	net := simnet.New(seed)
	net.NewConfig = func(id string) swim.Config {
		c := swim.DefaultConfig(id)
		c.SyncInterval = 0
		return c
	}
	return net
}

func (s *stat) add(v float64) {
	s.sum += v
	if v > s.max {
		s.max = v
	}
}

// BenchmarkCrashConvergence: bootstrap a cluster, crash one node with no
// goodbye, and count the rounds until every live node lists it as dead.
// Each iteration uses a different seed (1, 2, 3, ...).
func BenchmarkCrashConvergence(b *testing.B) {
	for _, size := range benchSizes {
		b.Run(fmt.Sprintf("nodes=%d", size), func(b *testing.B) {
			var rounds, pkts stat
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				net := quietNet(int64(i + 1))
				if _, err := net.Bootstrap(size, 5*time.Minute); err != nil {
					b.Fatal(err)
				}
				victim := simnet.Name(size - 1)
				net.Crash(victim)
				before := net.Stats.Sent
				b.StartTimer()
				d, ok := net.RunUntil(10*time.Minute, func() bool { return net.AllSee([]string{victim}, swim.StateDead) })
				b.StopTimer()
				if !ok {
					b.Fatalf("seed %d: not detected within 10 minutes", i+1)
				}
				r := float64(d) / float64(round)
				rounds.add(r)
				pkts.add(float64(net.Stats.Sent-before) / float64(size-1) / r)
			}
			n := float64(b.N)
			b.ReportMetric(rounds.sum/n, "rounds-mean")
			b.ReportMetric(rounds.max, "rounds-max")
			b.ReportMetric(pkts.sum/n, "pkts/node/round")
		})
	}
}

// BenchmarkJoinConvergence: bootstrap a cluster, add one node that joins
// through a single seed, and count the rounds until every node knows it.
// The seed learns it at once through the TCP sync; the rest learn by gossip.
func BenchmarkJoinConvergence(b *testing.B) {
	for _, size := range benchSizes {
		b.Run(fmt.Sprintf("nodes=%d", size), func(b *testing.B) {
			var rounds stat
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				net := quietNet(int64(i + 1))
				if _, err := net.Bootstrap(size, 5*time.Minute); err != nil {
					b.Fatal(err)
				}
				newcomer := simnet.Name(size)
				b.StartTimer()
				h := net.Add(newcomer)
				if err := h.Node.Join(context.Background(), []string{simnet.Name(size / 2)}); err != nil {
					b.Fatal(err)
				}
				d, ok := net.RunUntil(10*time.Minute, func() bool { return net.AllSee([]string{newcomer}, swim.StateAlive) && len(h.Node.Members()) == size+1 })
				b.StopTimer()
				if !ok {
					b.Fatalf("seed %d: join not known everywhere within 10 minutes", i+1)
				}
				rounds.add(float64(d) / float64(round))
			}
			b.ReportMetric(rounds.sum/float64(b.N), "rounds-mean")
			b.ReportMetric(rounds.max, "rounds-max")
		})
	}
}
