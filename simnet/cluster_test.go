package simnet_test

import (
	"testing"
	"time"

	"github.com/VirkUsman/gossip-membership/simnet"
)

func TestClusterForms(t *testing.T) {
	for _, size := range []int{2, 5, 20} {
		net := simnet.New(1)
		d, err := net.Bootstrap(size, 2*time.Minute)
		if err != nil {
			t.Fatalf("size %d: %v", size, err)
		}
		t.Logf("size %d converged after %v virtual time", size, d)
	}
}

// With anti-entropy off, a cluster must still form from the join syncs and
// piggybacked updates alone. Seed 15 at 10 nodes used to leave n4 permanently
// unaware of n6: its join announcement ran out of retransmits before reaching n4.
func TestClusterFormsFromGossipAloneAcrossSeeds(t *testing.T) {
	for seed := int64(1); seed <= 60; seed++ {
		net := quietNet(seed)
		if _, err := net.Bootstrap(10, 2*time.Minute); err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
	}
}
