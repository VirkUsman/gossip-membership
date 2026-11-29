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
