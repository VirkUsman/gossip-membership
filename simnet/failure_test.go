package simnet_test

import (
	"testing"
	"time"

	"github.com/VirkUsman/gossip-membership/simnet"
	"github.com/VirkUsman/gossip-membership/swim"
)

func TestCrashedNodeIsDeclaredDeadEverywhere(t *testing.T) {
	for _, size := range []int{5, 20, 50} {
		net := simnet.New(7)
		if _, err := net.Bootstrap(size, 3*time.Minute); err != nil {
			t.Fatal(err)
		}
		victim := simnet.Name(size - 1)
		net.Crash(victim)
		d, ok := net.RunUntil(5*time.Minute, func() bool { return net.AllSee([]string{victim}, swim.StateDead) })
		if !ok {
			t.Fatalf("size %d: %s never declared dead everywhere", size, victim)
		}
		// nobody else may have been taken for dead along the way
		if !net.AgreeOnLive() {
			t.Fatalf("size %d: live members disagree after the crash", size)
		}
		t.Logf("size %d: all live nodes agree %s is dead after %v (%.1f rounds)", size, victim, d, d.Seconds())
	}
}
