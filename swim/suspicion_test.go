package swim

import (
	"testing"
	"time"
)

func TestSuspicionBoundsScaleWithClusterSize(t *testing.T) {
	iv := time.Second
	min10, max10 := suspicionBounds(4, 6, 10, iv)
	min100, _ := suspicionBounds(4, 6, 100, iv)
	min1000, _ := suspicionBounds(4, 6, 1000, iv)
	if min10 != 4*time.Second || max10 != 24*time.Second {
		t.Fatalf("n=10: %v %v", min10, max10)
	}
	if min100 != 8*time.Second || min1000 != 12*time.Second {
		t.Fatalf("n=100 %v n=1000 %v", min100, min1000)
	}
	small, _ := suspicionBounds(4, 6, 3, iv)
	if small != 4*time.Second {
		t.Fatalf("tiny cluster floor should not drop below mult*interval, got %v", small)
	}
}

func TestSuspicionShrinksWithConfirmations(t *testing.T) {
	start := time.Unix(0, 0)
	s := newSuspicion(start, "a", 4*time.Second, 24*time.Second, 3)
	if s.timeout() != 24*time.Second {
		t.Fatalf("no confirmations: %v", s.timeout())
	}
	prev := s.timeout()
	for _, who := range []string{"b", "c", "d"} {
		if !s.confirm(who) {
			t.Fatalf("%s should be new", who)
		}
		if s.timeout() >= prev {
			t.Fatalf("timeout did not shrink: %v then %v", prev, s.timeout())
		}
		prev = s.timeout()
	}
	if s.timeout() != 4*time.Second {
		t.Fatalf("k confirmations should hit the floor, got %v", s.timeout())
	}
	if s.confirm("b") {
		t.Fatal("duplicate confirmation counted")
	}
	if !s.deadline().Equal(start.Add(4 * time.Second)) {
		t.Fatalf("deadline %v", s.deadline())
	}
}

func TestSuspicionZeroKUsesFloor(t *testing.T) {
	s := newSuspicion(time.Unix(0, 0), "a", time.Second, 6*time.Second, 0)
	if s.timeout() != time.Second {
		t.Fatalf("got %v", s.timeout())
	}
}
