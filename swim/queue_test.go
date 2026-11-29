package swim

import "testing"

func TestRetransmitLimitScalesWithLog(t *testing.T) {
	cases := []struct{ mult, n, want int }{
		{4, 1, 4}, {4, 9, 4}, {4, 10, 8}, {4, 99, 8}, {4, 100, 12}, {4, 1000, 16}, {0, 50, 1},
	}
	for _, c := range cases {
		if got := retransmitLimit(c.mult, c.n); got != c.want {
			t.Errorf("retransmitLimit(%d,%d)=%d want %d", c.mult, c.n, got, c.want)
		}
	}
}

func always(Update) bool { return true }

func TestQueueBoundsRetransmits(t *testing.T) {
	q := newBroadcastQueue()
	q.add(Update{ID: "a", State: StateAlive})
	sent := 0
	for i := 0; i < 20; i++ {
		sent += len(q.take(5, always))
	}
	if sent != 5 {
		t.Fatalf("update sent %d times, limit is 5", sent)
	}
	if q.len() != 0 {
		t.Fatalf("queue should be empty, has %d", q.len())
	}
}

func TestQueueNewerUpdateReplacesOlder(t *testing.T) {
	q := newBroadcastQueue()
	q.add(Update{ID: "a", State: StateSuspect, Incarnation: 1})
	q.take(5, always)
	q.add(Update{ID: "a", State: StateAlive, Incarnation: 2})
	got := q.take(5, always)
	if len(got) != 1 || got[0].Incarnation != 2 {
		t.Fatalf("got %+v", got)
	}
}

func TestQueueFavoursLeastTransmitted(t *testing.T) {
	q := newBroadcastQueue()
	q.add(Update{ID: "old"})
	q.take(10, always) // old has been sent once
	q.add(Update{ID: "new"})
	one := func() func(Update) bool {
		n := 0
		return func(Update) bool { n++; return n <= 1 }
	}
	got := q.take(10, one())
	if len(got) != 1 || got[0].ID != "new" {
		t.Fatalf("fresh update should go first, got %+v", got)
	}
}
