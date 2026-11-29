package swim

import "time"

type probe struct {
	target       string
	seq          uint32
	start        time.Time
	timeoutAt    time.Time
	endAt        time.Time
	indirectSent bool
	acked        bool
	nacks        int
	expected     int
}

type relay struct {
	origin   string
	origSeq  uint32
	deadline time.Time
}
