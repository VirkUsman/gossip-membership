package swim

import (
	"math"
	"time"
)

// suspicionBounds returns the shortest and longest time a suspect gets to
// refute. The floor grows with log10 of the cluster size, because a larger
// cluster needs more rounds for the suspicion to reach the suspect and for
// the refutation to come back. The ceiling is a multiple of the floor.
func suspicionBounds(mult, maxMult, n int, interval time.Duration) (min, max time.Duration) {
	scale := math.Max(1, math.Log10(math.Max(1, float64(n))))
	min = time.Duration(float64(mult) * scale * float64(interval))
	max = time.Duration(maxMult) * min
	return min, max
}

// suspicion tracks one suspected member. The timer starts at the ceiling and
// shrinks toward the floor as independent members confirm the accusation:
// many accusers raise confidence that the member really is unreachable, so
// there is less reason to wait (the Lifeguard dynamic suspicion timeout).
type suspicion struct {
	start     time.Time
	min, max  time.Duration
	k         int // confirmations that bring the timer to its floor
	confirmed map[string]struct{}
}

func newSuspicion(start time.Time, from string, min, max time.Duration, k int) *suspicion {
	s := &suspicion{start: start, min: min, max: max, k: k, confirmed: map[string]struct{}{}}
	s.confirmed[from] = struct{}{}
	return s
}

// confirm records an accuser and reports whether it was new.
func (s *suspicion) confirm(from string) bool {
	if _, ok := s.confirmed[from]; ok {
		return false
	}
	s.confirmed[from] = struct{}{}
	return true
}

// timeout is the current length of the timer. The first accuser does not
// count as a confirmation.
func (s *suspicion) timeout() time.Duration {
	c := len(s.confirmed) - 1
	if s.k < 1 || c >= s.k {
		return s.min
	}
	frac := math.Log(float64(c)+1) / math.Log(float64(s.k)+1)
	d := time.Duration(float64(s.max) - frac*float64(s.max-s.min))
	if d < s.min {
		d = s.min
	}
	return d
}

func (s *suspicion) deadline() time.Time { return s.start.Add(s.timeout()) }
