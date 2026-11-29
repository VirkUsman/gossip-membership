package swim

import "fmt"

// State is what one node believes about a member.
type State uint8

const (
	// StateAlive means the member answered, or someone vouched for it.
	StateAlive State = iota + 1
	// StateSuspect means a probe failed and the member has until its
	// suspicion timer fires to refute.
	StateSuspect
	// StateDead means the suspicion timer fired or a peer said so.
	StateDead
	// StateLeft means the member announced a graceful departure.
	StateLeft
)

func (s State) String() string {
	switch s {
	case StateAlive:
		return "alive"
	case StateSuspect:
		return "suspect"
	case StateDead:
		return "dead"
	case StateLeft:
		return "left"
	}
	return fmt.Sprintf("state(%d)", uint8(s))
}

// Down reports whether the state means the member is not part of the cluster.
func (s State) Down() bool { return s == StateDead || s == StateLeft }

// Update is one statement about a member. It is the unit of gossip, of
// full-state sync and of the retransmit queue.
type Update struct {
	ID          string `json:"i"`
	State       State  `json:"s"`
	Incarnation uint64 `json:"n"`
	// From names the accuser on a Suspect update, so independent
	// confirmations can be counted.
	From string `json:"f,omitempty"`
}

func (u Update) valid() bool {
	return u.ID != "" && u.State >= StateAlive && u.State <= StateLeft
}

// Member is a snapshot of one entry in the membership table.
type Member struct {
	ID          string
	State       State
	Incarnation uint64
}

// Event is delivered to Config.OnEvent whenever a member changes state.
type Event struct {
	ID          string
	State       State
	Incarnation uint64
	// Observer is the node that saw the change.
	Observer string
}
