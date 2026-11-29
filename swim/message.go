package swim

import (
	"encoding/json"
	"errors"
	"fmt"
)

// MsgType is the kind of a datagram.
type MsgType uint8

const (
	MsgPing MsgType = iota + 1
	MsgPingReq
	MsgAck
	MsgNack
)

func (t MsgType) String() string {
	switch t {
	case MsgPing:
		return "ping"
	case MsgPingReq:
		return "ping-req"
	case MsgAck:
		return "ack"
	case MsgNack:
		return "nack"
	}
	return fmt.Sprintf("msg(%d)", uint8(t))
}

// Message is one UDP datagram. Every message carries piggybacked updates.
type Message struct {
	Type MsgType `json:"t"`
	Seq  uint32  `json:"q"`
	From string  `json:"f"`
	// To is the intended recipient, so a datagram that reaches a node that
	// reused the address is ignored.
	To string `json:"o,omitempty"`
	// Target is the member to probe on behalf of the sender (ping-req).
	Target  string   `json:"g,omitempty"`
	Updates []Update `json:"u,omitempty"`
}

// ErrTooLarge is returned when a message cannot fit in the packet budget.
var ErrTooLarge = errors.New("swim: message exceeds packet size")

// Encode marshals a message.
func Encode(m *Message) ([]byte, error) { return json.Marshal(m) }

// Decode parses a datagram.
func Decode(b []byte) (*Message, error) {
	var m Message
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, fmt.Errorf("swim: decode: %w", err)
	}
	if m.Type < MsgPing || m.Type > MsgNack {
		return nil, fmt.Errorf("swim: unknown message type %d", m.Type)
	}
	return &m, nil
}

// updateSize is the encoded size of one update plus its separator.
func updateSize(u Update) int {
	b, _ := json.Marshal(u)
	return len(b) + 1
}

// Pack encodes m and then fills the remaining space with updates. pick is
// called once with a fits function that answers whether one more update still
// fits in maxSize bytes; it must stop at the first update that does not.
// Updates already on m are always kept.
func Pack(m *Message, maxSize int, pick func(fits func(Update) bool) []Update) ([]byte, error) {
	base, err := Encode(m)
	if err != nil {
		return nil, err
	}
	if len(base) > maxSize {
		return nil, ErrTooLarge
	}
	budget := maxSize - len(base)
	if len(m.Updates) == 0 {
		// the "u":[] wrapper costs a few bytes the first time
		budget -= len(`,"u":[]`)
	}
	fits := func(u Update) bool {
		sz := updateSize(u)
		if sz > budget {
			return false
		}
		budget -= sz
		return true
	}
	if pick != nil {
		m.Updates = append(m.Updates, pick(fits)...)
	}
	out, err := Encode(m)
	if err != nil {
		return nil, err
	}
	if len(out) > maxSize {
		return nil, ErrTooLarge
	}
	return out, nil
}
