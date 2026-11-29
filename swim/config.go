package swim

import (
	"context"
	"errors"
	"math/rand"
	"time"
)

// Transport moves bytes between nodes. Send is best-effort and must not
// block. Sync is a reliable request/response exchange (TCP in the daemon)
// used to push and pull the full membership table.
type Transport interface {
	Send(to string, pkt []byte) error
	Sync(ctx context.Context, to string, req []byte) ([]byte, error)
}

// Config tunes a Node. Use DefaultConfig and override fields.
type Config struct {
	// ID is the node's identity and also its transport address.
	ID string

	// ProbeInterval is the protocol period: one member is probed per period.
	ProbeInterval time.Duration
	// ProbeTimeout is how long to wait for a direct ack before asking
	// helpers. It must be shorter than ProbeInterval.
	ProbeTimeout time.Duration
	// IndirectChecks is k, the number of helpers asked to ping a member
	// that missed its direct probe.
	IndirectChecks int

	// RetransmitMult times ceil(log10(n+1)) is how many packets one update
	// rides on.
	RetransmitMult int
	// SuspicionMult sets the floor of the suspicion timer, in units of
	// ProbeInterval scaled by log10(n).
	SuspicionMult int
	// SuspicionMaxTimeoutMult is the ceiling as a multiple of the floor.
	SuspicionMaxTimeoutMult int

	// MaxPacketSize bounds every datagram.
	MaxPacketSize int

	// DeadRetention is how long a dead member stays in the table. While it
	// is there the member is still probed now and then, which is what lets
	// the two halves of a healed partition find each other.
	DeadRetention time.Duration
	// DeadProbeInterval is how often one dead member is pinged. Zero turns
	// it off.
	DeadProbeInterval time.Duration
	// SyncInterval is the period of the full-state push/pull with a random
	// member. Zero turns anti-entropy off.
	SyncInterval time.Duration

	// LocalHealthMax caps the Lifeguard local health score. A node whose
	// recent probes keep failing slows its own probing down by up to
	// (LocalHealthMax+1) times. Zero turns local health awareness off.
	LocalHealthMax int

	// Now is the clock. Defaults to time.Now.
	Now func() time.Time
	// Rand is the random source. Defaults to a time-seeded one; give it a
	// fixed seed for reproducible runs.
	Rand *rand.Rand
	// OnEvent is called, outside the node lock, for every state change.
	OnEvent func(Event)
	// Go starts a background function (used for state syncs). Defaults to
	// the go statement; a simulator runs it inline.
	Go func(func())
}

// DefaultConfig returns LAN-style defaults.
func DefaultConfig(id string) Config {
	return Config{
		ID:                      id,
		ProbeInterval:           time.Second,
		ProbeTimeout:            250 * time.Millisecond,
		IndirectChecks:          3,
		RetransmitMult:          4,
		SuspicionMult:           4,
		SuspicionMaxTimeoutMult: 6,
		MaxPacketSize:           1400,
		DeadRetention:           5 * time.Minute,
		DeadProbeInterval:       5 * time.Second,
		SyncInterval:            30 * time.Second,
		LocalHealthMax:          8,
	}
}

func (c *Config) validate() error {
	if c.ID == "" {
		return errors.New("swim: Config.ID is required")
	}
	if c.ProbeInterval <= 0 || c.ProbeTimeout <= 0 || c.ProbeTimeout >= c.ProbeInterval {
		return errors.New("swim: need 0 < ProbeTimeout < ProbeInterval")
	}
	if c.MaxPacketSize < 256 {
		return errors.New("swim: MaxPacketSize below 256 cannot carry a message")
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.Rand == nil {
		c.Rand = rand.New(rand.NewSource(time.Now().UnixNano()))
	}
	if c.Go == nil {
		c.Go = func(f func()) { go f() }
	}
	return nil
}
