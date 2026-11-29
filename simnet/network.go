// Package simnet is an in-memory network and clock for running a whole
// cluster of swim nodes in one goroutine. Time is virtual, packet loss and
// latency come from a seeded random source, and links can be cut in one
// direction only, so the same seed always produces the same run.
package simnet

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand"
	"time"

	"github.com/VirkUsman/gossip-membership/swim"
)

var epoch = time.Unix(1_700_000_000, 0)

type link struct{ from, to string }

// Stats counts datagrams.
type Stats struct {
	Sent, Dropped, Delivered int
}

// Network is the simulated network plus the virtual clock.
type Network struct {
	seed   int64
	rng    *rand.Rand
	nowNs  int64
	events eventHeap
	seq    uint64

	hosts map[string]*Host
	order []*Host

	loss     float64
	linkLoss map[link]float64
	blocked  map[link]bool
	latMin   time.Duration
	latMax   time.Duration

	// TickInterval is how often each node's Tick runs.
	TickInterval time.Duration
	// NewConfig builds the config for a host; Now, Rand and Go are filled in.
	NewConfig func(id string) swim.Config
	// OnEvent sees every membership event from every node.
	OnEvent func(swim.Event)

	Stats Stats
}

// New creates a network. The seed fixes loss, latency, tick phases and every
// node's random choices.
func New(seed int64) *Network {
	n := &Network{
		seed:         seed,
		rng:          rand.New(rand.NewSource(seed)),
		hosts:        map[string]*Host{},
		linkLoss:     map[link]float64{},
		blocked:      map[link]bool{},
		latMin:       time.Millisecond,
		latMax:       5 * time.Millisecond,
		TickInterval: 50 * time.Millisecond,
	}
	n.NewConfig = func(id string) swim.Config { return swim.DefaultConfig(id) }
	return n
}

// Now is the virtual time.
func (n *Network) Now() time.Time { return epoch.Add(time.Duration(n.nowNs)) }

// Elapsed is virtual time since the network was created.
func (n *Network) Elapsed() time.Duration { return time.Duration(n.nowNs) }

func (n *Network) at(d time.Duration, fn func()) {
	n.seq++
	n.events.schedule(&event{at: n.nowNs + int64(d), seq: n.seq, fn: fn})
}

// SetLoss sets the probability that any datagram is dropped.
func (n *Network) SetLoss(p float64) { n.loss = p }

// SetLinkLoss sets the drop probability for one direction of one link,
// replacing the global loss for it.
func (n *Network) SetLinkLoss(from, to string, p float64) { n.linkLoss[link{from, to}] = p }

// SetLatency sets the uniform one-way delay range.
func (n *Network) SetLatency(min, max time.Duration) { n.latMin, n.latMax = min, max }

// Block drops everything sent from one node to another. The reverse
// direction is untouched, which is how an asymmetric partition is made.
func (n *Network) Block(from, to string) { n.blocked[link{from, to}] = true }

// Unblock reopens one direction.
func (n *Network) Unblock(from, to string) { delete(n.blocked, link{from, to}) }

// Partition cuts every link between the two groups in both directions.
func (n *Network) Partition(a, b []string) {
	for _, x := range a {
		for _, y := range b {
			n.Block(x, y)
			n.Block(y, x)
		}
	}
}

// Heal removes every block and every per-link loss.
func (n *Network) Heal() {
	n.blocked = map[link]bool{}
	n.linkLoss = map[link]float64{}
}

func (n *Network) lossFor(from, to string) float64 {
	if p, ok := n.linkLoss[link{from, to}]; ok {
		return p
	}
	return n.loss
}

func (n *Network) deliver(from, to string, pkt []byte) {
	n.Stats.Sent++
	if n.blocked[link{from, to}] || n.rng.Float64() < n.lossFor(from, to) {
		n.Stats.Dropped++
		return
	}
	lat := n.latMin
	if n.latMax > n.latMin {
		lat += time.Duration(n.rng.Int63n(int64(n.latMax - n.latMin)))
	}
	buf := append([]byte(nil), pkt...)
	n.at(lat, func() {
		h := n.hosts[to]
		if h == nil || !h.up {
			n.Stats.Dropped++
			return
		}
		n.Stats.Delivered++
		h.Node.HandlePacket(buf)
	})
}

// Host is one simulated machine running one node.
type Host struct {
	ID   string
	Node *swim.Node
	net  *Network
	up   bool
	gen  int
}

// Up reports whether the host is running.
func (h *Host) Up() bool { return h.up }

// Send implements swim.Transport.
func (h *Host) Send(to string, pkt []byte) error {
	if !h.up {
		return errors.New("simnet: host is down")
	}
	h.net.deliver(h.ID, to, pkt)
	return nil
}

// Sync implements swim.Transport. A stream needs both directions, and it
// completes instantly: the reliable exchange is not what is being tested.
func (h *Host) Sync(_ context.Context, to string, req []byte) ([]byte, error) {
	d := h.net.hosts[to]
	if !h.up || d == nil || !d.up || h.net.blocked[link{h.ID, to}] || h.net.blocked[link{to, h.ID}] {
		return nil, fmt.Errorf("simnet: %s unreachable from %s", to, h.ID)
	}
	resp := d.Node.HandleSync(req)
	if resp == nil {
		return nil, errors.New("simnet: peer refused sync")
	}
	return resp, nil
}

func (n *Network) rngFor(id string) *rand.Rand {
	h := fnv.New64a()
	_, _ = h.Write([]byte(id))
	return rand.New(rand.NewSource(n.seed*1_000_003 + int64(h.Sum64()&0x7fffffff)))
}

// Add starts a new host. It knows nobody until Join is called on its Node.
func (n *Network) Add(id string) *Host {
	h := n.hosts[id]
	if h == nil {
		h = &Host{ID: id, net: n}
		n.hosts[id] = h
		n.order = append(n.order, h)
	}
	h.gen++
	h.up = true
	cfg := n.NewConfig(id)
	cfg.ID = id
	cfg.Now = n.Now
	cfg.Rand = n.rngFor(fmt.Sprintf("%s#%d", id, h.gen))
	cfg.Go = func(f func()) { f() }
	cfg.OnEvent = func(e swim.Event) {
		if n.OnEvent != nil {
			n.OnEvent(e)
		}
	}
	node, err := swim.New(cfg, h)
	if err != nil {
		panic(err)
	}
	h.Node = node
	gen := h.gen
	var tick func()
	tick = func() {
		if !h.up || h.gen != gen {
			return
		}
		h.Node.Tick()
		n.at(n.TickInterval, tick)
	}
	n.at(time.Duration(n.rng.Int63n(int64(n.TickInterval))), tick)
	return h
}

// Host returns a host by ID.
func (n *Network) Host(id string) *Host { return n.hosts[id] }

// Hosts returns every host ever added, in the order added.
func (n *Network) Hosts() []*Host { return n.order }

// Live returns the hosts that are up.
func (n *Network) Live() []*Host {
	var out []*Host
	for _, h := range n.order {
		if h.up {
			out = append(out, h)
		}
	}
	return out
}

// Crash stops a host without any goodbye.
func (n *Network) Crash(id string) {
	if h := n.hosts[id]; h != nil {
		h.up = false
	}
}

// Leave has a host announce its departure and then go quiet.
func (n *Network) Leave(id string) {
	if h := n.hosts[id]; h != nil && h.up {
		h.Node.Leave()
		h.up = false
	}
}

// Restart brings a host back with a fresh node: same address, no memory, so
// incarnation zero. The caller joins it to the cluster.
func (n *Network) Restart(id string) *Host {
	h := n.hosts[id]
	if h == nil {
		return n.Add(id)
	}
	h.up = false
	return n.Add(id)
}

// RunFor advances the clock by d, running every event on the way.
func (n *Network) RunFor(d time.Duration) {
	end := n.nowNs + int64(d)
	n.runTo(end)
}

func (n *Network) runTo(end int64) {
	for {
		e := n.events.peek()
		if e == nil || e.at > end {
			break
		}
		n.events.next()
		if e.at > n.nowNs {
			n.nowNs = e.at
		}
		e.fn()
	}
	if end > n.nowNs {
		n.nowNs = end
	}
}

// RunUntil advances in TickInterval steps until cond holds or max has passed.
// It returns the virtual time that elapsed and whether cond was met.
func (n *Network) RunUntil(max time.Duration, cond func() bool) (time.Duration, bool) {
	start := n.nowNs
	deadline := start + int64(max)
	for {
		if cond() {
			return time.Duration(n.nowNs - start), true
		}
		if n.nowNs >= deadline {
			return time.Duration(n.nowNs - start), false
		}
		n.runTo(n.nowNs + int64(n.TickInterval))
	}
}
