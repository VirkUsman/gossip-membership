package transport_test

import (
	"context"
	"testing"
	"time"

	"github.com/VirkUsman/gossip-membership/swim"
	"github.com/VirkUsman/gossip-membership/transport"
)

type daemon struct {
	node   *swim.Node
	tr     *transport.UDP
	cancel context.CancelFunc
	done   chan struct{}
}

func (d *daemon) stop() {
	d.cancel()
	<-d.done
	_ = d.tr.Close()
}

func startDaemon(t *testing.T) *daemon {
	t.Helper()
	tr, err := transport.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := swim.DefaultConfig(tr.Addr())
	cfg.ProbeInterval = 100 * time.Millisecond
	cfg.ProbeTimeout = 40 * time.Millisecond
	cfg.SuspicionMult = 2
	cfg.DeadProbeInterval = 500 * time.Millisecond
	cfg.SyncInterval = 0
	node, err := swim.New(cfg, tr)
	if err != nil {
		t.Fatal(err)
	}
	tr.Start(node)
	ctx, cancel := context.WithCancel(context.Background())
	d := &daemon{node: node, tr: tr, cancel: cancel, done: make(chan struct{})}
	go func() { defer close(d.done); node.Run(ctx) }()
	return d
}

func waitFor(t *testing.T, what string, limit time.Duration, cond func() bool) time.Duration {
	t.Helper()
	start := time.Now()
	for time.Since(start) < limit {
		if cond() {
			return time.Since(start)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", limit, what)
	return 0
}

func sees(d *daemon, id string, st swim.State) bool {
	m, ok := d.node.State(id)
	return ok && m.State == st
}

// Five daemons on loopback with random ports: they join over TCP, find each
// other over UDP, notice a silent death, and hear a graceful leave.
func TestFiveDaemonsOverLoopback(t *testing.T) {
	var ds []*daemon
	t.Cleanup(func() {
		for _, d := range ds {
			d.stop()
		}
	})
	for i := 0; i < 5; i++ {
		ds = append(ds, startDaemon(t))
	}
	seed := ds[0].tr.Addr()
	for _, d := range ds[1:] {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := d.node.Join(ctx, []string{seed}); err != nil {
			cancel()
			t.Fatalf("join: %v", err)
		}
		cancel()
	}
	took := waitFor(t, "all five to know all five", 10*time.Second, func() bool {
		for _, a := range ds {
			for _, b := range ds {
				if a != b && !sees(a, b.tr.Addr(), swim.StateAlive) {
					return false
				}
			}
		}
		return true
	})
	t.Logf("five daemons converged in %v", took)

	// kill one without a goodbye
	victim := ds[4]
	victimAddr := victim.tr.Addr()
	victim.stop()
	took = waitFor(t, "survivors to declare the dead daemon dead", 15*time.Second, func() bool {
		for _, d := range ds[:4] {
			if !sees(d, victimAddr, swim.StateDead) {
				return false
			}
		}
		return true
	})
	t.Logf("crash noticed by all four survivors in %v", took)

	// one leaves politely
	leaver := ds[3]
	leaverAddr := leaver.tr.Addr()
	leaver.node.Leave()
	waitFor(t, "survivors to hear the leave", 10*time.Second, func() bool {
		for _, d := range ds[:3] {
			if !sees(d, leaverAddr, swim.StateLeft) {
				return false
			}
		}
		return true
	})
	ds = ds[:4] // victim already stopped; keep cleanup from stopping it twice
	for _, a := range ds[:3] {
		for _, b := range ds[:3] {
			if a != b && !sees(a, b.tr.Addr(), swim.StateAlive) {
				t.Fatalf("%s lost sight of live daemon %s", a.tr.Addr(), b.tr.Addr())
			}
		}
	}
}
