package swim

import (
	"context"
	"time"
)

// Run drives Tick from a real-time ticker until ctx is cancelled. Packets
// still have to be fed to HandlePacket by the transport. The simulator does
// not use Run; it schedules Tick itself on the virtual clock.
func (n *Node) Run(ctx context.Context) {
	t := time.NewTicker(n.cfg.ProbeTimeout / 5)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			n.Tick()
		}
	}
}
