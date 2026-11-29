// Command gossipd runs one membership node: UDP for probes and gossip, TCP
// for the full state sync used when joining.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/VirkUsman/gossip-membership/swim"
	"github.com/VirkUsman/gossip-membership/transport"
)

func main() {
	var (
		bind     = flag.String("bind", "127.0.0.1:7946", "address for UDP and TCP; port 0 picks a free one")
		join     = flag.String("join", "", "comma-separated seed addresses to join")
		interval = flag.Duration("probe-interval", time.Second, "protocol period")
		timeout  = flag.Duration("probe-timeout", 250*time.Millisecond, "wait for a direct ack before asking helpers")
		indirect = flag.Int("indirect", 3, "helpers asked to ping a member that missed its direct probe")
		report   = flag.Duration("report", 10*time.Second, "how often to print the member table; 0 turns it off")
	)
	flag.Parse()
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)

	tr, err := transport.Listen(*bind)
	if err != nil {
		log.Fatal(err)
	}
	cfg := swim.DefaultConfig(tr.Addr())
	cfg.ProbeInterval = *interval
	cfg.ProbeTimeout = *timeout
	cfg.IndirectChecks = *indirect
	cfg.OnEvent = func(e swim.Event) {
		log.Printf("%s: %s is %s (incarnation %d)", e.Observer, e.ID, e.State, e.Incarnation)
	}
	node, err := swim.New(cfg, tr)
	if err != nil {
		log.Fatal(err)
	}
	tr.Start(node)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *join != "" {
		jctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := node.Join(jctx, strings.Split(*join, ","))
		cancel()
		if err != nil {
			log.Printf("join failed, running alone until someone joins us: %v", err)
		}
	}
	log.Printf("listening on %s", tr.Addr())

	if *report > 0 {
		go func() {
			t := time.NewTicker(*report)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					printTable(node)
				}
			}
		}()
	}

	node.Run(ctx)

	log.Print("leaving")
	node.Leave()
	time.Sleep(2 * cfg.ProbeTimeout) // let the goodbye datagrams leave
	_ = tr.Close()
}

func printTable(n *swim.Node) {
	var b strings.Builder
	for _, m := range n.Members() {
		fmt.Fprintf(&b, "  %-22s %-8s inc=%d\n", m.ID, m.State, m.Incarnation)
	}
	log.Printf("members (%d up):\n%s", n.NumUp(), b.String())
}
