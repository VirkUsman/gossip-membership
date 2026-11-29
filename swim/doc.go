// Package swim implements SWIM-style cluster membership and failure
// detection: round-robin probing, indirect probes through k helpers,
// incarnation numbers with refutation, suspicion timers that scale with the
// cluster size (with Lifeguard-style confirmations and local health), and
// piggybacked dissemination with a bounded retransmit count per update.
//
// A Node is a passive state machine. The owner feeds it datagrams with
// HandlePacket, calls Tick often (a few times per probe interval), and gives
// it a Transport. Time comes from Config.Now, so a simulator can run a whole
// cluster on a virtual clock with a seeded random source and get the same
// result every run.
package swim
