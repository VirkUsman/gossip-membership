# gossip-membership

SWIM-style cluster membership and failure detection in Go, standard library only. It ships as a library (`swim`), an in-memory network simulator for testing it (`simnet`), a UDP/TCP transport (`transport`), and a small daemon (`cmd/gossipd`).

Every member probes one other member per protocol period. A member that misses its probe is asked about through k helpers, then suspected, then declared dead unless it refutes. News about members rides on the probe traffic itself.

## What is in it

| Piece | Where | Notes |
|---|---|---|
| Membership table and merge rules | `swim/node.go` | SWIM override rules on (state, incarnation). Updates about ourselves are refuted by outbidding them |
| Probing | `swim/probe.go` | Shuffled round-robin target order, direct ping, then `ping-req` through k random helpers, with `nack` replies from helpers |
| Suspicion | `swim/suspicion.go` | Timer floor scales with log10(cluster size). Starts at 6x the floor and shrinks as independent members confirm the accusation (Lifeguard) |
| Local health | `swim/probe.go` | Lifeguard-style score: failed probes, missing nacks and refutations slow the node's own probing down, acks speed it back up |
| Dissemination | `swim/queue.go` | One pending update per member, sent at most `4 * ceil(log10(n+1))` times, least-sent first, packed to fit `MaxPacketSize` (1400 bytes) |
| Join and anti-entropy | `swim/sync.go` | Full table push/pull over TCP on join and on a timer. A leaving node announces `left` |
| Partition recovery | `swim/sync.go` | Dead members stay in the table for `DeadRetention` and one is pinged every few seconds with our verdict attached, so the other half of a healed partition can refute it |
| Transport interface | `swim/config.go` | `Send` (datagram) and `Sync` (reliable exchange). `transport.UDP` and `simnet.Host` implement it |
| Simulator | `simnet/` | Virtual clock, seeded random loss and latency, one-way link blocks, crash/restart/leave. One goroutine, so a seed reproduces a run exactly |
| Daemon | `cmd/gossipd` | `-bind`, `-join`, `-probe-interval`; logs every state change, prints the table, leaves on SIGTERM |

A `Node` is a passive state machine: the owner calls `Tick()` several times per probe interval and passes datagrams to `HandlePacket`. Time and randomness come from `Config.Now` and `Config.Rand`, which is what lets the simulator run a hundred nodes on a virtual clock.

## Run it

```
go test -race ./...                 # everything, including the real-UDP smoke test
go test ./simnet -v                 # simulator scenarios with their logged numbers
go build -o gossipd ./cmd/gossipd

./gossipd -bind 127.0.0.1:7946
./gossipd -bind 127.0.0.1:7947 -join 127.0.0.1:7946
./gossipd -bind 127.0.0.1:7948 -join 127.0.0.1:7946
```

Stop one of them with Ctrl-C and the others log it as `left`; kill -9 one and they log `suspect` and then `dead`.

## Measured results

All numbers below come from runs on one machine: Apple M1 Max, macOS, Go 1.27.1. The cluster is simulated (`simnet`), so times are virtual. One round is one probe interval, 1 s with the defaults, so "rounds" and virtual seconds are the same number. The simulator advances in 50 ms steps, which is the resolution of every figure. Latency is uniform 1 to 5 ms one way, loss is independent per packet, and the TCP state sync is instant.

### Convergence

```
go test ./simnet -run xxx -bench . -benchtime=50x
```

Each iteration builds a fresh cluster with seed 1, 2, 3, ... 50, lets it settle, then injects one event.

| Nodes | Crash: rounds until every live node says dead (mean / max) | Join: rounds until every node knows the newcomer (mean / max) | Packets per node per round |
|---|---|---|---|
| 10 | 8.4 / 12.0 | 2.5 / 3.05 | 2.5 |
| 50 | 15.0 / 24.0 | 4.3 / 8.0 | 2.1 |
| 100 | 19.5 / 39.0 | 4.7 / 5.0 | 2.0 |

Crash detection time is mostly the suspicion timer, not dissemination. The floor is `4 * max(1, log10 n)` rounds (4.0, 6.8 and 8.0 for these sizes) and the timer starts at six times that, so how fast it falls depends on how many other members probe the victim and add their accusations. Join is fast because the seed learns the newcomer from the TCP sync and the rest learn by piggyback. Packet cost stays at about one ping and one ack per node per round at every size.

The benchmarks switch anti-entropy off (`SyncInterval = 0`), so these figures are the probe and piggyback path alone. The maximum is a single seed, and the spread between mean and maximum is wide: at 100 nodes one seed needed 39 rounds because few members happened to probe the victim early, so the suspicion timer shrank slowly.

### False positives under packet loss

```
go test ./simnet -v -run 'Loss|Indirect'
```

30 nodes, 300 rounds, seed 11, loss applied to every packet after the cluster has settled. "Suspicions" counts every observer's transition to suspect for a node that is actually up. "Death verdicts" counts every observer's transition to dead for a node that is up.

| Loss per packet | Suspicions | Death verdicts on live nodes |
|---|---|---|
| 5% | 177 | 0 |
| 10% | 1,275 | 0 |
| 20% | 8,142 | 10 (0.0011 per node-round) |
| 30% | 7,574 | 684 (0.0760 per node-round) |

At 10% loss, asking three helpers instead of none cut suspicions from 15,567 to 1,275, a factor of 12.2. The tests assert zero death verdicts up to 10% and a rate below 1% per node-round at 20%. The 30% row is logged and not asserted: plain SWIM with these timers does give up on live nodes at that loss, and the table says so.

### Scenarios

| Scenario | Result (seeded, from the test log) |
|---|---|
| Crash of one node at 5, 20, 50 nodes | all live nodes agree it is dead after 6.2, 10.0 and 14.0 rounds, and no other node is wrongly dead |
| Suspected node refutes | its outgoing packets are dropped for 3 rounds, it is suspected, it bumps its incarnation, and nobody declares it dead. The same silence without the refutation ends in a death verdict |
| Symmetric partition, 10 + 10 nodes | each side declares the other dead; 15 rounds after the heal every node lists every node as alive |
| One-way blocks between two pairs | no death verdicts in 5 minutes, because indirect probes find another path |
| One whole group unable to send | the rest declares it dead, and it rejoins after the link is repaired |
| Churn, 30 nodes, 120 rounds | 26 to 31 crashes, 12 to 14 leaves, 23 to 26 restarts and 17 to 26 new nodes across three seeds; the live nodes agree on exactly the live set 6.95, 9.05 and 54.05 rounds after the churn stops |
| Same seed twice | identical event trace (SHA-256 over every membership event with its time); a different seed gives a different one |

### Real UDP

`transport/smoke_test.go` starts five daemons on `127.0.0.1` with random ports, 100 ms probe interval and 40 ms probe timeout. In one run on this machine they all knew each other 208 ms after the last join, the survivors declared a stopped daemon dead 614 ms after it stopped, and a daemon that called `Leave` showed as `left` on the others. That is one run with short timers on loopback, not a benchmark. The test closes every socket when it ends.

### Tests

`go test -race ./...` reports 51 passing tests: 43 top-level plus 8 subtests of the merge-rule table. There is also a fuzz target for the packet decoder and state-sync handler (`go test ./swim -run xxx -fuzz FuzzDecode`), which ran for 15 s locally with no failures.

## Design decisions

- **Passive node, injected clock.** The protocol is a function of `Tick` and `HandlePacket`, not of goroutines and timers. That is what makes the simulator exact and the failure tests repeatable, and it keeps the race detector useful on the real transport, where several goroutines call in.
- **Incarnation outbids, it never negates.** A suspect or dead statement about us at incarnation i is answered with an alive statement at i+1. A restarted node that comes back at incarnation 0 learns its old record from the join sync and outbids it the same way, so no persistent storage is needed.
- **Failed probes count as confirmations.** The first version only raised a suspicion when the target was still alive in the local table. Members that already held the target as suspect through gossip then never added their own accusation, so no timer ever shortened and detection took 27 rounds at 5, 20 and 50 nodes. Counting every failed probe of a suspect as a confirmation brought it to 6.2, 10.0 and 11.0 rounds in that run.
- **A datagram from a stranger adds the stranger.** With anti-entropy off, seed 15 of a 10-node bootstrap left one node permanently unaware of another: the newcomer's announcement ran out of retransmits before reaching it, and it never probed a member it did not know. The benchmark run exposed this, since it failed to bootstrap at all. Any packet from an unknown sender now adds it as alive, and `TestClusterFormsFromGossipAloneAcrossSeeds` runs 60 seeds.
- **State sync does not re-gossip.** What a seed returns on join is already being spread by the seed, so the joiner merges it without queueing it. The seed does queue what the joiner sent, which is how a join reaches the cluster.
- **Datagrams are JSON.** It is larger than a binary format, and the size budget accounts for that. It keeps the wire readable while the protocol is being tested.

## Limits

- No authentication or encryption. Anyone who can send a datagram to a node can add members or accuse them. Do not expose it on an untrusted network.
- A partition that lasts longer than `DeadRetention` (5 minutes by default) is not healed by the dead-member pings, because the entries are gone. Calling `Join` again, or the periodic sync reaching a member that still knows the other side, is what repairs that.
- The simulator models loss, delay and one-way blocks. It does not model reordering beyond what random latency causes, duplication, corruption, or CPU limits, and the TCP sync always succeeds instantly unless a link is blocked.
- Everything measured here is at 100 nodes or fewer, on one machine. Nothing was run on a real multi-host cluster.
- There is no packet compression, no multi-datacenter awareness, and no user-data piggybacking.
- At 30% packet loss the detector wrongly declares live nodes dead (table above). Raising `SuspicionMult` or `IndirectChecks` trades slower detection for fewer false verdicts; that trade was not tuned here.

## Reading list

- Das, Gupta, Motivala, "SWIM: Scalable Weakly-consistent Infection-style Process Group Membership Protocol", 2002.
- Dadgar, Phillips, Currey, "Lifeguard: Local Health Awareness for More Accurate Failure Detection", 2018.
