# swim-lifeguard

A failure detector and membership protocol written from scratch in Python: SWIM, the three
Lifeguard extensions, and push-pull anti-entropy. The same protocol code runs in a
deterministic fault-injection simulator and over real UDP sockets.

Consul, Nomad and Serf all depend on this protocol family to answer one question: which
machines in the cluster are up? The hard part is not noticing a crash. It is not accusing a
healthy machine because the accuser itself is overloaded. This project measures how well each
part of the protocol handles that.

## Results

All numbers come from [`scripts/run_experiments.py`](scripts/run_experiments.py), are stored in
[`reports/`](reports), and are simulated: 10 runs of 300 s per cell (5 for scaling), the same
faults for every variant at a given seed. The tables below are generated from the reports, and
CI fails if they differ.

### Slow nodes: false accusations

64 nodes, of which 4 process every incoming packet late. Cells count incidents in 10 runs where
a **healthy** node was declared dead (lower is better).

<!-- table:slow -->
| Mean extra delay | 0.5 s | 1 s | 2 s | 4 s | 8 s |
|---|---:|---:|---:|---:|---:|
| SWIM | 0 | 90 | 175 | 190 | 595 |
| SWIM + buddy | 0 | 86 | 176 | 182 | 564 |
| SWIM + dynamic suspicion | 2 | 29 | 15 | 14 | 14 |
| SWIM + health multiplier | 0 | 0 | 1 | 0 | 78 |
| Lifeguard (all three) | 0 | 0 | 0 | 1 | 7 |
| Heartbeat, 5 s timeout | 0 | 0 | 0 | 5 | 556 |
| Heartbeat, 9 s timeout | 0 | 0 | 0 | 0 | 0 |
<!-- /table -->

![False positives with slow nodes](docs/slow_nodes.png)

- With a 2 s delay, SWIM wrongly kills healthy nodes 175 times and Lifeguard never does.
- The health multiplier does most of the work up to 4 s. At 8 s it is not enough by itself (78),
  and adding the other parts brings it down to 7.
- The buddy system alone changes almost nothing here.
- Every simulated crash was detected in every variant. At 2 s, the median time to first
  detection is 8.67 s for Lifeguard and 8.80 s for SWIM.
- **The simple baseline is more accurate.** All-to-all heartbeats with a 9 s timeout, which
  detect crashes about as fast (8.40 s), made no mistakes in this test. They pay for that in traffic:
  61.92 packets per node per second, against 15.33 for Lifeguard at 2 s. (That is itself well
  above Lifeguard's quiet-cluster load below, because every refutation has to be gossiped.)

### Scaling: message load

1% packet loss, 3 crashes per run.

<!-- table:scaling -->
| Cluster | Packets/node/s | Bytes/node/s | First detection, median s | Everyone knows, median s | Crashes detected |
|---|---:|---:|---:|---:|---:|
| 16 nodes, SWIM | 2.12 | 55 | 6.63 | 6.87 | 15/15 |
| 16 nodes, Heartbeat, 5 s timeout | 13.45 | 323 | 4.47 | 5.32 | 15/15 |
| 16 nodes, Lifeguard (all three) | 2.23 | 61 | 6.36 | 6.52 | 15/15 |
| 64 nodes, SWIM | 2.31 | 61 | 8.75 | 9.07 | 15/15 |
| 64 nodes, Heartbeat, 5 s timeout | 61.38 | 1473 | 4.07 | 5.37 | 15/15 |
| 64 nodes, Lifeguard (all three) | 2.42 | 67 | 8.88 | 9.23 | 15/15 |
| 256 nodes, SWIM | 2.42 | 66 | 11.66 | 12.11 | 15/15 |
| 256 nodes, Heartbeat, 5 s timeout | 253.36 | 6081 | 3.84 | 5.35 | 15/15 |
| 256 nodes, Lifeguard (all three) | 2.56 | 74 | 11.66 | 12.04 | 15/15 |
<!-- /table -->

![Scaling](docs/scaling.png)

This is the reason to use SWIM: its load per node stays nearly flat, while heartbeats grow
linearly. At 256 nodes a heartbeat node sends 253.36 packets per second and a Lifeguard node
2.56.

### Packet loss

Incidents in 10 runs, no slow nodes.

<!-- table:loss -->
| Packet loss | 0% | 5% | 10% | 20% |
|---|---:|---:|---:|---:|
| SWIM | 0 | 5 | 65 | 921 |
| Lifeguard (all three) | 0 | 3 | 58 | 98 |
| Heartbeat, 5 s timeout | 0 | 2 | 77 | 2653 |
| Heartbeat, 9 s timeout | 0 | 0 | 0 | 6 |
<!-- /table -->

![Packet loss](docs/packet_loss.png)

Lifeguard makes little difference up to 10% loss (58 incidents against 65) and helps clearly
only at 20% (98 against 921). The remaining errors have one cause. In **every** Lifeguard false
positive in these reports, the accused node had already refuted the suspicion, but the accuser
had not received the refutation. Each update is sent 8 times per node at this cluster size, so
gossip misses a given node with probability of about e^(-8 x (1 - loss)).

### Push-pull: repairing what gossip missed

Faults for 180 s, then 120 s of clean network. "Wrong views" are (observer, running node) pairs
where the observer still believes the node is dead at the end, totalled over 10 runs.

<!-- table:push_pull -->
| Variant | Wrong views left, after 20% loss | Wrong views left, after slow nodes | Incidents, 20% loss | Bytes/node/s, 20% loss |
|---|---:|---:|---:|---:|
| SWIM | 71 | 15 | 486 | 1433 |
| SWIM + push-pull | 0 | 0 | 374 | 1578 |
| Lifeguard | 79 | 1 | 129 | 1119 |
| Lifeguard + push-pull | 0 | 0 | 34 | 1266 |
<!-- /table -->

![Push-pull](docs/push_pull.png)

Without anti-entropy some wrong views never heal, because nobody has a reason to repeat old news.
Exchanging the full state with one random member every 30 s removed all of them.

## How it works

```
             every period: pick next member T from a shuffled list
                                   |
                              ping T ----ack----> T is alive
                                   | no ack in 0.5 s
                     ask 3 others to ping T (ping-req)
                                   | no ack by end of period
                                   v
   ALIVE ----------------------> SUSPECT ----- timeout -----> DEAD
     ^                              |
     +--- T hears it, raises its ---+
          incarnation and gossips "alive"
```

Membership updates are not broadcast. They ride on the ping and ack packets that are sent
anyway, plus a few small gossip packets.

| Extension | Idea |
|---|---|
| Local health multiplier | A node that keeps missing acks assumes *it* is the problem and slows its own probing by up to 8x |
| Dynamic suspicion | The timeout starts at 6x the minimum and shrinks as independent members confirm the suspicion |
| Buddy system | A ping to a suspected node always carries the suspicion, so it can refute at once |
| Push-pull | Full state exchange with a random member; a remote "dead" only counts as "suspect" |

```
                     +----------------------------+
  packets, timers -->|  SwimNode (no I/O, no      |--> Send / SetTimer / Notify
                     |  clock, injected RNG)      |
                     +----------------------------+
                        ^                      ^
            +-----------+---------+   +--------+------------+
            | Simulator           |   | UdpAgent            |
            | virtual clock, loss,|   | asyncio sockets,    |
            | slow nodes, pauses, |   | JSON datagrams      |
            | partitions, crashes |   |                     |
            +---------------------+   +---------------------+
```

## Setup and use

Python 3.11 or 3.12. The protocol, simulator and UDP agent use only the standard library;
matplotlib and pytest are for charts and tests.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python -m swimlab demo --nodes 6 --kill 2       # real UDP cluster, kills one node
python -m swimlab sim --nodes 64 --slow 4 --delay 2 --protocol swim
python -m swimlab sim --nodes 64 --slow 4 --delay 2 --protocol lifeguard
```

A cluster across terminals:

```bash
python -m swimlab agent --name a --port 7946
python -m swimlab agent --name b --port 7947 --join 127.0.0.1:7946
```

Tests and experiments:

```bash
python -m pytest
python scripts/run_experiments.py            # about 4 minutes on 10 cores; --quick for a smoke test
python scripts/make_charts.py
python scripts/make_tables.py
```

## Project structure

```
swimlab/
  node.py        the protocol: probing, suspicion, gossip, Lifeguard, push-pull
  config.py      timing parameters and the suspicion timeout formula
  messages.py    packets, membership updates, actions
  sim.py         discrete-event simulator with fault injection
  baseline.py    all-to-all heartbeat detector
  metrics.py     detection latency, false positives, stale views
  transport.py   asyncio UDP runtime
  codec.py       JSON wire format
  cli.py         demo, agent and sim commands
scripts/         experiments, charts, README tables
tests/           protocol, simulator and UDP tests
reports/         raw and summarised results
```

[WALKTHROUGH.md](WALKTHROUGH.md) explains the design in detail.

## Limitations

- The results are simulations with one latency model and one kind of slow node. They show how the
  variants compare under these faults, not what a production cluster would see.
- The detector follows memberlist's LAN defaults but is not wire-compatible with it, and was not
  benchmarked against it.
- Packets are neither authenticated nor encrypted. Anyone who can reach the port can declare a
  node dead, so run it only on a trusted network.
- After a partition that outlasts the suspicion timeout, the two halves do not find each other
  again by themselves; a node has to rejoin. Serf adds a reconnect loop for this.
- There is no graceful leave message, and dead members are never removed from memory.
- Byte counts are estimates (24 bytes per packet and 32 per update), not the JSON size.

## References

- Das, Gupta, Motivala: [SWIM: Scalable Weakly-consistent Infection-style Process Group Membership Protocol](https://www.cs.cornell.edu/projects/Quicksilver/public_pdfs/SWIM.pdf), 2002
- Dadgar, Phillips, Currey: [Lifeguard: Local Health Awareness for More Accurate Failure Detection](https://arxiv.org/abs/1707.00788), 2017
- [hashicorp/memberlist](https://github.com/hashicorp/memberlist), whose LAN defaults are used here

## License

MIT
