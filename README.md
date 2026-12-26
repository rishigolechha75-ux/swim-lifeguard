# swim-lifeguard

How does a cluster of machines find out that one of them has died?

The easy way is for everyone to message everyone else, every second. That's fine for ten machines. For
256 it's a lot of traffic. SWIM is the well-known alternative: each machine checks on one other at a
time, and news travels along with those checks. Consul and Nomad are built on it.

SWIM has a weakness. A machine that is merely busy reads its replies late, decides that everyone else
is dead, and tells the whole cluster. Lifeguard is a set of three fixes for that, from HashiCorp.

This is both of them, written from scratch in Python, with a simulator to find out how much each fix
helps. The same protocol code also runs over real UDP.

## Try it

Python 3.11 or 3.12.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python -m swimlab demo --nodes 6 --kill 2      # start six real nodes, kill one, watch the rest notice
```

Then compare the two in the simulator, with 4 of 64 nodes running slow:

```bash
python -m swimlab sim --nodes 64 --slow 4 --delay 2 --protocol swim
python -m swimlab sim --nodes 64 --slow 4 --delay 2 --protocol lifeguard
```

Or start a cluster by hand, one node per terminal:

```bash
python -m swimlab agent --name a --port 7946
python -m swimlab agent --name b --port 7947 --join 127.0.0.1:7946
```

## How it works

Once a second, a node pings the next member on a shuffled list. If there's no answer, it asks three
others to try, in case only its own connection is bad. If they get nothing either, it announces that
the member is *suspect*. The suspect has a few seconds to say "I'm here". If it doesn't, it's declared
dead.

Lifeguard adds:

- **Doubt yourself first.** A node that keeps missing replies assumes the problem is at its own end,
  and slows its checks by up to 8 times.
- **Wait for agreement.** One accuser has to wait a long time. The wait gets shorter as others
  independently agree.
- **Tell the suspect.** A ping to a suspected node always says that it's suspected, so it can answer
  straight away.

There's also an optional push-pull, where two random nodes compare their full lists every 30 seconds.

## What the simulator says

Each cell covers 10 runs of 300 simulated seconds (5 runs for the cluster sizes), with every version
given the same faults.

### Slow machines

64 nodes, 4 of them reading their messages late. How many times was a *healthy* node declared dead?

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

With a 2 second delay, SWIM gets it wrong 175 times and Lifeguard never does. Self-doubt (the health
multiplier) does nearly all of that. Only at 8 seconds does it need the other parts too. Telling the
suspect (the buddy system) made almost no difference on its own.

Real crashes are still noticed as quickly: 8.67 s, against 8.80 s for SWIM.

Look at the last row, though. Plain heartbeats with a 9 second timeout made no mistakes at all. If your
cluster is small, use those.

### Bigger clusters

This is why you'd bother with SWIM.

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

At 256 nodes, each one sends 253 packets a second with heartbeats, and fewer than 3 with SWIM or
Lifeguard. The price is time: about 12 seconds to notice a crash rather than 4.

### Lost packets

Healthy nodes declared dead, with no slow machines:

<!-- table:loss -->
| Packet loss | 0% | 5% | 10% | 20% |
|---|---:|---:|---:|---:|
| SWIM | 0 | 5 | 65 | 921 |
| Lifeguard (all three) | 0 | 3 | 58 | 98 |
| Heartbeat, 5 s timeout | 0 | 2 | 77 | 2653 |
| Heartbeat, 9 s timeout | 0 | 0 | 0 | 6 |
<!-- /table -->

![Packet loss](docs/packet_loss.png)

Up to 10% loss, Lifeguard hardly helps. The reports show why: every time it got one wrong, the accused
node *had* already answered, and the answer never reached the accuser. Each piece of news is sent 8
times and then forgotten, so now and then somebody misses it.

### Comparing lists

That is what push-pull is for. Here the network misbehaves for 180 seconds and then has 120 clean
seconds to recover. "Wrong views left" counts nodes that still think a running node is dead.

<!-- table:push_pull -->
| Variant | Wrong views left, after 20% loss | Wrong views left, after slow nodes | Incidents, 20% loss | Bytes/node/s, 20% loss |
|---|---:|---:|---:|---:|
| SWIM | 71 | 15 | 486 | 1433 |
| SWIM + push-pull | 0 | 0 | 374 | 1578 |
| Lifeguard | 79 | 1 | 129 | 1119 |
| Lifeguard + push-pull | 0 | 0 | 34 | 1266 |
<!-- /table -->

![Push-pull](docs/push_pull.png)

Without it some mistakes are never put right, because nobody repeats old news. With it they all were.

## Run the tests and experiments

```bash
python -m pytest
python scripts/run_experiments.py      # about 4 minutes on 10 cores, or --quick
python scripts/make_charts.py
python scripts/make_tables.py          # writes the tables above from reports/
```

## What to keep in mind

- These are simulations, with one model of a slow machine and one of network delay. They compare the
  versions with each other. They don't predict what your cluster will do.
- **Nothing is encrypted or signed.** Anyone who can reach the port can declare a node dead. Keep it on
  a network you trust.
- It uses the default settings of HashiCorp's
  [memberlist](https://github.com/hashicorp/memberlist), but can't talk to it, and the two haven't been
  compared.
- If the network splits for long enough, the two halves don't find each other again without a rejoin.
- Nodes can't leave politely, and dead ones are never forgotten.
- Byte counts are estimates, not the size of the JSON that is really sent.

## Finding your way around

`swimlab/node.py` is the protocol, and the place to start. It has no sockets and no clock in it, which
is how the simulator (`sim.py`) and the UDP version (`transport.py`) can share it. `baseline.py` is the
heartbeat version and `metrics.py` does the counting.

[WALKTHROUGH.md](WALKTHROUGH.md) covers the less obvious parts.

MIT licensed.
