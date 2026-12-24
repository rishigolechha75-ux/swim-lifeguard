# Walkthrough

A guide to understanding this project well enough to explain and defend it.

## 1. The problem

A cluster needs to know which of its machines are up. A load balancer must stop sending traffic
to a dead server, and a scheduler must restart its jobs elsewhere.

Over a network you cannot tell "crashed" from "slow". All you ever observe is that a reply has
not arrived *yet*. So every failure detector guesses, and is judged on three things:

- **Completeness**: does every real crash get noticed?
- **Accuracy**: how often is a healthy node declared dead?
- **Cost**: how much traffic does it need as the cluster grows?

The obvious design is all-to-all heartbeats: everyone messages everyone each second. It is
complete and, with a generous timeout, accurate. But each node sends n-1 messages per second,
so the cluster total grows with n squared.

**SWIM** (2002) makes the load per node roughly constant. **Lifeguard** (HashiCorp, 2017) fixes a
weakness seen in production: one *overloaded* node reads its replies late, concludes that its
peers are dead, and convinces the whole cluster.

## 2. The protocol

### Probing

Each second, a node takes the next member from a shuffled list and pings it.

1. An ack within 0.5 s means it is alive.
2. Otherwise it asks 3 other members to ping the target (**ping-req**). This covers the case where
   only the direct path is bad.
3. If there is still no ack by the end of the period, the target becomes **suspect**.

The list is a shuffled round robin and not a fresh random choice, so every member is
probed within a bounded time.

### Suspicion and incarnation numbers

A suspect is not dead yet. The suspicion is gossiped, and the accused can answer it. Each node owns
an **incarnation number** that only it may raise. To refute, it gossips "alive, incarnation 1",
which beats "suspect, incarnation 0". Without the number, nobody could tell whether an "alive"
message was older or newer than the suspicion.

The rules, in `SwimNode._apply`:

| Claim | Beats |
|---|---|
| alive, i | anything with incarnation lower than i |
| suspect, i | alive with incarnation i or lower; suspect with lower |
| dead, i | alive or suspect with incarnation i or lower |

If no refutation arrives before the timeout (7.22 s at 64 nodes), the member is declared dead.

### Gossip

Updates are attached to packets that are being sent anyway, at most 8 per packet, least-sent
first. Each node forwards an update `4 * ceil(log10(n + 1))` times, which is 8 at 64 nodes, and
then drops it. This spreads news in logarithmic time, but only with high *probability*. Section 6
shows how much that matters.

### Lifeguard

- **Local health multiplier (LHM)**: a counter from 0 to 7. Missed acks, missing nacks and having to
  refute raise it; successful probes lower it. Probe interval and timeout are multiplied by LHM + 1.
  A struggling node therefore becomes slower to accuse others.
- **Nacks**: a relay that gets no answer says so. If the requester hears neither acks nor nacks,
  the problem is probably at its own end.
- **Dynamic suspicion**: the timeout starts at 6x the minimum and falls to the minimum after 2
  independent confirmations. One confused node cannot kill anyone quickly, while a real crash is
  noticed by several nodes and handled about as fast as before.
- **Buddy system**: a ping to a suspect always includes the suspicion, so the accused hears of it.

### Push-pull

Every 30 s (optional), a node swaps its full member list with a random peer. An incoming "dead"
is treated as "suspect", because it may be stale and the accused deserves a chance to refute.

## 3. Architecture and data flow

`SwimNode` is written **sans-IO**: it has no sockets, no clock and no global randomness. You call
`on_message(now, packet)` or `on_timer(now, token)`, and it returns a list of actions: `Send`,
`SetTimer`, `Notify`. Something else carries them out:

- `Simulator` puts them in a priority queue ordered by virtual time. 300 simulated seconds take
  a few real ones, and the same seed gives the same run every time.
- `UdpAgent` uses `sendto` and `loop.call_later`.

The code measured in the experiments is therefore the code that runs on the network.

One failed probe, step by step: timer `tick` -> `_on_tick` sends PING and sets `probe_timeout` ->
no ack -> `_on_probe_timeout` sends three PING_REQ -> next `tick` calls `_finish_probe` ->
`_apply(SUSPECT)` queues gossip and sets `suspect_timeout` -> either a refutation arrives (`_apply`
removes the suspicion) or `_on_suspect_timeout` applies DEAD.

## 4. File tour

| File | Read it for |
|---|---|
| `swimlab/node.py` | Everything above. Start with `_on_tick`, `_finish_probe` and `_apply` |
| `swimlab/config.py` | Defaults and `suspicion_timeout`, the logarithmic decay formula |
| `swimlab/messages.py` | Packet and action types |
| `swimlab/sim.py` | Event loop, latency, loss, slow receivers, pauses, partitions |
| `swimlab/baseline.py` | Heartbeat detector, with the same interface as `SwimNode` |
| `swimlab/metrics.py` | How observations become numbers. Read the definitions at the top |
| `swimlab/transport.py` | UDP runtime, join retries, address handling |
| `swimlab/codec.py` | JSON encoding and rejection of malformed packets |
| `swimlab/cli.py` | `demo`, `agent`, `sim` |
| `scripts/run_experiments.py` | Experiment grid, parallel runs, bootstrap intervals |
| `scripts/make_tables.py` | Writes the README tables; `--check` runs in CI |
| `tests/test_node.py` | One rule per test; the quickest way to see expected behaviour |
| `tests/test_sim.py` | Whole clusters, including randomised fault schedules |
| `tests/test_transport.py` | Real sockets: crash, restart on a new port, lost joins |

## 5. Design decisions

- **Sans-IO core.** Alternative: write it directly with asyncio. That is shorter, but tests then
  depend on real time and rare races cannot be replayed.
- **A simulator for the evaluation.** 665 runs of 300 s would be 55 hours in real time. The price is
  that results depend on the simulator's model of latency and slowness.
- **"Slow receiver" as the main fault.** The node's timers fire on time but its incoming packets
  are processed late, like a process with a long receive backlog. This is the case that breaks
  SWIM. The simulator also supports full pauses, which the tests use.
- **memberlist's defaults.** Using a real system's published settings avoids tuning values to
  make one variant look good.
- **Two heartbeat timeouts.** Comparing a 5 s heartbeat with a detector that takes 9 s is unfair in
  both directions. The 9 s version matches SWIM's speed, so accuracy can be compared directly.
- **Only the first K confirmations are forwarded.** An earlier version forwarded every one, in plain
  SWIM too. That flooded the 8 update slots per packet and made the baseline behave worse than
  the protocol it was meant to represent.
- **JSON on the wire.** Easy to inspect, but larger and slower than a binary format.

## 6. Reading the evaluation

**Incidents.** `fp_episodes_healthy` counts the first wrong "dead" about a node that everyone
considered up. `fp_events_healthy` counts every observer that says so. An incident with one event is
a single confused observer; one with many events spread through gossip.

**Slow nodes.** SWIM: 175 incidents at 2 s, Lifeguard: 0. The ablation shows why. LHM stops the slow
nodes from *creating* suspicions: healthy nodes are suspected 60 times under Lifeguard against 526653
in SWIM (counted once per observer). Dynamic suspicion does not reduce suspicions, but gives
refutations more time to arrive. At 8 s, LHM's maximum slowdown no longer covers the delay, so both
are needed.

**The missed refutation.** The report field `fp_events_missed_refute` counts wrong declarations where
the victim had *already* refuted. For Lifeguard this is all of them, in every scenario. If each of
64 nodes sends an update 8 times to random targets and a fraction p is lost, a given node hears it
from nobody with probability of about e^(-8(1-p)). At 10% loss that is 0.00075. With 1365
refutations and about 62 observers, it predicts 63 misses; 58 were measured. At 5% it predicts 3 and
3 were measured. At 20% it predicts far too many for Lifeguard (1013 against 101): suspicions then
overlap, and a later refutation repairs an earlier miss before the longer timeout expires. The formula
is a rough estimate, not a proof, but it explains why Lifeguard cannot fix this part and why
push-pull does.

**What not to claim.** Lifeguard is not more accurate than heartbeats: the 9 s heartbeat had 0
incidents in the slow-node test. The honest claim is that Lifeguard gets close to that accuracy at a
small fraction of the traffic. Also, zero incidents in 10 runs means "rare", not "impossible". The
reports include 95% bootstrap intervals for the per-run means.

**Metric pitfall.** An observer that wrongly believed a node dead *before* it crashed never announces
the crash. Counted naively, that looks like a missed detection. `metrics.py` excludes such observers
and reports them as `already_dead`.

## 7. Interview questions

**1. Why not just use heartbeats?**
At 64 nodes they are fine, and in my tests more accurate. Each node sends n-1 packets per second,
though: 253.36 at 256 nodes against 2.56 for Lifeguard. SWIM matters when clusters are large.

**2. What does the indirect probe give you?**
It separates "the target is down" from "my path to the target is down". Three relays have
independent paths, so one bad link does not raise a suspicion.

**3. Why are incarnation numbers needed, and who may change them?**
Gossip arrives in any order. The number orders claims about a node. Only the node itself raises it, so
"alive" at a higher number proves that it was running after the suspicion was made.

**4. What problem does Lifeguard solve?**
An overloaded node reads acks late and accuses healthy peers. Lifeguard makes a node treat its own
missed replies as evidence about itself.

**5. Which Lifeguard component matters most?**
In my ablation the health multiplier: 175 incidents down to 1 at 2 s delay. At 8 s it was left with 78,
and only the combination reached 7. The buddy system alone had almost no effect in this setup.

**6. Does Lifeguard slow down real detection?**
Not measurably here: 8.67 s median against 8.80 s for SWIM at 2 s delay. A real crash is confirmed
independently by several nodes, so the timeout falls to the same minimum.

**7. Why does the suspicion timeout grow with log(n)?**
Gossip takes on the order of log(n) rounds to reach everyone, and the refutation needs that time to
travel. It is also why detection latency rises from 6.36 s at 16 nodes to 11.66 s at 256.

**8. Is this consensus?**
No. Members can disagree for a while, and there is no single agreed list. It is weakly consistent. If
you need one agreed membership, use Raft or Paxos; Consul uses gossip for health and Raft for data.

**9. What happens in a network partition?**
Each side declares the other dead. If it heals before the timeout, refutations repair the views. After
a long partition the sides do not reconnect here, since dead members are no longer contacted.

**10. How does a restarted node rejoin when everyone holds it dead?**
It starts at incarnation 0, which cannot beat "dead at 0". The join reply includes dead members, so it
sees its own death notice, raises its incarnation above it, and gossips "alive".

**11. Why did false positives remain with Lifeguard, and how did you find the cause?**
I recorded whether the victim had already refuted when it was declared dead. It had, every time. The
observer had missed the gossip, which matches the e^(-8(1-p)) estimate. Push-pull left 0 stale views.

**12. Why is a remote "dead" treated as "suspect" in push-pull?**
The remote view may be the stale one. Copying "dead" would spread the mistake; suspecting gives the
accused one timeout to refute, and a node that is really dead is still removed.

**13. How do you know the simulator is right?**
Nothing proves it. What I have: unit tests for each protocol rule, a hand-written history that checks the
metrics, deterministic replays, randomised fault schedules that must converge, and the same node code
passing crash and restart tests over real UDP.

**14. Can an attacker abuse this?**
Yes. Packets are not authenticated, so anyone who can reach the port can spread false deaths.
memberlist encrypts and authenticates gossip with a shared key; that would be the first addition.

**15. What would you change for production?**
Authentication, a binary codec, graceful leave, removal of old dead members, reconnecting after
partitions, TCP for full state exchange, and a TCP fallback probe for networks that drop UDP.

## 8. Things to try

- `python -m swimlab sim --protocol swim --slow 4 --delay 2`, then `--protocol lifeguard`, and compare
  `fp_episodes_healthy` and `suspicions_healthy`.
- Raise `retransmit_mult` in `config.py` from 4 to 6 and rerun `--only loss`. What should the formula
  in section 6 predict, and what does it cost in bytes?
- Replace the slow-receiver fault with `sim.pause` in an experiment.

## 9. Further study

- [SWIM paper](https://www.cs.cornell.edu/projects/Quicksilver/public_pdfs/SWIM.pdf): sections 3 and 4
- [Lifeguard paper](https://arxiv.org/abs/1707.00788): compare its ablation with this one
- [memberlist source](https://github.com/hashicorp/memberlist): `state.go`, `suspicion.go`, `awareness.go`
- [Unreliable failure detectors for reliable distributed systems](https://dl.acm.org/doi/10.1145/226643.226647), Chandra and Toueg: the theory of completeness and accuracy
- [The phi accrual failure detector](https://doi.org/10.1109/RELDIS.2004.1353004): output a suspicion level, not a yes or no; used by Cassandra and Akka
- [Epidemic algorithms for replicated database maintenance](https://dl.acm.org/doi/10.1145/41840.41841), Demers et al.: gossip and anti-entropy
- [Sans-IO](https://sans-io.readthedocs.io/): the design style of `node.py`
