# How it works

Longer notes on the parts that aren't obvious from the code.

## Why this is hard

Over a network you can't tell "crashed" from "slow". All you ever know is that a reply hasn't come
*yet*. So every failure detector is guessing, and the only question is how it trades off speed, mistakes
and traffic.

## Who is right about a node?

News arrives in any order, so an old "alive" could turn up after a newer "suspect". Each node has an
incarnation number, and only the node itself may raise it. To answer a suspicion it says "alive,
incarnation 1", which beats "suspect, incarnation 0". Nobody else can have said that, so it proves the
node was running after it was accused.

The rules are in `SwimNode._apply`:

| News | Replaces |
|---|---|
| alive, i | anything with a number lower than i |
| suspect, i | alive with i or lower, suspect with lower |
| dead, i | alive or suspect with i or lower |

A restarted node starts again at 0, which can't beat "dead, 0". So when a node joins, it's sent the
dead members too. It finds its own death notice, picks a higher number, and announces that it's alive.

## No sockets in the protocol

`SwimNode` never touches the network or the clock. You call `on_message(now, packet)` or
`on_timer(now, token)` and it hands back a list of things to do: send this, set that timer. The simulator
does them in virtual time, and `UdpAgent` does them for real.

That makes it possible to replay a rare failure exactly, since the same seed always gives the same run.
It also means the experiments take minutes. In real time the 665 runs would be 55 hours.

## Self-doubt

Each node keeps a score from 0 to 7. Missing replies raise it and successful checks lower it. The time
between checks, and the time it waits for a reply, are multiplied by the score plus one.

There's a detail that makes this work better. When a node asks others to check on somebody, they report
back even if they got no answer. If it hears nothing at all from them, the problem is probably its own.

With a 2 second delay, healthy nodes are suspected 60 times under Lifeguard and 526,653 times under
SWIM, counting everyone who hears about it. The other two fixes don't prevent suspicions. They only give
the accused a better chance to answer.

## The answer that never arrived

Gossip is cheap because each node passes on a piece of news a fixed number of times (8, for 64 nodes) and
then drops it. If a fraction p of packets is lost, a given node misses the news with a probability of
about e^(-8(1-p)).

At 10% loss that predicts 63 wrong verdicts in the experiment, and there were 58. At 5% it predicts 3,
and there were 3. At 20% it's far off, 1013 against 101, because by then suspicions overlap and a later
answer covers for a lost one. So it's a rough estimate, but it explains why Lifeguard can't fix this and
push-pull can.

In a push-pull, "dead" on the other node's list only counts as "suspect". The other list may be the one
that's out of date, and this way the accused gets a chance to answer.

## Things that went wrong

An earlier version passed on *every* confirmation of a suspicion. That filled up the 8 slots for news in
each packet, and made plain SWIM look worse than it is. Only the first few are passed on now.

The counting needed care too. If a node already believes, wrongly, that another is dead, it has nothing
to announce when that one really dies, and this looks like a missed crash. Those cases are counted
separately, as `already_dead`.

There are two heartbeat versions because one isn't a fair comparison. The 5 second one is quicker than
SWIM and makes more mistakes than the slower one. The 9 second one takes about as long as SWIM, so the
mistakes can be compared directly.

## What to add first

Signed packets. After that, a way to leave politely, forgetting dead members after a while, and
reconnecting after a network split.

## Reading

- [SWIM](https://www.cs.cornell.edu/projects/Quicksilver/public_pdfs/SWIM.pdf), Das, Gupta and Motivala,
  2002
- [Lifeguard](https://arxiv.org/abs/1707.00788), Dadgar, Phillips and Currey, 2017
- [Epidemic algorithms for replicated database maintenance](https://dl.acm.org/doi/10.1145/41840.41841),
  Demers and others, 1987. Where gossip and comparing lists come from.
- [memberlist](https://github.com/hashicorp/memberlist), HashiCorp's version, in Go
