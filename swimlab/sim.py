"""Deterministic discrete-event network simulator with fault injection.

The simulator owns the clock, a priority queue of events and a seeded RNG. It
delivers packets with a lognormal latency, drops them with a configurable loss
probability, and supports three fault types:

* **crash**   - the node silently stops (all its events are dropped);
* **pause**   - the node is alive but frozen (GC pause, CPU starvation, VM
  steal): events that would reach it are queued and processed, in time order,
  when the pause ends. This is the "slow member" fault Lifeguard targets.
* **slow receiver** - the node's timers run on time but every inbound packet
  waits an extra random delay before it is processed (an overloaded process
  with a long receive backlog). This mirrors the CPU-exhaustion experiments
  in the Lifeguard paper.
* **partition** - packets between two groups are dropped.

Every :class:`~swimlab.messages.Notify` a node emits is recorded as an
``Observation`` so metrics can be computed after the run.
"""
from __future__ import annotations

import heapq
import math
import random
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Set, Tuple

from .messages import Notify, Packet, Send, SetTimer, State


@dataclass(frozen=True)
class NetConfig:
    latency_median: float = 0.005   # seconds
    latency_sigma: float = 0.5      # lognormal shape
    loss: float = 0.0               # per-packet drop probability


@dataclass(frozen=True)
class Observation:
    time: float
    observer: str
    kind: State
    member: str
    refuted: bool = False  # the member had already issued a newer incarnation


@dataclass
class _Pause:
    start: float
    end: float


class Simulator:
    """Runs a set of sans-IO nodes over a simulated network."""

    def __init__(self, nodes: Dict[str, object], net: NetConfig, seed: int = 0) -> None:
        self.nodes = nodes
        self.net = net
        self.rng = random.Random(seed ^ 0x5EED)
        self.now = 0.0
        self._q: List[Tuple[float, int, str, str, object]] = []
        self._ctr = 0
        self.crashed: Dict[str, float] = {}
        self.pauses: Dict[str, List[_Pause]] = {}
        self.slow: Dict[str, Tuple[float, float]] = {}
        self.partition: Optional[Tuple[Set[str], Set[str]]] = None
        self.observations: List[Observation] = []
        self.msg_backlog_delay = 1e-3
        self.delivered = 0
        self.dropped = 0
        self._hooks: List[Tuple[float, Callable[["Simulator"], None]]] = []

    # ------------------------------------------------------------ scheduling

    def _push(self, t: float, node: str, kind: str, payload: object) -> None:
        self._ctr += 1
        heapq.heappush(self._q, (t, self._ctr, node, kind, payload))

    def at(self, t: float, fn: Callable[["Simulator"], None]) -> None:
        """Run ``fn(sim)`` at simulated time ``t`` (fault injection hook)."""
        self._push(t, "", "hook", fn)

    def crash(self, name: str, t: float) -> None:
        self.at(t, lambda s: s.crashed.setdefault(name, s.now))

    def pause(self, name: str, start: float, duration: float) -> None:
        self.pauses.setdefault(name, []).append(_Pause(start, start + duration))

    def make_slow(self, name: str, lo: float, hi: float) -> None:
        """Delay every packet processed by ``name`` by ``uniform(lo, hi)`` seconds."""
        self.slow[name] = (lo, hi)

    def set_partition(self, a: Set[str], b: Set[str], start: float, end: float) -> None:
        self.at(start, lambda s: setattr(s, "partition", (set(a), set(b))))
        self.at(end, lambda s: setattr(s, "partition", None))

    def _paused_until(self, name: str, t: float) -> Optional[float]:
        for p in self.pauses.get(name, ()):
            if p.start <= t < p.end:
                return p.end
        return None

    def _latency(self) -> float:
        n = self.net
        return n.latency_median * math.exp(n.latency_sigma * self.rng.gauss(0.0, 1.0))

    def _blocked(self, a: str, b: str) -> bool:
        if self.partition is None:
            return False
        x, y = self.partition
        return (a in x and b in y) or (a in y and b in x)

    # ---------------------------------------------------------------- running

    def _execute(self, name: str, actions: list) -> None:
        for a in actions:
            if isinstance(a, Send):
                if a.dst not in self.nodes or self._blocked(name, a.dst):
                    self.dropped += 1
                    continue
                if self.net.loss > 0 and self.rng.random() < self.net.loss:
                    self.dropped += 1
                    continue
                delay = self._latency()
                if a.dst in self.slow:
                    lo, hi = self.slow[a.dst]
                    delay += self.rng.uniform(lo, hi)
                self._push(self.now + delay, a.dst, "msg", a.packet)
            elif isinstance(a, SetTimer):
                self._push(self.now + a.delay, name, "timer", a.token)
            elif isinstance(a, Notify):
                subject = self.nodes.get(a.member)
                refuted = getattr(subject, "incarnation", 0) > a.incarnation
                self.observations.append(
                    Observation(self.now, name, a.kind, a.member, refuted))

    def start(self) -> None:
        for name in sorted(self.nodes):
            self._execute(name, self.nodes[name].start(self.now))

    def run(self, until: float) -> None:
        """Process events until simulated time ``until``."""
        while self._q and self._q[0][0] <= until:
            t, _, name, kind, payload = heapq.heappop(self._q)
            self.now = t
            if kind == "hook":
                payload(self)
                continue
            if name in self.crashed:
                continue
            resume = self._paused_until(name, t)
            if resume is not None:
                # Defer to the end of the pause, preserving arrival order. Timers
                # that came due during the pause run first, then the packets that
                # piled up in the socket buffer (like an event loop waking up), so
                # a frozen node sees its probe timeouts before the late acks.
                if kind == "msg":
                    resume += self.msg_backlog_delay
                self._push(resume, name, kind, payload)
                continue
            node = self.nodes[name]
            if kind == "msg":
                self.delivered += 1
                acts = node.on_message(t, payload)
            else:
                acts = node.on_timer(t, payload)
            self._execute(name, acts)
        self.now = until

    def alive_names(self) -> List[str]:
        return sorted(n for n in self.nodes if n not in self.crashed)
