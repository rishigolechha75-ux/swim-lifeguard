"""All-to-all heartbeat failure detector, the textbook baseline SWIM replaces.

Every ``interval`` seconds each node sends a heartbeat to every other node and
declares a peer dead if it has not heard from it for ``timeout`` seconds. It
detects failures quickly and needs no gossip, but costs O(n) messages per node
per interval (O(n^2) for the cluster) and every node decides on its own, so a
single slow observer produces false positives with nothing to correct them.
It exposes the same sans-IO interface as :class:`swimlab.node.SwimNode`.
"""
from __future__ import annotations

import random
from dataclasses import dataclass
from typing import Dict, List, Optional

from .messages import Kind, Notify, Packet, Send, SetTimer, State
from .node import NodeStats


@dataclass(frozen=True)
class HeartbeatConfig:
    interval: float = 1.0
    timeout: float = 5.0


class HeartbeatNode:
    """One member of the all-to-all heartbeat detector."""

    def __init__(self, name: str, config: HeartbeatConfig, rng: random.Random,
                 members: Optional[List[str]] = None) -> None:
        self.name = name
        self.cfg = config
        self.rng = rng
        self.peers = [m for m in (members or []) if m != name]
        self.last_heard: Dict[str, float] = {}
        self.state: Dict[str, State] = {p: State.ALIVE for p in self.peers}
        self.stats = NodeStats()
        self.lhm = 0

    def start(self, now: float) -> list:
        for p in self.peers:
            self.last_heard[p] = now
        return [SetTimer(self.rng.uniform(0, self.cfg.interval), ("beat",))]

    def on_timer(self, now: float, token: tuple) -> list:
        acts: list = [SetTimer(self.cfg.interval, ("beat",))]
        for p in self.peers:
            self.stats.packets_sent += 1
            pkt = Packet(Kind.HEARTBEAT, self.name)
            self.stats.bytes_sent += pkt.size_bytes()
            acts.append(Send(p, pkt))
            if (self.state[p] == State.ALIVE
                    and now - self.last_heard[p] > self.cfg.timeout):
                self.state[p] = State.DEAD
                acts.append(Notify(State.DEAD, p, 0))
        return acts

    def on_message(self, now: float, pkt: Packet) -> list:
        self.last_heard[pkt.sender] = now
        if self.state.get(pkt.sender) == State.DEAD:
            self.state[pkt.sender] = State.ALIVE
            return [Notify(State.ALIVE, pkt.sender, 0)]
        return []

    def view(self) -> Dict[str, tuple]:
        out = {self.name: (State.ALIVE.value, 0)}
        out.update({p: (s.value, 0) for p, s in self.state.items()})
        return out
