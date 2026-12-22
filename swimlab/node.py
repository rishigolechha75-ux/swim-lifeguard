"""SWIM failure detector with optional Lifeguard extensions, written sans-IO.

A :class:`SwimNode` never touches sockets or clocks. The runtime (simulator or
UDP transport) feeds it three kinds of input and executes the returned actions:

* ``start(now)``                 -> schedule the first probe
* ``on_message(now, packet)``    -> a datagram arrived
* ``on_timer(now, token)``       -> a timer it asked for has fired

and it returns a list of :class:`Send`, :class:`SetTimer` and :class:`Notify`
actions. Because all randomness comes from an injected ``random.Random``, a run
is fully deterministic given a seed, which is what makes the fault-injection
experiments reproducible.

Protocol summary (Das et al. 2002, with suspicion; Dadgar et al. 2018 for
Lifeguard):

1. Every protocol period the node pings the next member of a shuffled
   round-robin list.
2. If no ack arrives within ``probe_timeout`` it asks ``k`` other members to
   ping the target on its behalf (ping-req).
3. If no direct or indirect ack arrives by the end of the period the target
   becomes *suspect*; the suspicion is gossiped.
4. A suspected member that hears about it refutes by bumping its incarnation
   number and gossiping ``alive``. Otherwise, when the suspicion timeout expires,
   the member is declared *dead*.

Lifeguard adds:

* **LHM** (Local Health Multiplier): a saturating counter that rises when this
  node misses acks/nacks or has to refute, and falls on successful probes.
  Probe interval and timeout are scaled by ``LHM + 1`` so a struggling node
  slows down instead of accusing healthy peers.
* **Dynamic suspicion**: the timeout starts high and shrinks with each
  *independent* confirmation, so one confused node cannot kill a member quickly
  but a real failure seen by many is still detected fast.
* **Buddy system**: when pinging a member we suspect, piggyback the suspicion
  so the member can refute immediately.
* **Nacks**: relays answer ping-req with a nack when the target is silent, which
  lets the requester tell "target is down" apart from "I am not hearing anyone".
"""
from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

from .config import Config, suspicion_timeout
from .messages import Kind, Notify, Packet, Send, SetTimer, State, Update


@dataclass
class Member:
    name: str
    state: State = State.ALIVE
    incarnation: int = 0
    state_change: float = 0.0
    addr: Optional[Tuple[str, int]] = None


@dataclass
class _Suspicion:
    start: float
    incarnation: int
    confirmers: Set[str]
    generation: int


@dataclass
class _Probe:
    seq: int
    target: str
    acked: bool = False
    nacks: int = 0
    expected_nacks: int = 0


@dataclass
class _Relay:
    requester: str
    req_seq: int
    target: str
    done: bool = False


@dataclass
class _Broadcast:
    update: Update
    transmits: int = 0
    order: int = 0


@dataclass
class NodeStats:
    probes: int = 0
    probe_failures: int = 0
    refutes: int = 0
    packets_sent: int = 0
    bytes_sent: int = 0
    max_lhm: int = 0


class SwimNode:
    """One SWIM / Lifeguard member. See module docstring for the protocol."""

    def __init__(
        self,
        name: str,
        config: Config,
        rng: random.Random,
        members: Optional[List[str]] = None,
        addr: Optional[Tuple[str, int]] = None,
    ) -> None:
        self.name = name
        self.cfg = config
        self.rng = rng
        self.addr = addr
        self.incarnation = 0
        self.members: Dict[str, Member] = {}
        for m in members or []:
            if m != name:
                self.members[m] = Member(m)
        self.lhm = 0
        self.stats = NodeStats()
        self._seq = 0
        self._probe_order: List[str] = []
        self._probe_idx = 0
        self._probe: Optional[_Probe] = None
        self._relays: Dict[int, _Relay] = {}
        self._suspicions: Dict[str, _Suspicion] = {}
        self._broadcasts: Dict[str, _Broadcast] = {}
        self._bcast_order = 0
        self._gen = 0

    # ================================================================ helpers

    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def _scaled(self, t: float) -> float:
        return t * (self.lhm + 1) if self.cfg.lhm else t

    def _adjust_lhm(self, delta: int) -> None:
        if not self.cfg.lhm:
            return
        self.lhm = min(max(self.lhm + delta, 0), self.cfg.awareness_max - 1)
        self.stats.max_lhm = max(self.stats.max_lhm, self.lhm)

    def num_members(self) -> int:
        """Estimated cluster size: live (alive/suspect) members plus self."""
        return 1 + sum(1 for m in self.members.values() if m.state != State.DEAD)

    def live_members(self) -> List[str]:
        return sorted(m.name for m in self.members.values() if m.state != State.DEAD)

    def view(self) -> Dict[str, Tuple[str, int]]:
        """Snapshot of membership as ``{name: (state, incarnation)}``."""
        out = {self.name: (State.ALIVE.value, self.incarnation)}
        for m in self.members.values():
            out[m.name] = (m.state.value, m.incarnation)
        return out

    # ------------------------------------------------------------- gossip

    def _queue(self, update: Update) -> None:
        """Queue an update for piggybacking; replaces older news about the member."""
        self._bcast_order += 1
        self._broadcasts[update.member] = _Broadcast(update, 0, self._bcast_order)

    def _take_updates(self, dst: str, priority: Optional[Update] = None) -> List[Update]:
        """Pick up to ``max_piggyback`` updates, least-transmitted first."""
        limit = self.cfg.retransmit_limit(self.num_members())
        out: List[Update] = []
        if priority is not None:
            out.append(priority)
        cands = sorted(self._broadcasts.values(), key=lambda b: (b.transmits, -b.order))
        for b in cands:
            if len(out) >= self.cfg.max_piggyback:
                break
            if priority is not None and b.update.member == priority.member:
                continue
            out.append(b.update)
            b.transmits += 1
            if b.transmits >= limit:
                del self._broadcasts[b.update.member]
        return out

    def _send(self, dst: str, packet: Packet, priority: Optional[Update] = None) -> Send:
        packet.updates = self._take_updates(dst, priority)
        self.stats.packets_sent += 1
        self.stats.bytes_sent += packet.size_bytes()
        return Send(dst, packet)

    # ============================================================== lifecycle

    def start(self, now: float) -> list:
        """Schedule the first probe and gossip ticks with a random phase."""
        acts: list = [SetTimer(self.rng.uniform(0, self.cfg.probe_interval), ("tick",))]
        if self.cfg.gossip_interval > 0:
            acts.append(SetTimer(self.rng.uniform(0, self.cfg.gossip_interval), ("gossip",)))
        return acts

    def join_update(self) -> Update:
        """An ``alive`` claim about ourselves, used to announce a join."""
        return Update(State.ALIVE, self.name, self.incarnation, self.name, self.addr)

    def full_state(self) -> List[Update]:
        """Alive/suspect claims for every live member, ourselves included (join reply)."""
        out = [self.join_update()]
        for m in self.members.values():
            if m.state != State.DEAD:
                # sent as alive: a newcomer ignores suspicions about unknown members
                out.append(Update(State.ALIVE, m.name, m.incarnation, self.name, m.addr))
        return out

    def announce(self) -> None:
        """Queue our own alive message (used after joining)."""
        self._queue(self.join_update())

    # =============================================================== timers

    def on_timer(self, now: float, token: tuple) -> list:
        kind = token[0]
        if kind == "tick":
            return self._on_tick(now)
        if kind == "probe_timeout":
            return self._on_probe_timeout(now, token[1])
        if kind == "relay_timeout":
            return self._on_relay_timeout(now, token[1])
        if kind == "suspect_timeout":
            return self._on_suspect_timeout(now, token[1], token[2])
        if kind == "gossip":
            return self._on_gossip(now)
        raise ValueError(f"unknown timer {token!r}")

    def _next_target(self) -> Optional[str]:
        for _ in range(2):
            while self._probe_idx < len(self._probe_order):
                name = self._probe_order[self._probe_idx]
                self._probe_idx += 1
                m = self.members.get(name)
                if m is not None and m.state != State.DEAD:
                    return name
            self._probe_order = self.live_members()
            self.rng.shuffle(self._probe_order)
            self._probe_idx = 0
        return None

    def _finish_probe(self, now: float) -> list:
        """Close the previous protocol period: suspect the target if no ack."""
        acts: list = []
        p = self._probe
        self._probe = None
        if p is None:
            return acts
        if p.acked:
            self._adjust_lhm(-1)
            return acts
        self.stats.probe_failures += 1
        if p.expected_nacks > 0:
            missing = p.expected_nacks - p.nacks
            if missing > 0:
                self._adjust_lhm(missing)
        else:
            self._adjust_lhm(1)
        m = self.members.get(p.target)
        if m is not None and m.state != State.DEAD:
            acts += self._apply(now, Update(State.SUSPECT, m.name, m.incarnation, self.name))
        return acts

    def _on_tick(self, now: float) -> list:
        acts = self._finish_probe(now)
        target = self._next_target()
        if target is not None:
            seq = self._next_seq()
            self._probe = _Probe(seq, target)
            self.stats.probes += 1
            prio = None
            m = self.members[target]
            if self.cfg.buddy and m.state == State.SUSPECT:
                prio = Update(State.SUSPECT, target, m.incarnation, self.name)
            acts.append(self._send(target, Packet(Kind.PING, self.name, seq, target), prio))
            acts.append(SetTimer(self._scaled(self.cfg.probe_timeout), ("probe_timeout", seq)))
        acts.append(SetTimer(self._scaled(self.cfg.probe_interval), ("tick",)))
        return acts

    def _on_probe_timeout(self, now: float, seq: int) -> list:
        p = self._probe
        if p is None or p.seq != seq or p.acked:
            return []
        pool = [n for n, m in self.members.items()
                if m.state == State.ALIVE and n != p.target]
        relays = self.rng.sample(pool, min(self.cfg.indirect_checks, len(pool)))
        p.expected_nacks = len(relays) if self.cfg.nacks else 0
        return [self._send(r, Packet(Kind.PING_REQ, self.name, seq, p.target)) for r in relays]

    def _on_relay_timeout(self, now: float, seq: int) -> list:
        r = self._relays.pop(seq, None)
        if r is None or r.done:
            return []
        if self.cfg.nacks:
            return [self._send(r.requester, Packet(Kind.NACK, self.name, r.req_seq, r.target))]
        return []

    def _on_gossip(self, now: float) -> list:
        acts: list = [SetTimer(self.cfg.gossip_interval, ("gossip",))]
        if not self._broadcasts:
            return acts
        pool = [n for n, m in self.members.items()
                if m.state != State.DEAD
                or now - m.state_change < self.cfg.gossip_to_dead_time]
        for dst in self.rng.sample(pool, min(self.cfg.gossip_nodes, len(pool))):
            if not self._broadcasts:
                break
            acts.append(self._send(dst, Packet(Kind.GOSSIP, self.name)))
        return acts

    # ============================================================= messages

    def on_message(self, now: float, pkt: Packet) -> list:
        acts: list = []
        for u in pkt.updates:
            acts += self._apply(now, u)
        if pkt.kind == Kind.PING:
            acts.append(self._send(pkt.sender, Packet(Kind.ACK, self.name, pkt.seq, self.name)))
        elif pkt.kind == Kind.ACK:
            acts += self._on_ack(now, pkt)
        elif pkt.kind == Kind.PING_REQ:
            seq = self._next_seq()
            self._relays[seq] = _Relay(pkt.sender, pkt.seq, pkt.target)
            acts.append(self._send(pkt.target, Packet(Kind.PING, self.name, seq, pkt.target)))
            acts.append(SetTimer(self.cfg.probe_timeout * self.cfg.nack_fraction,
                                 ("relay_timeout", seq)))
        elif pkt.kind == Kind.JOIN:
            acts.append(Send(pkt.sender, Packet(Kind.GOSSIP, self.name, updates=self.full_state())))
        elif pkt.kind == Kind.NACK:
            p = self._probe
            if p is not None and p.seq == pkt.seq:
                p.nacks += 1
        return acts

    def _on_ack(self, now: float, pkt: Packet) -> list:
        p = self._probe
        if p is not None and p.seq == pkt.seq:
            p.acked = True
            return []
        r = self._relays.get(pkt.seq)
        if r is not None and not r.done:
            r.done = True
            return [self._send(r.requester, Packet(Kind.ACK, self.name, r.req_seq, r.target))]
        return []  # late ack for a finished probe

    # ======================================================== state machine

    def _set_state(self, now: float, m: Member, state: State, inc: int) -> list:
        m.state = state
        m.incarnation = inc
        m.state_change = now
        return [Notify(state, m.name, inc)]

    def _refute(self, now: float, inc: int) -> list:
        self.incarnation = max(self.incarnation, inc) + 1
        self.stats.refutes += 1
        self._adjust_lhm(1)
        self._queue(Update(State.ALIVE, self.name, self.incarnation, self.name, self.addr))
        return []

    def _arm_suspicion(self, now: float, name: str) -> list:
        s = self._suspicions[name]
        self._gen += 1
        s.generation = self._gen
        n = self.num_members()
        conf = len(s.confirmers) - 1  # the originator does not count as a confirmation
        if self.cfg.dynamic_suspicion and n - 2 < max(self.cfg.suspicion_mult - 2, 1):
            timeout = self.cfg.suspicion_min(n)
        else:
            timeout = suspicion_timeout(self.cfg, n, conf)
        remaining = max(0.0, s.start + timeout - now)
        return [SetTimer(remaining, ("suspect_timeout", name, s.generation))]

    def _on_suspect_timeout(self, now: float, name: str, gen: int) -> list:
        s = self._suspicions.get(name)
        if s is None or s.generation != gen:
            return []
        m = self.members.get(name)
        if m is None or m.state != State.SUSPECT or m.incarnation != s.incarnation:
            self._suspicions.pop(name, None)
            return []
        return self._apply(now, Update(State.DEAD, name, m.incarnation, self.name))

    def _apply(self, now: float, u: Update) -> list:
        """Merge one membership claim into local state (SWIM override rules)."""
        if u.member == self.name:
            if u.state in (State.SUSPECT, State.DEAD) and u.incarnation >= self.incarnation:
                return self._refute(now, u.incarnation)
            return []

        m = self.members.get(u.member)
        if u.state == State.ALIVE:
            if m is None:
                m = Member(u.member, State.ALIVE, u.incarnation, now, u.addr)
                self.members[u.member] = m
                self._queue(u)
                return [Notify(State.ALIVE, u.member, u.incarnation)]
            if u.addr is not None:
                m.addr = u.addr
            if u.incarnation <= m.incarnation:
                return []
            self._suspicions.pop(u.member, None)
            self._queue(u)
            return self._set_state(now, m, State.ALIVE, u.incarnation)

        if m is None or m.state == State.DEAD:
            return []
        if u.incarnation < m.incarnation:
            return []

        if u.state == State.SUSPECT:
            if m.state == State.SUSPECT and u.incarnation == m.incarnation:
                s = self._suspicions.get(u.member)
                if s is None or u.source in s.confirmers:
                    return []
                s.confirmers.add(u.source)
                self._queue(u)  # re-gossip confirmations from new sources
                return self._arm_suspicion(now, u.member) if self.cfg.dynamic_suspicion else []
            acts = self._set_state(now, m, State.SUSPECT, u.incarnation)
            self._suspicions[u.member] = _Suspicion(now, u.incarnation, {u.source}, 0)
            self._queue(u)
            return acts + self._arm_suspicion(now, u.member)

        # DEAD
        self._suspicions.pop(u.member, None)
        self._queue(u)
        return self._set_state(now, m, State.DEAD, u.incarnation)
