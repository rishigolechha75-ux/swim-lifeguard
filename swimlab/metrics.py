"""Turn simulator observations into failure-detector metrics.

Definitions (following the Lifeguard paper's evaluation):

* **detection latency** of a crash: time from the crash until the *first*
  surviving member declares the node dead, and until *all* surviving members
  have (full dissemination). A survivor that already (wrongly) held the node
  dead when it crashed has nothing left to detect; it is left out of the latency
  and counted in ``already_dead``.
* **false positive**: a ``dead`` declaration about a node that had not crashed.
  ``fp_events`` counts every (observer, victim) declaration; ``fp_episodes``
  counts distinct victim-incidents (first declaration of a victim that every
  observer currently considers alive). Both are split by whether the victim was
  a healthy node or one of the deliberately slowed nodes.
  ``fp_events_at_healthy`` keeps only declarations where neither side was slow;
  ``fp_events_missed_refute`` those where the victim had already refuted that very
  suspicion, but the observer had not heard the refutation.
* **stale views**: (survivor, running member) pairs where the survivor still
  holds the member dead when the run ends, i.e. damage that was never repaired.
"""
from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Set

from .baseline import HeartbeatConfig, HeartbeatNode
from .config import Config
from .messages import State
from .node import SwimNode
from .sim import NetConfig, Simulator


def build_cluster(n: int, protocol: str, cfg: Optional[Config] = None,
                  hb: Optional[HeartbeatConfig] = None, net: Optional[NetConfig] = None,
                  seed: int = 0) -> Simulator:
    """Create a simulator with ``n`` fully-bootstrapped members.

    ``protocol`` is ``"swim"`` (uses ``cfg``) or ``"heartbeat"`` (uses ``hb``).
    """
    names = [f"n{i:03d}" for i in range(n)]
    nodes: Dict[str, object] = {}
    for i, name in enumerate(names):
        rng = random.Random(seed * 1_000_003 + i)
        if protocol == "heartbeat":
            nodes[name] = HeartbeatNode(name, hb or HeartbeatConfig(), rng, names)
        else:
            nodes[name] = SwimNode(name, cfg or Config(), rng, names)
    sim = Simulator(nodes, net or NetConfig(), seed=seed)
    sim.start()
    return sim


@dataclass
class RunMetrics:
    first_detect: List[float] = field(default_factory=list)
    full_detect: List[float] = field(default_factory=list)
    undetected: int = 0
    already_dead: int = 0
    fp_events_healthy: int = 0
    fp_events_slow: int = 0
    fp_events_at_healthy: int = 0
    fp_events_missed_refute: int = 0
    stale_views: int = 0
    fp_episodes_healthy: int = 0
    fp_episodes_slow: int = 0
    suspicions_healthy: int = 0
    packets_per_node_sec: float = 0.0
    bytes_per_node_sec: float = 0.0
    refutes: int = 0
    max_lhm: int = 0


def analyze(sim: Simulator, start: float, end: float,
            slow: Iterable[str] = ()) -> RunMetrics:
    """Compute :class:`RunMetrics` from observations in ``[start, end]``."""
    slow = set(slow)
    m = RunMetrics()
    survivors = [n for n in sim.nodes if n not in sim.crashed]

    for victim, t_crash in sim.crashed.items():
        times: Dict[str, float] = {}
        held_dead: Set[str] = set()  # observers wrong about the victim at crash time
        for o in sim.observations:
            if o.member != victim:
                continue
            if o.time < t_crash:
                (held_dead.add if o.kind == State.DEAD else held_dead.discard)(o.observer)
            elif o.kind == State.DEAD:
                times.setdefault(o.observer, o.time)
        waiting = [s for s in survivors if s not in held_dead]
        m.already_dead += len(survivors) - len(waiting)
        seen = [times[s] for s in waiting if s in times]
        if not seen:
            m.undetected += 1
            continue
        m.first_detect.append(min(seen) - t_crash)
        if len(seen) == len(waiting):
            m.full_detect.append(max(seen) - t_crash)
        else:
            m.undetected += 1

    # False positives: replay observations, tracking who currently thinks whom is dead.
    dead_by: Dict[str, Set[str]] = {n: set() for n in sim.nodes}
    for o in sim.observations:
        crashed_at = sim.crashed.get(o.member)
        healthy_now = crashed_at is None or o.time < crashed_at
        if o.kind == State.DEAD:
            in_window = start <= o.time <= end and healthy_now
            if in_window:
                is_slow = o.member in slow
                # beliefs of observers that have crashed since do not count
                if not any(sim.crashed.get(x, o.time) >= o.time for x in dead_by[o.member]):
                    if is_slow:
                        m.fp_episodes_slow += 1
                    else:
                        m.fp_episodes_healthy += 1
                if is_slow:
                    m.fp_events_slow += 1
                else:
                    m.fp_events_healthy += 1
                    m.fp_events_missed_refute += o.refuted
                    if o.observer not in slow:
                        m.fp_events_at_healthy += 1
            dead_by[o.member].add(o.observer)
        elif o.kind == State.ALIVE:
            dead_by[o.member].discard(o.observer)
        elif o.kind == State.SUSPECT and healthy_now and o.member not in slow \
                and start <= o.time <= end:
            m.suspicions_healthy += 1

    for s in survivors:
        view = sim.nodes[s].view()
        m.stale_views += sum(1 for x in survivors if view[x][0] == State.DEAD.value)

    dur = max(sim.now, 1e-9)
    nn = len(sim.nodes)
    m.packets_per_node_sec = sum(x.stats.packets_sent for x in sim.nodes.values()) / nn / dur
    m.bytes_per_node_sec = sum(x.stats.bytes_sent for x in sim.nodes.values()) / nn / dur
    m.refutes = sum(x.stats.refutes for x in sim.nodes.values())
    m.max_lhm = max(x.stats.max_lhm for x in sim.nodes.values())
    return m
