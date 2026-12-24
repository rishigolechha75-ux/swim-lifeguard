"""Wire messages, membership updates and the actions a protocol node can emit.

Everything here is a plain dataclass so the same objects flow through the
discrete-event simulator (no serialisation) and the UDP runtime (JSON codec in
:mod:`swimlab.codec`).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Hashable, List, Optional, Tuple


class State(str, Enum):
    """Membership state of a member as seen by one node."""

    ALIVE = "alive"
    SUSPECT = "suspect"
    DEAD = "dead"


@dataclass(frozen=True)
class Update:
    """A piggybacked membership claim: ``member`` is ``state`` at ``incarnation``.

    ``source`` is the node that originated the claim. It matters for suspect
    updates, where Lifeguard counts *independent* confirmations.
    """

    state: State
    member: str
    incarnation: int
    source: str
    addr: Optional[Tuple[str, int]] = None  # only used by the UDP runtime for joins


class Kind(str, Enum):
    """Packet types. ``GOSSIP`` carries updates only (no probe semantics)."""

    PING = "ping"
    ACK = "ack"
    PING_REQ = "ping_req"
    NACK = "nack"
    GOSSIP = "gossip"
    HEARTBEAT = "heartbeat"  # used only by the all-to-all baseline
    JOIN = "join"            # newcomer asks a seed for the full member list
    PUSH_PULL = "push_pull"  # my full state; please merge it and send yours back
    STATE = "state"          # (part of) a full state, merge only


@dataclass
class Packet:
    """One datagram. ``target`` is the node being probed (ping / ping-req)."""

    kind: Kind
    sender: str
    seq: int = 0
    target: Optional[str] = None
    updates: List[Update] = field(default_factory=list)

    def size_bytes(self) -> int:
        """Rough wire size used for bandwidth accounting (header + updates)."""
        return 24 + 32 * len(self.updates)


# ---------------------------------------------------------------- actions


@dataclass(frozen=True)
class Send:
    """Ask the runtime to deliver ``packet`` to ``dst``."""

    dst: str
    packet: Packet


@dataclass(frozen=True)
class SetTimer:
    """Ask the runtime to call ``on_timer(token)`` after ``delay`` seconds."""

    delay: float
    token: Tuple[Hashable, ...]


@dataclass(frozen=True)
class Notify:
    """An observable membership change at this node (for metrics / callbacks)."""

    kind: State
    member: str
    incarnation: int


Action = Any  # Send | SetTimer | Notify
