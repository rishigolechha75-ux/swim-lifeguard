"""Compact JSON wire format for :class:`~swimlab.messages.Packet`.

JSON keeps the format easy to inspect with ``tcpdump``; a production system
would use a binary encoding (memberlist uses msgpack) and checksums.
"""
from __future__ import annotations

import json

from .messages import Kind, Packet, State, Update

MAX_DATAGRAM = 1400  # stay under a typical Ethernet MTU


class DecodeError(ValueError):
    """Raised for malformed or oversized datagrams."""


def encode(p: Packet) -> bytes:
    body = {
        "k": p.kind.value,
        "s": p.sender,
        "q": p.seq,
        "t": p.target,
        "u": [[u.state.value, u.member, u.incarnation, u.source,
               list(u.addr) if u.addr else None] for u in p.updates],
    }
    return json.dumps(body, separators=(",", ":")).encode()


def decode(data: bytes) -> Packet:
    if len(data) > 64 * 1024:
        raise DecodeError("datagram too large")
    try:
        d = json.loads(data)
        updates = []
        for st, member, inc, src, addr in d.get("u", []):
            if not isinstance(inc, int) or inc < 0:
                raise DecodeError("bad incarnation")
            updates.append(Update(State(st), str(member), inc, str(src),
                                  (str(addr[0]), int(addr[1])) if addr else None))
        return Packet(Kind(d["k"]), str(d["s"]), int(d.get("q", 0)), d.get("t"), updates)
    except DecodeError:
        raise
    except (ValueError, KeyError, TypeError) as e:
        raise DecodeError(str(e)) from e
