"""Protocol configuration.

Defaults follow the LAN profile of HashiCorp memberlist (the most widely deployed
SWIM + Lifeguard implementation) so results are comparable to a real system.
Each Lifeguard component can be switched on or off independently for ablations.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, replace


@dataclass(frozen=True)
class Config:
    probe_interval: float = 1.0        # seconds between probes (before LHM scaling)
    probe_timeout: float = 0.5         # wait for a direct ack before ping-req
    indirect_checks: int = 3           # k members asked to ping-req
    suspicion_mult: int = 4            # min suspicion = mult * log10(n) * interval
    suspicion_max_mult: int = 6        # Lifeguard: max suspicion = max_mult * min
    retransmit_mult: int = 4           # each update is piggybacked mult*log10(n+1) times
    max_piggyback: int = 8             # updates per packet
    gossip_interval: float = 0.2       # extra gossip-only packets (0 disables)
    gossip_nodes: int = 3
    gossip_to_dead_time: float = 30.0  # keep gossiping to recently dead members
    awareness_max: int = 8             # LHM saturates at this value
    nack_fraction: float = 0.8         # relay sends nack after this fraction of timeout

    # Lifeguard components
    lhm: bool = False                  # Local Health Multiplier
    dynamic_suspicion: bool = False    # Local Health Aware Suspicion
    buddy: bool = False                # piggyback suspicion to the suspect itself
    nacks: bool = False                # relays send nacks (feeds LHM)

    # Anti-entropy: full state exchange with a random member (0 disables it)
    push_pull_interval: float = 0.0

    @classmethod
    def swim(cls, **kw) -> "Config":
        """Plain SWIM with suspicion (no Lifeguard)."""
        return cls(**kw)

    @classmethod
    def lifeguard(cls, **kw) -> "Config":
        """SWIM with all Lifeguard components enabled."""
        base = dict(lhm=True, dynamic_suspicion=True, buddy=True, nacks=True)
        base.update(kw)
        return cls(**base)

    def with_(self, **kw) -> "Config":
        return replace(self, **kw)

    # ------------------------------------------------------------ derived

    def suspicion_min(self, n: int) -> float:
        """memberlist: suspicionMult * max(1, log10(n)) * probeInterval."""
        return self.suspicion_mult * max(1.0, math.log10(max(n, 1))) * self.probe_interval

    def suspicion_max(self, n: int) -> float:
        return self.suspicion_max_mult * self.suspicion_min(n)

    @property
    def expected_confirmations(self) -> int:
        """Lifeguard's K: independent confirmations that bring the timeout to its minimum."""
        return max(self.suspicion_mult - 2, 1)

    def retransmit_limit(self, n: int) -> int:
        return self.retransmit_mult * int(math.ceil(math.log10(n + 1)))


def suspicion_timeout(cfg: Config, n: int, confirmations: int) -> float:
    """Suspicion timeout after ``confirmations`` independent suspect messages.

    Plain SWIM uses a fixed timeout (the minimum). Lifeguard starts at the
    maximum and decays logarithmically towards the minimum as independent
    members confirm the suspicion; ``k = suspicion_mult - 2`` confirmations
    are expected to reach the minimum (same formula as memberlist).
    """
    lo = cfg.suspicion_min(n)
    if not cfg.dynamic_suspicion:
        return lo
    hi = cfg.suspicion_max(n)
    k = cfg.expected_confirmations
    frac = math.log(confirmations + 1.0) / math.log(k + 1.0)
    return max(lo, hi - (hi - lo) * frac)
