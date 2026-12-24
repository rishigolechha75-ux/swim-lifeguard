"""Unit tests for the sans-IO SWIM node: override rules, probing, Lifeguard pieces."""
import math
import random

import pytest

from swimlab.config import Config, suspicion_timeout
from swimlab.messages import Kind, Notify, Packet, Send, SetTimer, State, Update
from swimlab.node import SwimNode


def mk(name="a", members=("a", "b", "c", "d"), cfg=None, seed=0):
    return SwimNode(name, cfg or Config(), random.Random(seed), list(members))


def sends(acts):
    return [a for a in acts if isinstance(a, Send)]


def timers(acts):
    return [a for a in acts if isinstance(a, SetTimer)]


def test_start_schedules_tick_and_gossip():
    acts = mk().start(0.0)
    kinds = sorted(t.token[0] for t in timers(acts))
    assert kinds == ["gossip", "tick"]


def test_ping_gets_ack_with_same_seq():
    n = mk()
    acts = n.on_message(0.0, Packet(Kind.PING, "b", seq=42, target="a"))
    (s,) = sends(acts)
    assert s.dst == "b" and s.packet.kind == Kind.ACK and s.packet.seq == 42


def test_tick_probes_every_member_once_per_round():
    n = mk()
    seen = []
    for i in range(3):
        acts = n.on_timer(float(i), ("tick",))
        ping = [s for s in sends(acts) if s.packet.kind == Kind.PING][0]
        seen.append(ping.dst)
        n.on_message(i + 0.01, Packet(Kind.ACK, ping.dst, seq=ping.packet.seq))
    assert sorted(seen) == ["b", "c", "d"]


def test_failed_probe_sends_ping_req_then_suspects():
    n = mk()
    acts = n.on_timer(0.0, ("tick",))
    ping = [s for s in sends(acts) if s.packet.kind == Kind.PING][0]
    target, seq = ping.dst, ping.packet.seq
    acts = n.on_timer(0.5, ("probe_timeout", seq))
    reqs = [s for s in sends(acts) if s.packet.kind == Kind.PING_REQ]
    assert len(reqs) == 2  # only two other members available
    assert all(r.packet.target == target and r.dst != target for r in reqs)
    acts = n.on_timer(1.0, ("tick",))
    assert Notify(State.SUSPECT, target, 0) in acts
    assert n.members[target].state == State.SUSPECT


def test_indirect_ack_counts_as_success():
    n = mk()
    acts = n.on_timer(0.0, ("tick",))
    ping = [s for s in sends(acts) if s.packet.kind == Kind.PING][0]
    n.on_timer(0.5, ("probe_timeout", ping.packet.seq))
    n.on_message(0.7, Packet(Kind.ACK, "c", seq=ping.packet.seq, target=ping.dst))
    n.on_timer(1.0, ("tick",))
    assert n.members[ping.dst].state == State.ALIVE


def test_relay_forwards_ack_and_sends_nack_on_silence():
    cfg = Config.lifeguard()
    relay = mk("b", cfg=cfg)
    acts = relay.on_message(0.0, Packet(Kind.PING_REQ, "a", seq=7, target="c"))
    ping = sends(acts)[0]
    assert ping.dst == "c" and ping.packet.kind == Kind.PING
    fwd = relay.on_message(0.1, Packet(Kind.ACK, "c", seq=ping.packet.seq))
    assert sends(fwd)[0].dst == "a" and sends(fwd)[0].packet.seq == 7
    # second request: target silent -> nack after relay timeout
    acts = relay.on_message(1.0, Packet(Kind.PING_REQ, "a", seq=8, target="d"))
    ping2 = sends(acts)[0]
    (t,) = [x for x in timers(acts) if x.token[0] == "relay_timeout"]
    assert t.delay == pytest.approx(cfg.probe_timeout * cfg.nack_fraction)
    nack = relay.on_timer(1.4, ("relay_timeout", ping2.packet.seq))
    assert sends(nack)[0].packet.kind == Kind.NACK and sends(nack)[0].packet.seq == 8


def test_no_nack_without_lifeguard():
    relay = mk("b")
    acts = relay.on_message(0.0, Packet(Kind.PING_REQ, "a", seq=7, target="c"))
    ping = sends(acts)[0]
    assert relay.on_timer(0.4, ("relay_timeout", ping.packet.seq)) == []


@pytest.mark.parametrize("state", [State.SUSPECT, State.DEAD])
def test_refutation_bumps_incarnation(state):
    n = mk()
    n.on_message(0.0, Packet(Kind.GOSSIP, "b", updates=[Update(state, "a", 0, "b")]))
    assert n.incarnation == 1
    queued = n._broadcasts["a"].update
    assert queued.state == State.ALIVE and queued.incarnation == 1


def test_stale_suspicion_about_self_ignored():
    n = mk()
    n.incarnation = 5
    n.on_message(0.0, Packet(Kind.GOSSIP, "b", updates=[Update(State.SUSPECT, "a", 3, "b")]))
    assert n.incarnation == 5 and n.stats.refutes == 0


def test_override_rules():
    n = mk()
    g = lambda *us: n.on_message(0.0, Packet(Kind.GOSSIP, "x", updates=list(us)))
    g(Update(State.SUSPECT, "b", 0, "c"))
    assert n.members["b"].state == State.SUSPECT
    g(Update(State.ALIVE, "b", 0, "b"))  # same incarnation alive does not clear suspect
    assert n.members["b"].state == State.SUSPECT
    g(Update(State.ALIVE, "b", 1, "b"))
    assert n.members["b"].state == State.ALIVE and n.members["b"].incarnation == 1
    g(Update(State.SUSPECT, "b", 0, "c"))  # older suspicion ignored
    assert n.members["b"].state == State.ALIVE
    g(Update(State.DEAD, "b", 1, "c"))
    assert n.members["b"].state == State.DEAD
    g(Update(State.SUSPECT, "b", 1, "c"))  # dead is sticky for same incarnation
    assert n.members["b"].state == State.DEAD
    g(Update(State.ALIVE, "b", 2, "b"))  # only a newer alive revives
    assert n.members["b"].state == State.ALIVE


def test_unknown_member_alive_is_added():
    n = mk()
    n.on_message(0.0, Packet(Kind.GOSSIP, "b", updates=[Update(State.ALIVE, "z", 0, "z")]))
    assert "z" in n.members and n.num_members() == 5


def test_suspicion_timeout_fires_dead_and_respects_generation():
    n = mk()
    acts = n.on_message(0.0, Packet(Kind.GOSSIP, "c", updates=[Update(State.SUSPECT, "b", 0, "c")]))
    (t,) = [x for x in timers(acts) if x.token[0] == "suspect_timeout"]
    assert t.delay == pytest.approx(Config().suspicion_min(4))
    # refuted before the timer fires -> timer is a no-op
    n.on_message(1.0, Packet(Kind.GOSSIP, "b", updates=[Update(State.ALIVE, "b", 1, "b")]))
    assert n.on_timer(t.delay, t.token) == []
    assert n.members["b"].state == State.ALIVE


def test_suspicion_timeout_declares_dead():
    n = mk()
    acts = n.on_message(0.0, Packet(Kind.GOSSIP, "c", updates=[Update(State.SUSPECT, "b", 0, "c")]))
    (t,) = [x for x in timers(acts) if x.token[0] == "suspect_timeout"]
    out = n.on_timer(t.delay, t.token)
    assert Notify(State.DEAD, "b", 0) in out


def test_dynamic_suspicion_formula():
    cfg = Config.lifeguard()
    n = 100
    lo, hi = cfg.suspicion_min(n), cfg.suspicion_max(n)
    assert lo == pytest.approx(4 * 2 * 1.0)
    assert suspicion_timeout(cfg, n, 0) == pytest.approx(hi)
    assert suspicion_timeout(cfg, n, 2) == pytest.approx(lo)  # k = mult - 2 = 2
    mid = suspicion_timeout(cfg, n, 1)
    assert lo < mid < hi
    assert mid == pytest.approx(hi - (hi - lo) * math.log(2) / math.log(3))
    assert suspicion_timeout(Config(), n, 0) == pytest.approx(lo)


def test_confirmations_shorten_timer_only_for_new_sources():
    members = [f"m{i}" for i in range(20)]
    n = mk("m0", members, cfg=Config.lifeguard())
    upd = lambda src: Packet(Kind.GOSSIP, src, updates=[Update(State.SUSPECT, "m1", 0, src)])
    a1 = timers(n.on_message(0.0, upd("m2")))[0]
    a2 = timers(n.on_message(0.1, upd("m3")))[0]
    assert a2.delay < a1.delay
    assert timers(n.on_message(0.2, upd("m3"))) == []  # duplicate source
    assert a1.token != a2.token  # stale generation
    assert n.on_timer(a1.delay, a1.token) == []


def test_lhm_scales_probe_interval_and_saturates():
    cfg = Config.lifeguard()
    n = mk(cfg=cfg)
    for i in range(20):  # every probe fails with no nacks
        acts = n.on_timer(float(i), ("tick",))
        ping = [s for s in sends(acts) if s.packet.kind == Kind.PING]
        if ping:
            n.on_timer(i + 0.1, ("probe_timeout", ping[0].packet.seq))
    assert n.lhm == cfg.awareness_max - 1
    acts = n.on_timer(100.0, ("tick",))
    tick = [t for t in timers(acts) if t.token == ("tick",)][0]
    assert tick.delay == pytest.approx(cfg.probe_interval * cfg.awareness_max)


def test_lhm_decreases_on_success():
    n = mk(cfg=Config.lifeguard())
    n.lhm = 3
    acts = n.on_timer(0.0, ("tick",))
    ping = [s for s in sends(acts) if s.packet.kind == Kind.PING][0]
    n.on_message(0.01, Packet(Kind.ACK, ping.dst, seq=ping.packet.seq))
    n.on_timer(4.0, ("tick",))
    assert n.lhm == 2


def test_buddy_piggybacks_suspicion_to_suspect():
    n = mk(members=("a", "b"), cfg=Config.lifeguard())
    n.on_message(0.0, Packet(Kind.GOSSIP, "x", updates=[Update(State.SUSPECT, "b", 0, "x")]))
    n._broadcasts.clear()
    acts = n.on_timer(0.1, ("tick",))
    ping = [s for s in sends(acts) if s.packet.kind == Kind.PING][0]
    assert ping.dst == "b"
    assert any(u.state == State.SUSPECT and u.member == "b" for u in ping.packet.updates)


def test_gossip_respects_retransmit_limit():
    members = [f"m{i}" for i in range(10)]
    n = mk("m0", members)
    n.on_message(0.0, Packet(Kind.GOSSIP, "m1", updates=[Update(State.SUSPECT, "m2", 0, "m1")]))
    limit = Config().retransmit_limit(n.num_members())
    count = 0
    for i in range(50):
        for s in sends(n.on_timer(float(i), ("gossip",))):
            count += sum(1 for u in s.packet.updates if u.member == "m2")
    assert count == limit


def test_single_member_cluster_is_quiet():
    n = mk("a", ["a"])
    acts = n.on_timer(0.0, ("tick",))
    assert sends(acts) == []


def suspect(member, source):
    return Packet(Kind.GOSSIP, source, updates=[Update(State.SUSPECT, member, 0, source)])


def test_confirmations_are_capped_at_k():
    cfg = Config.lifeguard()
    n = mk("m0", [f"m{i}" for i in range(20)], cfg=cfg)
    n.on_message(0.0, suspect("m1", "m2"))
    for i in range(cfg.expected_confirmations):
        assert timers(n.on_message(0.1, suspect("m1", f"m{3 + i}")))
    n._broadcasts.clear()
    assert n.on_message(0.2, suspect("m1", "m9")) == []
    assert n._broadcasts == {}  # not gossiped any further


def test_plain_swim_does_not_regossip_repeated_suspicion():
    n = mk("m0", [f"m{i}" for i in range(20)])
    n.on_message(0.0, suspect("m1", "m2"))
    n._broadcasts.clear()
    assert n.on_message(0.1, suspect("m1", "m3")) == []
    assert n._broadcasts == {}


def test_relay_forwards_ack_that_arrives_after_the_nack():
    relay = mk("b", cfg=Config.lifeguard())
    acts = relay.on_message(0.0, Packet(Kind.PING_REQ, "a", seq=7, target="c"))
    seq = sends(acts)[0].packet.seq
    assert sends(relay.on_timer(0.4, ("relay_timeout", seq)))[0].packet.kind == Kind.NACK
    late = sends(relay.on_message(0.45, Packet(Kind.ACK, "c", seq=seq)))
    assert [(s.dst, s.packet.kind, s.packet.seq) for s in late] == [("a", Kind.ACK, 7)]
    relay.on_timer(0.5, ("relay_expire", seq))
    assert relay._relays == {}


def test_push_pull_dead_claim_only_raises_suspicion():
    n = mk()
    acts = n.on_message(0.0, Packet(Kind.PUSH_PULL, "b", updates=[Update(State.DEAD, "c", 0, "b")]))
    assert n.members["c"].state == State.SUSPECT
    reply = sends(acts)
    assert reply and all(s.dst == "b" and s.packet.kind == Kind.STATE for s in reply)
    # a STATE packet is merged without a further reply, so exchanges cannot loop
    assert sends(n.on_message(0.1, Packet(Kind.STATE, "b", updates=[]))) == []


def test_push_pull_repairs_a_stale_dead_view():
    n = mk()
    n.on_message(0.0, Packet(Kind.GOSSIP, "b", updates=[Update(State.DEAD, "c", 0, "b")]))
    n.on_message(1.0, Packet(Kind.STATE, "d", updates=[Update(State.ALIVE, "c", 1, "d")]))
    assert n.members["c"].state == State.ALIVE


def test_join_reply_tells_a_restarted_node_it_was_declared_dead():
    seed = mk()
    seed.on_message(0.0, Packet(Kind.GOSSIP, "b", updates=[Update(State.DEAD, "c", 4, "b")]))
    back = mk("c", ["c"])
    reply = sends(seed.on_message(9.0, Packet(Kind.JOIN, "c", updates=[back.join_update()])))
    for s in reply:
        back.on_message(9.1, s.packet)
    assert back.incarnation == 5
    seed.on_message(9.2, Packet(Kind.GOSSIP, "c", updates=[back.join_update()]))
    assert seed.members["c"].state == State.ALIVE


def test_stale_alive_claim_does_not_change_address():
    n = mk()
    up = lambda inc, port: Packet(Kind.GOSSIP, "b", updates=[
        Update(State.ALIVE, "c", inc, "c", ("127.0.0.1", port))])
    n.on_message(0.0, up(2, 7002))
    n.on_message(0.1, up(1, 7001))
    assert n.members["c"].addr == ("127.0.0.1", 7002)
