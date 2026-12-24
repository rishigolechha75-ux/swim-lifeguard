"""Codec unit tests and a real-UDP integration test on localhost."""
import asyncio
import time

import pytest

from swimlab import codec
from swimlab.cli import _cfg, main
from swimlab.messages import Kind, Packet, State, Update
from swimlab.transport import UdpAgent


def test_codec_roundtrip():
    p = Packet(Kind.PING_REQ, "a", 9, "b", [
        Update(State.SUSPECT, "b", 3, "a"),
        Update(State.ALIVE, "c", 0, "c", ("127.0.0.1", 7000)),
    ])
    q = codec.decode(codec.encode(p))
    assert q == p
    assert len(codec.encode(p)) < codec.MAX_DATAGRAM


@pytest.mark.parametrize("blob", [
    b"", b"not json", b"{}", b'{"k":"bogus","s":"a"}',
    b'{"k":"ping","s":"a","u":[["alive","b",-1,"a",null]]}',
    b'{"k":"ping","s":"a","u":[["zombie","b",0,"a",null]]}',
    b'{"k":"ping","s":"a","u":[[1,2]]}',
])
def test_codec_rejects_malformed(blob):
    with pytest.raises(codec.DecodeError):
        codec.decode(blob)


def test_codec_rejects_huge_datagram():
    with pytest.raises(codec.DecodeError):
        codec.decode(b" " * 70000)


async def _cluster_detects_failure(n=5):
    cfg = _cfg("lifeguard", fast=True)
    agents = [UdpAgent(f"u{i}", config=cfg, seed=i) for i in range(n)]
    await agents[0].start()
    for a in agents[1:]:
        await a.start(seeds=[agents[0].addr])
    for _ in range(100):  # wait for full membership
        await asyncio.sleep(0.05)
        if all(len(a.view()) == n for a in agents):
            break
    assert all(len(a.view()) == n for a in agents)
    # garbage on the wire is counted and ignored
    agents[1]._transport.sendto(b"\x00garbage", agents[0].addr)
    victim = agents[3]
    victim.stop()
    t0 = time.monotonic()
    survivors = [a for a in agents if a is not victim]
    while time.monotonic() - t0 < 15:
        if all(a.view()[victim.name][0] == "dead" for a in survivors):
            break
        await asyncio.sleep(0.05)
    try:
        assert all(a.view()[victim.name][0] == "dead" for a in survivors)
        assert all(a.view()[s.name][0] == "alive" for a in survivors for s in survivors)
        assert agents[0].decode_errors == 1
    finally:
        for a in survivors:
            a.stop()


def test_udp_cluster_detects_failure():
    asyncio.run(_cluster_detects_failure())


def test_cli_sim_runs(capsys):
    assert main(["sim", "--nodes", "16", "--duration", "60", "--slow", "1", "--crash", "1"]) == 0
    out = capsys.readouterr().out
    assert "first_detect" in out


async def _wait(cond, timeout=15.0):
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        if cond():
            return True
        await asyncio.sleep(0.05)
    return False


async def _restart_on_new_port():
    cfg = _cfg("lifeguard", fast=True)
    agents = [UdpAgent(f"u{i}", config=cfg, seed=i) for i in range(4)]
    await agents[0].start()
    for a in agents[1:]:
        await a.start(seeds=[agents[0].addr])
    back = None
    try:
        assert await _wait(lambda: all(len(a.view()) == 4 for a in agents))
        old = agents.pop()
        old.stop()
        assert await _wait(lambda: all(a.view()["u3"][0] == "dead" for a in agents))
        back = UdpAgent("u3", config=cfg, seed=33)  # incarnation 0, new port
        await back.start(seeds=[agents[0].addr])
        assert back.port != old.port
        assert await _wait(lambda: all(a.view()["u3"][0] == "alive" for a in agents))
        assert await _wait(lambda: all(a.node.members["u3"].addr == back.addr for a in agents))
        assert back.node.incarnation >= 1
    finally:
        for a in agents + ([back] if back else []):
            a.stop()


def test_restarted_member_rejoins():
    asyncio.run(_restart_on_new_port())


async def _join_before_seed_exists():
    cfg = _cfg("lifeguard", fast=True)
    seed = UdpAgent("seed", config=cfg, seed=0)
    await seed.start()
    addr = seed.addr
    seed.stop()  # port is free again: the first join packets go nowhere
    early = UdpAgent("early", config=cfg, seed=1)
    early.join_retry = 0.1
    await early.start(seeds=[addr])
    await asyncio.sleep(0.25)
    seed = UdpAgent("seed", port=addr[1], config=cfg, seed=0)
    await seed.start()
    try:
        assert await _wait(lambda: len(early.view()) == 2 and len(seed.view()) == 2)
    finally:
        early.stop()
        seed.stop()


def test_join_is_retried():
    asyncio.run(_join_before_seed_exists())


def test_full_state_packets_fit_one_datagram():
    import random

    from swimlab.config import Config
    from swimlab.node import SwimNode
    names = [f"node-{i:04d}" for i in range(200)]
    n = SwimNode(names[0], Config.lifeguard(), random.Random(0), names, ("192.168.100.100", 17946))
    for m in n.members.values():
        m.addr = ("192.168.100.200", 17946)
        m.incarnation = 1000
    sends = n._send_state("x", Kind.PUSH_PULL)
    assert sum(len(s.packet.updates) for s in sends) == 200
    assert [s.packet.kind for s in sends][:2] == [Kind.PUSH_PULL, Kind.STATE]
    assert max(len(codec.encode(s.packet)) for s in sends) <= codec.MAX_DATAGRAM
