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
