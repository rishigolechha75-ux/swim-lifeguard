"""Command line interface.

    python -m swimlab demo  --nodes 6 --kill 2          # real UDP cluster on localhost
    python -m swimlab agent --name a --port 7946        # one member in this process
    python -m swimlab agent --name b --port 7947 --join 127.0.0.1:7946
    python -m swimlab sim   --nodes 64 --slow 4 --delay 2 --protocol lifeguard
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import random
import sys
import time
from typing import List

from .baseline import HeartbeatConfig
from .config import Config
from .metrics import analyze, build_cluster
from .sim import NetConfig
from .transport import UdpAgent

PROTOCOLS = {
    "swim": Config.swim,
    "lifeguard": Config.lifeguard,
}


def _cfg(name: str, fast: bool = False, push_pull: float = 0.0) -> Config:
    cfg = PROTOCOLS[name](push_pull_interval=push_pull)
    if fast:  # 5x faster timers so the demo finishes quickly
        cfg = cfg.with_(probe_interval=0.2, probe_timeout=0.1, gossip_interval=0.05)
    return cfg


def _parse_addr(s: str):
    host, port = s.rsplit(":", 1)
    return host, int(port)


def _print_views(agents: List[UdpAgent], skip=()) -> None:
    names = sorted(a.name for a in agents)
    header = "observer  " + " ".join(f"{n:>9}" for n in names)
    print(header)
    for a in agents:
        if a.name in skip:
            continue
        v = a.view()
        cells = []
        for n in names:
            st, inc = v.get(n, ("?", 0))
            cells.append(f"{st[:5]}/{inc:<3}".rjust(9))
        print(f"{a.name:<9} " + " ".join(cells))


async def _demo(args) -> int:
    cfg = _cfg(args.protocol, fast=not args.real_time, push_pull=5.0)
    agents = [UdpAgent(f"node{i}", "127.0.0.1", 0, cfg, seed=i) for i in range(args.nodes)]
    await agents[0].start()
    for a in agents[1:]:
        await a.start(seeds=[agents[0].addr])
    await asyncio.sleep(args.settle)
    print(f"-- after join ({args.settle:.1f}s)")
    _print_views(agents)
    victim = agents[args.kill]
    t0 = time.monotonic()
    victim.stop()
    print(f"\n-- stopped {victim.name} (no goodbye message); waiting for detection")
    survivors = [a for a in agents if a is not victim]
    deadline = t0 + args.timeout
    while time.monotonic() < deadline:
        if all(a.view().get(victim.name, ("?",))[0] == "dead" for a in survivors):
            break
        await asyncio.sleep(0.05)
    elapsed = time.monotonic() - t0
    _print_views(agents, skip={victim.name})
    ok = all(a.view().get(victim.name, ("?",))[0] == "dead" for a in survivors)
    print(f"\n{victim.name} {'declared dead by all survivors' if ok else 'NOT detected'} "
          f"after {elapsed:.2f}s")
    for a in survivors:
        a.stop()
    return 0 if ok else 1


async def _agent(args) -> int:
    agent = UdpAgent(args.name, args.host, args.port, _cfg(args.protocol, push_pull=30.0))
    await agent.start(seeds=[_parse_addr(s) for s in args.join])
    print(f"{agent.name} listening on {agent.addr[0]}:{agent.addr[1]}")
    try:
        while True:
            await asyncio.sleep(args.print_every)
            print(json.dumps(agent.view(), sort_keys=True))
    except asyncio.CancelledError:
        pass
    return 0


def _sim(args) -> int:
    proto = "heartbeat" if args.protocol == "heartbeat" else "swim"
    cfg = None if proto == "heartbeat" else _cfg(args.protocol, push_pull=args.push_pull)
    sim = build_cluster(args.nodes, proto, cfg=cfg, hb=HeartbeatConfig(),
                        net=NetConfig(loss=args.loss), seed=args.seed)
    rng = random.Random(args.seed)
    slow = rng.sample(sorted(sim.nodes), args.slow)
    for s in slow:
        sim.make_slow(s, 0.5 * args.delay, 1.5 * args.delay)
    crashed = rng.sample([n for n in sorted(sim.nodes) if n not in slow], args.crash)
    for i, c in enumerate(crashed):
        sim.crash(c, args.duration * (i + 1) / (args.crash + 2))
    sim.run(args.duration)
    m = analyze(sim, 0, args.duration, slow)
    print(json.dumps(m.__dict__, indent=2, default=float))
    return 0


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="swimlab", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)

    d = sub.add_parser("demo", help="run a UDP cluster on localhost and kill one node")
    d.add_argument("--nodes", type=int, default=6)
    d.add_argument("--kill", type=int, default=2)
    d.add_argument("--protocol", choices=PROTOCOLS, default="lifeguard")
    d.add_argument("--settle", type=float, default=2.0)
    d.add_argument("--timeout", type=float, default=30.0)
    d.add_argument("--real-time", action="store_true", help="use memberlist LAN timers")

    a = sub.add_parser("agent", help="run one member")
    a.add_argument("--name", required=True)
    a.add_argument("--host", default="127.0.0.1")
    a.add_argument("--port", type=int, default=7946)
    a.add_argument("--join", action="append", default=[], help="seed host:port")
    a.add_argument("--protocol", choices=PROTOCOLS, default="lifeguard")
    a.add_argument("--print-every", type=float, default=5.0)

    s = sub.add_parser("sim", help="one simulated run with fault injection")
    s.add_argument("--nodes", type=int, default=64)
    s.add_argument("--protocol", choices=list(PROTOCOLS) + ["heartbeat"], default="lifeguard")
    s.add_argument("--slow", type=int, default=4)
    s.add_argument("--delay", type=float, default=2.0, help="mean extra inbound delay (s)")
    s.add_argument("--crash", type=int, default=2)
    s.add_argument("--loss", type=float, default=0.01)
    s.add_argument("--push-pull", type=float, default=0.0,
                   help="anti-entropy interval in seconds (0 = off)")
    s.add_argument("--duration", type=float, default=300.0)
    s.add_argument("--seed", type=int, default=0)

    args = p.parse_args(argv)
    logging.basicConfig(level=logging.WARNING)
    if args.cmd == "demo":
        return asyncio.run(_demo(args))
    if args.cmd == "agent":
        try:
            return asyncio.run(_agent(args))
        except KeyboardInterrupt:
            return 0
    return _sim(args)


if __name__ == "__main__":
    sys.exit(main())
