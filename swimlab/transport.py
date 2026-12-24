"""Run a :class:`~swimlab.node.SwimNode` over real UDP sockets with asyncio.

The runtime is a thin shell around the sans-IO node: it decodes datagrams,
calls the node with ``loop.time()`` and executes the returned actions
(``sendto`` for :class:`Send`, ``loop.call_later`` for :class:`SetTimer`).
All protocol logic stays in the node, so the code tested in the simulator is
exactly the code that runs on the network.
"""
from __future__ import annotations

import asyncio
import logging
import random
from typing import Callable, Dict, List, Optional, Tuple

from . import codec
from .config import Config
from .messages import Kind, Notify, Packet, Send, SetTimer, State
from .node import SwimNode

log = logging.getLogger("swimlab")
Addr = Tuple[str, int]


class _Protocol(asyncio.DatagramProtocol):
    def __init__(self, agent: "UdpAgent") -> None:
        self.agent = agent

    def datagram_received(self, data: bytes, addr: Addr) -> None:
        self.agent._on_datagram(data, addr)


class UdpAgent:
    """A cluster member bound to ``host:port``.

    ``on_event`` (optional) is called with every :class:`Notify` so an
    application can react to joins and failures.
    """

    def __init__(self, name: str, host: str = "127.0.0.1", port: int = 0,
                 config: Optional[Config] = None, seed: Optional[int] = None,
                 on_event: Optional[Callable[[str, Notify], None]] = None) -> None:
        self.name = name
        self.host = host
        self.port = port
        self.config = config or Config.lifeguard(push_pull_interval=30.0)
        self.rng = random.Random(seed)
        self.on_event = on_event
        self.node: Optional[SwimNode] = None
        self.book: Dict[str, Addr] = {}
        self.events: List[Tuple[float, Notify]] = []
        self._transport: Optional[asyncio.DatagramTransport] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._handles: List[asyncio.TimerHandle] = []
        self.decode_errors = 0
        self.join_retry = 0.5

    @property
    def addr(self) -> Addr:
        return (self.host, self.port)

    async def start(self, seeds: Optional[List[Addr]] = None) -> None:
        """Bind the socket, start probing and contact ``seeds`` to join."""
        self._loop = asyncio.get_running_loop()
        self._transport, _ = await self._loop.create_datagram_endpoint(
            lambda: _Protocol(self), local_addr=(self.host, self.port))
        self.port = self._transport.get_extra_info("sockname")[1]
        self.node = SwimNode(self.name, self.config, self.rng, [self.name], self.addr)
        self._run(self.node.start(self._loop.time()))
        if seeds:
            self._join(list(seeds))

    def _join(self, seeds: List[Addr]) -> None:
        """Ask every seed for its member list; retry until someone has answered."""
        if self._transport is None or self.node.members:
            return
        pkt = Packet(Kind.JOIN, self.name, updates=[self.node.join_update()])
        for seed in seeds:
            self._transport.sendto(codec.encode(pkt), seed)
        self._handles.append(self._loop.call_later(self.join_retry, self._join, seeds))

    def stop(self) -> None:
        """Stop abruptly (no leave message): peers must detect the failure."""
        for h in self._handles:
            h.cancel()
        self._handles.clear()
        if self._transport is not None:
            self._transport.close()
            self._transport = None

    # ----------------------------------------------------------- internals

    def _addr_of(self, name: str) -> Optional[Addr]:
        m = self.node.members.get(name) if self.node else None
        if m is not None and m.addr is not None:
            return m.addr
        return self.book.get(name)

    def _run(self, actions: list) -> None:
        if self._transport is None:
            return
        for a in actions:
            if isinstance(a, Send):
                addr = self._addr_of(a.dst)
                if addr is None:
                    log.debug("%s: no address for %s", self.name, a.dst)
                    continue
                self._transport.sendto(codec.encode(a.packet), addr)
            elif isinstance(a, SetTimer):
                h = self._loop.call_later(a.delay, self._on_timer, a.token)
                self._handles.append(h)
                if len(self._handles) > 256:
                    self._handles = [x for x in self._handles if not x.cancelled()
                                     and x.when() > self._loop.time()]
            elif isinstance(a, Notify):
                self.events.append((self._loop.time(), a))
                log.info("%s sees %s %s (inc %d)", self.name, a.member, a.kind.value, a.incarnation)
                if self.on_event:
                    self.on_event(self.name, a)

    def _on_timer(self, token: tuple) -> None:
        if self.node is not None and self._transport is not None:
            self._run(self.node.on_timer(self._loop.time(), token))

    def _on_datagram(self, data: bytes, addr: Addr) -> None:
        try:
            pkt = codec.decode(data)
        except codec.DecodeError:
            self.decode_errors += 1
            return
        # The observed source address wins over gossiped ones: a member that was
        # restarted on another port must be reachable before its refutation lands.
        self.book[pkt.sender] = addr
        actions = self.node.on_message(self._loop.time(), pkt)
        member = self.node.members.get(pkt.sender)
        if member is not None:
            member.addr = addr
        self._run(actions)

    def view(self) -> Dict[str, Tuple[str, int]]:
        return self.node.view() if self.node else {}
