"""The single WebSocket owner: connect, subscribe, verify, heartbeat, reconnect."""
from __future__ import annotations

import asyncio
import json
import logging
import random
from collections import Counter, deque
from dataclasses import dataclass, field
from datetime import timedelta

import aiohttp

from . import protocol
from .broker import AuthError

log = logging.getLogger("feed")


class FeedError(RuntimeError):
    pass


@dataclass
class Sub:
    sent: bool = False
    received: bool = False  # on the current connection
    last_recv: int = 0  # ms
    last_exch: int = 0
    ltp: int | None = None
    ticks: int = 0
    resubscribes: int = 0
    error: str | None = None
    recent: deque = field(default_factory=lambda: deque(maxlen=32))


class Feed:
    def __init__(self, cfg, broker, clock, calendar, engine, on_candles, on_event, url=protocol.URL):
        self.cfg, self.broker, self.clock, self.cal, self.engine = cfg, broker, clock, calendar, engine
        self.on_candles, self.on_event, self.url = on_candles, on_event, url
        self.queue: asyncio.Queue = asyncio.Queue(cfg.queue_size)
        self.subs: dict[str, Sub] = {}
        self.state = "STARTING"
        self.stats: Counter = Counter()
        self.connected = False
        self.last_pong = self.last_data = self.last_packet = 0.0
        self.last_error: str | None = None
        self.ws = None
        self.recovering = False
        self.max_lag_ms = 0
        self._draining = False

    def set_tokens(self, tokens: list[str]):
        if len(tokens) > protocol.MAX_TOKENS_PER_SESSION:
            raise ValueError("over per-session subscription limit")
        self.subs = {t: self.subs.get(t) or Sub() for t in dict.fromkeys(tokens)}

    def window(self) -> bool:
        """Connect from 20 min before open until 10 min after close."""
        now = self.clock.now()
        s = self.cal.session(now.date())
        return bool(s and s[0] - timedelta(minutes=20) <= now <= s[1] + timedelta(minutes=10))

    def in_session(self) -> bool:
        now = self.clock.now()
        s = self.cal.session(now.date())
        return bool(s and s[0] <= now < s[1])

    def missing(self) -> list[str]:
        return [t for t, s in self.subs.items() if not s.received]

    def stale(self) -> list[str]:
        cut = self.clock.ms() - self.cfg.stale_s * 1000
        return [t for t, s in self.subs.items() if s.received and s.last_recv < cut]

    def _gap(self):
        """Flag candles that may be missing data. No effect outside market hours."""
        if self._draining:
            return
        # apply already-queued ticks first, otherwise they would clear the new gap flag
        self._draining = True
        try:
            self.drain()
        finally:
            self._draining = False
        if not self.in_session():
            self.engine.live_since = None
            return
        open_ms = int(self.cal.session(self.clock.now().date())[0].timestamp() * 1000)
        self.engine.mark_gap(max(int(self.last_data * 1000) or open_ms, open_ms))

    def drain(self):
        while not self.queue.empty():
            self.process(self.queue.get_nowait())

    async def run(self):
        attempt = 0
        while True:
            if not self.subs or not self.window():
                self.state = "IDLE" if self.subs else "STARTING"
                await asyncio.sleep(self.cfg.tick_s)
                continue
            started = self.clock.time()
            try:
                await self._connection()
                self.engine.live_since = None
                continue  # planned close (end of window / new token set)
            except asyncio.CancelledError:
                raise
            except AuthError as e:
                self.stats["auth_failures"] += 1
                self.last_error = str(e)
                # repeated bad credentials must not lock the account
                floor = 900 if self.broker.failures >= 3 else 2
            except Exception as e:
                self.last_error = self.broker.redact(f"{type(e).__name__}: {e}")
                floor = 0
                if isinstance(e, aiohttp.WSServerHandshakeError) and e.status in (401, 403):
                    self.broker.invalidate()
            self.state, self.recovering = "RECOVERING", True
            self.stats["disconnects"] += 1
            self.on_event("disconnect", self.last_error)
            self._gap()
            attempt = 1 if self.clock.time() - started > 60 else attempt + 1
            ceiling = min(self.cfg.backoff_max_s, self.cfg.backoff_base_s * 2 ** min(attempt, 10))
            delay = max(floor, random.uniform(ceiling / 2, ceiling))
            log.warning("reconnect in %.1fs: %s", delay, self.last_error)
            await asyncio.sleep(delay)
            self.stats["reconnects"] += 1

    async def _send(self, action: int, tokens: list[str]):
        await self.ws.send_str(protocol.request(action, tokens, f"s{self.stats['requests']:08d}"))
        self.stats["requests"] += 1

    async def _connection(self):
        self.state = "AUTHENTICATING"
        s = await self.broker.session()
        self.state = "CONNECTING"
        headers = {"Authorization": f"Bearer {s.jwt}", "x-api-key": self.cfg.api_key,
                   "x-client-code": self.cfg.client_code, "x-feed-token": s.feed_token}
        tokens = list(self.subs)
        async with self.broker.http.ws_connect(self.url, headers=headers, max_msg_size=65536,
                                               timeout=aiohttp.ClientWSTimeout(ws_close=5)) as ws:
            self.ws, self.connected = ws, True
            try:
                self.state = "SUBSCRIBING"
                for sub in self.subs.values():
                    sub.received, sub.error, sub.resubscribes = False, None, 0
                await self._send(protocol.SUBSCRIBE, tokens)
                for sub in self.subs.values():
                    sub.sent = True
                if self.in_session():  # anything traded before this subscribe may be missing
                    self._gap()
                else:
                    self.engine.live_since = self.clock.ms()
                self.state = "VERIFYING"
                await self._receive(ws, tokens, s.day)
            finally:
                self.ws, self.connected = None, False
                for sub in self.subs.values():
                    sub.sent = sub.received = False

    async def _receive(self, ws, tokens, day):
        last_ping = last_check = 0.0
        start = self.clock.time()
        self.last_pong = self.last_data = start
        while True:
            try:
                msg = await ws.receive(timeout=self.cfg.tick_s)
            except asyncio.TimeoutError:
                msg = None
            now = self.clock.time()
            if msg is not None:
                if msg.type == aiohttp.WSMsgType.BINARY:
                    self._on_binary(msg.data)
                elif msg.type == aiohttp.WSMsgType.TEXT:
                    self._on_text(msg.data)
                else:
                    raise FeedError(f"socket closed ({ws.close_code})")
            if now - last_ping >= self.cfg.ping_s:
                await ws.send_str("ping")
                last_ping = now
            if now - self.last_pong > self.cfg.pong_timeout_s:
                raise FeedError("heartbeat timeout")
            if now - last_check < self.cfg.tick_s:
                continue
            last_check = now
            if not self.window() or list(self.subs) != tokens:
                return
            if self.clock.now().date() != day:
                self.broker.invalidate()
                return
            await self._verify(now, start)

    async def _verify(self, now, start):
        if not self.in_session():
            return
        opened = self.cal.session(self.clock.now().date())[0].timestamp()
        since = max(start, opened)
        if now - max(self.last_data, since) > self.cfg.dead_feed_s:
            raise FeedError("connected but no market data")
        bad = self.missing() + self.stale()
        if not bad:
            self.state, self.recovering = "HEALTHY", False
        elif now - since > self.cfg.verify_s:
            self.state = "DEGRADED"
            due = [t for t in bad if self.subs[t].resubscribes < 3 and
                   now - since > self.cfg.verify_s * (self.subs[t].resubscribes + 1)]
            if due:
                for t in due:
                    self.subs[t].resubscribes += 1
                await self._send(protocol.UNSUBSCRIBE, due)
                await self._send(protocol.SUBSCRIBE, due)
                self.on_event("resubscribe", f"{len(due)} tokens")

    def _on_text(self, text: str):
        if text == "pong":
            self.last_pong = self.clock.time()
            return
        try:
            data = json.loads(text)
            code = data["errorCode"]
        except (ValueError, KeyError, TypeError):
            self.stats["unknown_text"] += 1
            return
        self.stats["server_errors"] += 1
        detail = self.broker.redact(f"{code}: {data.get('errorMessage')}")
        self.on_event("server_error", detail)
        for s in self.subs.values():
            if not s.received:
                s.error = detail

    def _on_binary(self, data: bytes):
        """Lightweight: decode, validate, de-duplicate, enqueue. No I/O."""
        try:
            tick = protocol.decode(data, self.clock.ms())
        except protocol.PacketError:
            self.stats["invalid_packets"] += 1
            return
        sub = self.subs.get(tick.token)
        if sub is None:
            self.stats["unknown_token"] += 1
            return
        self.last_data = self.last_packet = self.clock.time()
        sub.received, sub.last_recv, sub.error = True, tick.recv_ts, None
        key = (tick.seq, tick.exch_ts, tick.volume, tick.ltp)
        if key in sub.recent:
            self.stats["duplicates"] += 1
            return
        sub.recent.append(key)
        try:
            self.queue.put_nowait(tick)
        except asyncio.QueueFull:
            self.stats["queue_overflow"] += 1
            self._gap()

    async def consume(self):
        while True:
            tick = await self.queue.get()
            self.process(tick)
            if self.queue.qsize() and self.stats["ticks"] % 200 == 0:
                await asyncio.sleep(0)

    def process(self, tick):
        self.stats["ticks"] += 1
        self.max_lag_ms = max(self.max_lag_ms, self.clock.ms() - tick.recv_ts)
        sub = self.subs.get(tick.token)
        if sub:  # live cache
            sub.ticks += 1
            if tick.exch_ts >= sub.last_exch:
                sub.last_exch, sub.ltp = tick.exch_ts, tick.ltp
        try:
            self.on_candles(self.engine.on_tick(tick))
        except Exception:
            self.stats["processing_errors"] += 1
            log.exception("tick processing failed")
            self._gap()
