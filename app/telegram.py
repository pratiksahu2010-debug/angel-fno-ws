"""Outgoing Telegram queue with retry, persistent keyed delivery and commands."""
from __future__ import annotations

import asyncio
import logging
import time

import aiohttp

log = logging.getLogger("telegram")


class Telegram:
    def __init__(self, token: str, chat_id: str, health, base: str = "https://api.telegram.org",
                 ledger=None):
        self.url, self.chat_id, self.health = f"{base}/bot{token}/", str(chat_id), health
        self.enabled = bool(token and chat_id)
        self.queue: asyncio.Queue = asyncio.Queue(200)
        self.error: str | None = None
        self.http: aiohttp.ClientSession | None = None
        self.ledger = ledger

    def send(self, text: str, ttl: float = 300, key: str | None = None):
        """Non-blocking. Keyed messages are stored in the durable outbox before delivery."""
        if not self.enabled:
            return
        if key and self.ledger:
            # Entry/exit transactions have already inserted their outbox row atomically.
            return
        if self.queue.full():
            self.queue.get_nowait()
        self.queue.put_nowait((text[:4000], time.time() + ttl, None))

    async def _ledger_call(self, method, *args):
        try:
            return await asyncio.to_thread(method, *args)
        except Exception as exc:
            self.error = f"database outbox error: {type(exc).__name__}"
            log.exception("Telegram outbox database operation failed")
            return None

    async def _call(self, method: str, body: dict, timeout: float = 10):
        async with self.http.post(self.url + method, json=body,
                                  timeout=aiohttp.ClientTimeout(total=timeout)) as r:
            data = await r.json(content_type=None)
        return r.status, data or {}

    async def deliver(self, text: str, deadline: float, key: str | None = None):
        delay = 1.0
        if key and self.ledger and not await self._ledger_call(self.ledger.mark_sending, key):
            return
        while time.time() < deadline:
            try:
                status, data = await self._call("sendMessage", {"chat_id": self.chat_id, "text": text})
                if data.get("ok"):
                    self.error = None
                    if key and self.ledger:
                        await self._ledger_call(self.ledger.finish_delivery, key, "delivered")
                    return
                self.error = f"send failed HTTP {status}: {data.get('description')}"
                if status == 429:
                    delay = data.get("parameters", {}).get("retry_after", 5)
                    await asyncio.sleep(delay)
                    continue
                if key and self.ledger:
                    await self._ledger_call(self.ledger.finish_delivery, key, "failed" if status < 500 else "unknown")
                if 400 <= status < 500:
                    break
                if key:
                    return  # uncertain server outcome: do not risk a duplicate alert
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
                self.error = f"send failed: {type(e).__name__}"
                if key and self.ledger:
                    await self._ledger_call(self.ledger.finish_delivery, key, "unknown")
                    return  # timeout may mean Telegram accepted the message
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)
        if key and self.ledger:
            await self._ledger_call(self.ledger.finish_delivery, key, "expired")
        log.error("message dropped: %s", self.error)

    async def sender(self):
        while True:
            try:
                text, deadline, key = self.queue.get_nowait()
            except asyncio.QueueEmpty:
                pending = await self._ledger_call(self.ledger.next_delivery) if self.ledger else None
                if pending:
                    text, deadline, key = pending["body"], pending["expires_at"], pending["delivery_key"]
                else:
                    await asyncio.sleep(0.25)
                    continue
            await self.deliver(text, deadline, key)
            await asyncio.sleep(1.05)  # per-chat rate limit

    async def commands(self):
        offset = None
        while True:
            try:
                body = {"timeout": 45, "allowed_updates": ["message"]}
                if offset is not None:
                    body["offset"] = offset
                _, data = await self._call("getUpdates", body, 60)
                if not data.get("ok"):  # 409 happens briefly while a redeploy overlaps
                    await asyncio.sleep(10)
                    continue
                for u in data["result"]:
                    offset = u["update_id"] + 1
                    msg = u.get("message") or {}
                    if str(msg.get("chat", {}).get("id")) != self.chat_id:
                        continue
                    words = (msg.get("text") or "").split()
                    if words and words[0].split("@")[0] == "/health":
                        self.send(self.health())
                    # /ping is intentionally silent
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError, KeyError):
                await asyncio.sleep(10)

    async def run(self):
        if not self.enabled:
            await asyncio.Event().wait()
        async with aiohttp.ClientSession() as self.http:
            async with asyncio.TaskGroup() as g:
                g.create_task(self.sender())
                g.create_task(self.commands())
