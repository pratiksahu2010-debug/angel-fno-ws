"""Outgoing queue with retry and expiry, plus /health and /ping commands. Never logs the token."""
from __future__ import annotations

import asyncio
import logging
import time

import aiohttp

log = logging.getLogger("telegram")


class Telegram:
    def __init__(self, token: str, chat_id: str, health, base: str = "https://api.telegram.org"):
        self.url, self.chat_id, self.health = f"{base}/bot{token}/", str(chat_id), health
        self.enabled = bool(token and chat_id)
        self.queue: asyncio.Queue = asyncio.Queue(200)
        self.error: str | None = None
        self.http: aiohttp.ClientSession | None = None

    def send(self, text: str, ttl: float = 300):
        """Non-blocking. A message older than ttl seconds is dropped, not delivered late."""
        if not self.enabled:
            return
        if self.queue.full():
            self.queue.get_nowait()
        self.queue.put_nowait((text[:4000], time.monotonic() + ttl))

    async def _call(self, method: str, body: dict, timeout: float = 10):
        async with self.http.post(self.url + method, json=body,
                                  timeout=aiohttp.ClientTimeout(total=timeout)) as r:
            data = await r.json(content_type=None)
        return r.status, data or {}

    async def deliver(self, text: str, deadline: float):
        delay = 1.0
        while time.monotonic() < deadline:
            try:
                status, data = await self._call("sendMessage", {"chat_id": self.chat_id, "text": text})
                if data.get("ok"):
                    self.error = None
                    return
                self.error = f"send failed HTTP {status}: {data.get('description')}"
                if status == 429:
                    delay = data.get("parameters", {}).get("retry_after", 5)
                elif 400 <= status < 500:
                    break  # bad token or chat id: retrying cannot help
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
                self.error = f"send failed: {type(e).__name__}"
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)
        log.error("message dropped: %s", self.error)

    async def sender(self):
        while True:
            await self.deliver(*await self.queue.get())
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
