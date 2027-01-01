"""SmartAPI REST: TOTP login, daily session, instrument master, historical candles."""
from __future__ import annotations

import asyncio
import logging
import re
import time
from collections import deque
from dataclasses import dataclass
from datetime import date, datetime

import aiohttp
import pyotp

from .clock import IST, Clock
from .instruments import MASTER_URL

log = logging.getLogger("broker")
BASE = "https://apiconnect.angelone.in"
LOGIN = "/rest/auth/angelbroking/user/v1/loginByPassword"
CANDLES = "/rest/secure/angelbroking/historical/v1/getCandleData"
AUTH_CODES = {"AG8001", "AG8002", "AG8003", "AB1010", "AB8050", "AB8051"}


class AuthError(RuntimeError):
    pass


class BrokerError(RuntimeError):
    pass


@dataclass
class Session:
    jwt: str
    feed_token: str
    day: date


class Broker:
    def __init__(self, cfg, clock: Clock, base: str = BASE, master_url: str = MASTER_URL):
        self.cfg, self.clock, self.base, self.master_url = cfg, clock, base, master_url
        self.http: aiohttp.ClientSession | None = None
        self._session: Session | None = None
        self._lock = asyncio.Lock()
        self._calls: deque[float] = deque()
        self.mono, self.sleep = time.monotonic, asyncio.sleep  # replaced in tests
        self._last_totp = ""
        self.failures = 0
        self.last_error: str | None = None
        self.logins = 0

    async def start(self):
        self.http = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=120))

    async def close(self):
        if self.http:
            await self.http.close()

    def redact(self, text: str) -> str:
        c = self.cfg
        secrets = [c.api_key, c.password, c.totp_secret, c.client_code]
        if self._session:
            secrets += [self._session.jwt, self._session.feed_token]
        for s in secrets:
            if s:
                text = text.replace(s, "***")
        return re.sub(r"eyJ[\w\-.]+", "***", text)[:300]

    def headers(self, jwt: str | None = None) -> dict:
        h = {"Content-Type": "application/json", "Accept": "application/json",
             "X-UserType": "USER", "X-SourceID": "WEB", "X-PrivateKey": self.cfg.api_key,
             "X-ClientLocalIP": "127.0.0.1", "X-ClientPublicIP": self.cfg.public_ip,
             "X-MACAddress": "00:00:00:00:00:00"}
        if jwt:
            h["Authorization"] = f"Bearer {jwt}"
        return h

    def session_valid(self) -> bool:
        # Angel One ends every API session at midnight IST
        return bool(self._session and self._session.day == self.clock.now().date())

    def invalidate(self):
        self._session = None

    async def session(self) -> Session:
        async with self._lock:
            if self.session_valid():
                return self._session
            totp = pyotp.TOTP(self.cfg.totp_secret.replace(" ", ""))
            code = totp.at(int(self.clock.time()))
            if code == self._last_totp:  # never replay a one-time code
                await asyncio.sleep(totp.interval - self.clock.time() % totp.interval + 1)
                code = totp.at(int(self.clock.time()))
            self._last_totp = code
            body = {"clientcode": self.cfg.client_code, "password": self.cfg.password, "totp": code}
            try:
                async with self.http.post(self.base + LOGIN, json=body, headers=self.headers()) as r:
                    data = await r.json(content_type=None)
                if not data or not data.get("status"):
                    raise AuthError(f"login rejected: {data and data.get('errorcode')} "
                                    f"{data and data.get('message')}")
                d = data["data"]
                self._session = Session(d["jwtToken"].removeprefix("Bearer "), d["feedToken"],
                                        self.clock.now().date())
            except Exception as e:
                self.failures += 1
                self.last_error = self.redact(f"{type(e).__name__}: {e}")
                raise AuthError(self.last_error) from None
            self.failures, self.last_error = 0, None
            self.logins += 1
            return self._session

    async def master(self) -> bytes:
        async with self.http.get(self.master_url) as r:
            r.raise_for_status()
            return await r.read()

    def history_calls_last_hour(self) -> int:
        now = self.mono()
        return sum(1 for t in self._calls if now - t < 3600)

    async def _throttle(self):
        """Conservative: spaced calls, 100 per minute and a rolling hourly cap below the
        published 5000. The count is in memory, so a restart starts it again at zero."""
        per_hour = self.cfg.history_per_hour
        while True:
            now = self.mono()
            while self._calls and now - self._calls[0] >= 3600:
                self._calls.popleft()
            wait = 0.0
            if self._calls:
                wait = self.cfg.history_spacing_s - (now - self._calls[-1])
            if len(self._calls) >= 100:
                wait = max(wait, 60 - (now - self._calls[-100]))
            if len(self._calls) >= per_hour:
                wait = max(wait, 3600 - (now - self._calls[-per_hour]))
            if wait <= 0:
                self._calls.append(now)
                return
            await self.sleep(wait)

    async def candles(self, token: str, start: datetime, end: datetime) -> dict:
        """{bar start: (o, h, l, c, volume)} with prices in paise."""
        await self._throttle()
        s = await self.session()
        body = {"exchange": "NFO", "symboltoken": token, "interval": "FIVE_MINUTE",
                "fromdate": start.astimezone(IST).strftime("%Y-%m-%d %H:%M"),
                "todate": end.astimezone(IST).strftime("%Y-%m-%d %H:%M")}
        async with self.http.post(self.base + CANDLES, json=body, headers=self.headers(s.jwt)) as r:
            if r.status == 401:
                self.invalidate()
                raise AuthError("session rejected")
            if r.status != 200:
                raise BrokerError(f"history HTTP {r.status}")
            data = await r.json(content_type=None)
        if not data or not data.get("status"):
            code = (data or {}).get("errorcode")
            if code in AUTH_CODES:
                self.invalidate()
            raise BrokerError(f"history error {code}")
        out = {}
        for row in data.get("data") or []:
            ts = datetime.fromisoformat(row[0]).astimezone(IST)
            o, h, low, c = (round(float(x) * 100) for x in row[1:5])
            if low <= min(o, c) <= max(o, c) <= h and low > 0:
                out[ts] = (o, h, low, c, int(row[5]))
        return out
