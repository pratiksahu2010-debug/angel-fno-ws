"""CALL/PUT entries on closed 5-minute candles, then exit management while a trade is open."""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import datetime, time, timedelta

from .clock import BUCKET
from .indicators import Indicators, Snap

KEEP = 450  # bars per contract (about 6 sessions)


@dataclass
class Signal:
    token: str
    side: str  # CALL or PUT
    price: float
    stop: float
    snap: Snap


@dataclass
class Trade:
    side: str
    entry: float
    stop: float
    opened: datetime
    bar: datetime


@dataclass
class Exit:
    token: str
    side: str
    price: float
    entry: float
    reason: str
    minutes: int

    @property
    def points(self) -> float:
        return (self.price - self.entry) * (1 if self.side == "CALL" else -1)


class _Series:
    def __init__(self):
        self.bars: dict = {}
        self.ind = Indicators()
        self.cur: Snap | None = None
        self.prev: Snap | None = None

    def put(self, items) -> bool:
        """Apply [(start, bar)]. Appends are O(1); corrections and back-fill replay once."""
        changed = sorted((s, b) for s, b in items if self.bars.get(s) != b)
        if not changed:
            return False
        append = self.cur is None or changed[0][0] > self.cur.start
        self.bars.update(changed)
        if len(self.bars) > KEEP or not append:
            self.bars = {s: self.bars[s] for s in sorted(self.bars)[-KEEP:]}
        if not append:
            self.ind, self.cur, self.prev = Indicators(), None, None
            changed = list(self.bars.items())
        for s, b in changed:
            self.prev, self.cur = self.cur, self.ind.update(s, *b)
        return True


def setup(s: Snap | None, cfg) -> str | None:
    if not s or not s.ready or s.adx < cfg.adx_min:
        return None
    if abs(s.close - s.ema9) > cfg.max_extension_atr * s.atr:  # do not chase
        return None
    if s.ema9 > s.ema21 and s.close > s.vwap and s.pdi > s.mdi and 55 <= s.rsi <= 72:
        return "CALL"
    if s.ema9 < s.ema21 and s.close < s.vwap and s.mdi > s.pdi and 28 <= s.rsi <= 45:
        return "PUT"
    return None


class Strategy:
    def __init__(self, cfg):
        self.cfg = cfg
        self.series: dict[str, _Series] = {}
        self.trades: dict[str, Trade] = {}
        self.cooldown: dict[str, datetime] = {}
        self.stats: Counter = Counter()

    def add(self, token: str, items: list, now: datetime, eligible: bool):
        """items = [(start, (o, h, l, c, volume))] in rupees. Returns a Signal, an Exit or None."""
        s = self.series.setdefault(token, _Series())
        if not s.put(items):
            return None
        cur, prev = s.cur, s.prev
        start, end = cur.start, cur.start + BUCKET
        fresh = timedelta(0) <= now - end <= timedelta(seconds=self.cfg.fresh_s)
        if token in self.trades:
            return self._manage(token, cur, now)
        if not (eligible and fresh and cur.ready and cur.count >= self.cfg.min_bars
                and prev and prev.start == start - BUCKET and prev.ready):
            return None
        if not time.fromisoformat(self.cfg.entry_from) <= end.time() <= time.fromisoformat(self.cfg.entry_to):
            return None
        side = setup(cur, self.cfg)
        # fire only on the bar where the setup appears, with trend strength rising
        if not side or side == setup(prev, self.cfg) or cur.adx <= prev.adx:
            return None
        if now < self.cooldown.get(token, now):
            return None
        d = self.cfg.stop_atr * cur.atr
        self.stats[side] += 1
        return Signal(token, side, cur.close, cur.close - d if side == "CALL" else cur.close + d, cur)

    def open(self, sig: Signal, now: datetime):
        self.trades[sig.token] = Trade(sig.side, sig.price, sig.stop, now, sig.snap.start)

    def _close(self, token: str, price: float, reason: str, now: datetime) -> Exit:
        t = self.trades.pop(token)
        self.cooldown[token] = now + timedelta(minutes=self.cfg.cooldown_min)
        self.stats["exits"] += 1
        return Exit(token, t.side, price, t.entry, reason, int((now - t.opened).total_seconds() // 60))

    def _manage(self, token: str, s: Snap, now: datetime) -> Exit | None:
        t = self.trades[token]
        if s.start <= t.bar or not s.ready:
            return None
        k = 1 if t.side == "CALL" else -1
        reason = None
        if (s.low <= t.stop) if k == 1 else (s.high >= t.stop):
            reason = "stop hit"
        elif k * (s.close - s.ema21) < 0:
            reason = "close crossed EMA21"
        elif k * (s.ema9 - s.ema21) < 0:
            reason = "EMA 9/21 crossed back"
        elif k * (s.pdi - s.mdi) < 0:
            reason = "DI crossed against"
        elif now - t.opened >= timedelta(minutes=self.cfg.time_stop_min) and k * (s.close - t.entry) <= 0:
            reason = f"no progress in {self.cfg.time_stop_min} min"
        if reason:
            return self._close(token, t.stop if reason == "stop hit" else s.close, reason, now)
        trail = s.close - k * self.cfg.trail_atr * s.atr
        t.stop = max(t.stop, trail) if k == 1 else min(t.stop, trail)
        return None

    def on_price(self, token: str, ltp: float, now: datetime) -> Exit | None:
        """Live-tick stop and end-of-day square-off."""
        t = self.trades.get(token)
        if not t:
            return None
        if now.time() >= time.fromisoformat(self.cfg.square_off):
            return self._close(token, ltp, "square-off time", now)
        if (ltp <= t.stop) if t.side == "CALL" else (ltp >= t.stop):
            return self._close(token, ltp, "stop hit (live)", now)
        return None

    def new_day(self):
        self.trades.clear()
        self.cooldown.clear()
        self.stats.clear()

    def retain(self, tokens: set[str]):
        for tok in set(self.series) - tokens:
            del self.series[tok]
            self.trades.pop(tok, None)
