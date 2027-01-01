"""Five-minute candle engine. Pure and synchronous.

Rules:
* OHLC only changes when cumulative volume shows a trade, so a stale LTP never creates a candle.
* Volume = cumulative volume at bucket end minus cumulative volume at the previous bucket end,
  which stays correct when packets arrive out of order.
* Nothing is invented: an unobserved bucket becomes an empty REPAIR_PENDING placeholder.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass, field, replace
from datetime import date, datetime

from .clock import BUCKET, IST, Calendar
from .protocol import Tick

BUILDING, PROVISIONAL, FINALIZED = "BUILDING", "PROVISIONAL", "FINALIZED"
INCOMPLETE, REPAIR_PENDING, REPAIRED = "INCOMPLETE", "REPAIR_PENDING", "REPAIRED"
GOOD = {FINALIZED, REPAIRED}


@dataclass
class Candle:
    token: str
    underlying: str
    symbol: str
    expiry: date
    start: datetime
    end: datetime
    open: int | None = None
    high: int | None = None
    low: int | None = None
    close: int | None = None
    volume: int | None = None
    state: str = BUILDING
    source: str = "live"
    reasons: list[str] = field(default_factory=list)
    revision: int = 1
    attempts: int = 0
    first_ts: int = 0
    last_ts: int = 0
    end_cum: int | None = None
    base_override: int | None = None

    @property
    def key(self):
        return (self.token, self.expiry, self.start)

    def damage(self, reason: str):
        if reason not in self.reasons:
            self.reasons.append(reason)

    def copy(self) -> "Candle":
        return replace(self, reasons=list(self.reasons))

    def as_dict(self) -> dict:
        d = asdict(self)
        for k in ("first_ts", "last_ts", "end_cum", "base_override"):
            d.pop(k)
        return d


def should_replace(old: Candle | None, new: Candle) -> bool:
    """Single merge rule for every writer (live, placeholder, history)."""
    if old is None:
        return True
    same = all(getattr(old, k) == getattr(new, k)
               for k in ("open", "high", "low", "close", "volume", "state", "attempts"))
    if same:
        return False
    if new.source == "verified":  # end-of-day check: exchange history overrides live data
        return True
    if new.state == PROVISIONAL:
        return old.state in (BUILDING, PROVISIONAL)
    if old.state in GOOD:
        # only a late tick on live data may demote a good candle; history never overwrites it
        return new.state == REPAIR_PENDING and "late_tick" in new.reasons
    if new.open is None and old.open is not None:
        return False
    if old.state == INCOMPLETE and new.state == REPAIR_PENDING:
        return False
    return True


@dataclass
class _Token:
    underlying: str
    symbol: str
    expiry: date
    day: date | None = None
    last_ts: int = 0
    last_cum: int | None = None
    floor: int = 0  # cumulative volume at the end of the last closed bucket
    pointer: int = 0  # index of the next bucket to close
    tainted: int | None = None  # ms since which data may be missing
    open_: dict = field(default_factory=dict)
    closed: dict = field(default_factory=dict)  # recent closed candles
    done: set = field(default_factory=set)


class CandleEngine:
    def __init__(self, calendar: Calendar, grace_s: float = 5.0):
        self.cal, self.grace = calendar, grace_s
        self.tokens: dict[str, _Token] = {}
        self.stats: Counter = Counter()
        self.live_since: int | None = None  # ms at which the current feed was subscribed
        self.latest: dict[str, Candle] = {}

    def register(self, token: str, underlying: str, symbol: str, expiry: date):
        t = self.tokens.get(token)
        if t is None or t.expiry != expiry:
            self.tokens[token] = _Token(underlying, symbol, expiry)

    def retain(self, tokens: set[str]):
        for tok in set(self.tokens) - tokens:
            del self.tokens[tok]
            self.latest.pop(tok, None)

    def mark_done(self, token: str, start: datetime):
        """Restart recovery: this bucket already has a good persisted candle."""
        t = self.tokens.get(token)
        if t:
            self._roll(t, start.astimezone(IST).date())
            t.done.add(start.astimezone(IST))

    def mark_gap(self, since_ms: int):
        self.live_since = None
        for t in self.tokens.values():
            t.tainted = since_ms if t.tainted is None else min(t.tainted, since_ms)

    def _roll(self, t: _Token, day: date):
        if t.day != day:
            t.day, t.last_ts, t.last_cum, t.floor, t.pointer = day, 0, None, 0, 0
            t.open_, t.closed, t.done = {}, {}, set()
            if t.tainted is not None and datetime.fromtimestamp(t.tainted / 1000, IST).date() < day:
                t.tainted = None

    def _new(self, token: str, t: _Token, start: datetime) -> Candle:
        return Candle(token, t.underlying, t.symbol, t.expiry, start, start + BUCKET)

    def _base(self, t: _Token, c: Candle) -> int:
        if c.base_override is not None:
            return c.base_override
        prior = [o for s, o in t.open_.items() if s < c.start and o.end_cum is not None]
        return max(prior, key=lambda o: o.start).end_cum if prior else t.floor

    def on_tick(self, tick: Tick) -> list[Candle]:
        t = self.tokens.get(tick.token)
        if t is None:
            self.stats["unknown_token"] += 1
            return []
        if tick.exch_ts > tick.recv_ts + 60_000:
            self.stats["future_timestamp"] += 1
            return []
        ts = datetime.fromtimestamp(tick.exch_ts / 1000, IST)
        session = self.cal.session(ts.date())
        if not session or (t.day and ts.date() < t.day):
            self.stats["out_of_session"] += 1
            return []
        self._roll(t, ts.date())
        start = self.cal.bucket(ts)
        if start is None:
            self.stats["out_of_session"] += 1
            if ts < session[0]:  # pre-open volume becomes the baseline
                t.floor = t.last_cum = tick.volume
                t.last_ts = tick.exch_ts
            return []
        if start in t.done:
            return self._late(t, start, tick)

        in_order = tick.exch_ts >= t.last_ts
        if not in_order:
            self.stats["out_of_order"] += 1
        c = t.open_.get(start)
        if c is None:
            c = t.open_[start] = self._new(tick.token, t, start)

        if t.last_cum is None:  # first observation today
            open_ms = int(session[0].timestamp() * 1000)
            covered = self.live_since is not None and self.live_since <= open_ms
            if not (start == session[0] and covered):
                c.base_override = tick.volume
                c.damage("joined_late")
        elif tick.exch_ts > t.last_ts and tick.volume < t.last_cum:
            self.stats["volume_reset"] += 1
            c.damage("volume_reset")
            c.base_override, c.end_cum = tick.volume, tick.volume
            t.last_cum = tick.volume

        if t.tainted is not None:
            for s in self.cal.buckets(ts.date()):
                if s + BUCKET > datetime.fromtimestamp(t.tainted / 1000, IST) and s <= start \
                        and s not in t.done:
                    t.open_.setdefault(s, self._new(tick.token, t, s)).damage("feed_gap")
            t.tainted = None

        traded = tick.volume > self._base(t, c)
        if in_order and t.last_cum is not None:
            traded = traded and tick.volume > t.last_cum
        c.end_cum = tick.volume if c.end_cum is None else max(c.end_cum, tick.volume)
        if traded:
            p = tick.ltp
            if c.open is None or tick.exch_ts < c.first_ts:
                c.open, c.first_ts = p, tick.exch_ts
            if c.close is None or tick.exch_ts >= c.last_ts:
                c.close, c.last_ts = p, tick.exch_ts
            c.high = p if c.high is None else max(c.high, p)
            c.low = p if c.low is None else min(c.low, p)
        if in_order:
            t.last_ts, t.last_cum = tick.exch_ts, tick.volume
        elif t.last_cum is None:
            t.last_cum = tick.volume
        return []

    def _late(self, t: _Token, start: datetime, tick: Tick) -> list[Candle]:
        c = t.closed.get(start)
        if c is None or c.open is None or c.end_cum is None:
            return []
        changes = tick.volume > c.end_cum or (
            tick.volume > c.end_cum - (c.volume or 0) and not c.low <= tick.ltp <= c.high)
        if not changes:
            return []
        self.stats["late_after_close"] += 1
        c.damage("late_tick")
        c.state = REPAIR_PENDING
        c.revision += 1
        return [c.copy()]

    def flush(self, now: datetime, alive_ms: float | None = None) -> list[Candle]:
        """Advance candle states by wall clock; returns candles that need persisting.

        alive_ms is when the feed last delivered any packet. A candle is only final if data was
        still arriving at its end; a socket can be dead for a while before anyone notices.
        """
        out: list[Candle] = []
        session = self.cal.session(now.date())
        if not session:
            return out
        buckets = self.cal.buckets(now.date())
        for token, t in self.tokens.items():
            self._roll(t, now.date())
            while t.pointer < len(buckets):
                start = buckets[t.pointer]
                end = start + BUCKET
                if now < end:
                    break
                c = t.open_.get(start)
                if start in t.done:  # filled from history: keep the volume baseline moving
                    if c and c.end_cum is not None:
                        t.floor = c.end_cum
                    t.open_.pop(start, None)
                    t.pointer += 1
                    continue
                if (now - end).total_seconds() < self.grace:
                    if c and c.state == BUILDING:
                        c.volume = c.end_cum - self._base(t, c) if c.end_cum is not None else None
                        c.state = PROVISIONAL
                        out.append(c.copy())
                    break
                unconfirmed = alive_ms is not None and alive_ms < (end.timestamp() - 2) * 1000
                if unconfirmed and c and c.open is not None \
                        and (now - end).total_seconds() < max(self.grace, 10):
                    break  # give a quiet feed a moment before judging
                c = c or self._new(token, t, start)
                if unconfirmed:
                    c.damage("feed_unconfirmed")
                if c.end_cum is not None:
                    c.volume = c.end_cum - self._base(t, c)
                if t.tainted is not None and end.timestamp() * 1000 > t.tainted:
                    c.damage("feed_gap")
                if c.open is None:
                    c.damage("no_trade_observed")
                    c.volume = None
                elif not (c.low <= min(c.open, c.close) <= max(c.open, c.close) <= c.high) \
                        or c.volume is None or c.volume < 0:
                    c.damage("integrity")
                c.state = REPAIR_PENDING if c.reasons else FINALIZED
                self.stats[c.state] += 1
                if c.end_cum is not None:
                    t.floor = c.end_cum
                t.open_.pop(start, None)
                t.closed[start] = c
                if len(t.closed) > 3:
                    t.closed.pop(min(t.closed))
                t.done.add(start)
                t.pointer += 1
                self.latest[token] = c
                out.append(c.copy())
        return out
