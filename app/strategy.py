"""CALL/PUT entries on closed 5-minute candles, then exit management while a trade is open."""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import datetime, time, timedelta
from math import isfinite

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
    relative_volume: float = 1.0
    volume_classification: str = "normal"
    volume_increasing: bool = False
    volume_score: int = 0
    market_regime: str = "mixed"
    trend_efficiency: float = 0.0
    ema_gap_atr: float = 0.0
    quality_score: float = 0.0
    quality_breakdown: dict[str, float] | None = None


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
    stop_trigger: float | None = None
    exit_source: str = "unknown"

    @property
    def adverse_slippage(self) -> float | None:
        """Positive values are adverse to the trade; only defined for stop exits."""
        if self.stop_trigger is None:
            return None
        direction = 1 if self.side == "CALL" else -1
        return (self.stop_trigger - self.price) * direction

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


def entry_candle_quality(s: Snap | None, side: str, cfg) -> str | None:
    """Return a rejection reason, or None when a closed entry candle passes P2.

    Body and close-position ratios use the full high-low range; wick size is compared
    with the real body. CALLs need
    a bullish body, limited upper (counter-trend) wick, and a close near the high.
    PUTs use the exact mirror image. Invalid or incomplete OHLC fails closed.
    """
    if s is None or side not in ("CALL", "PUT") or s.open is None:
        return "invalid_ohlc"
    values = (s.open, s.high, s.low, s.close)
    if not all(isfinite(float(value)) for value in values):
        return "invalid_ohlc"
    o, h, low, c = map(float, values)
    candle_range = h - low
    if candle_range <= 0 or h < max(o, c) or low > min(o, c):
        return "invalid_ohlc"

    thresholds = (
        cfg.entry_min_body_ratio,
        cfg.entry_max_opposing_wick_to_body,
        cfg.entry_close_position,
    )
    if (not all(isfinite(float(value)) for value in thresholds)
            or not 0 < cfg.entry_min_body_ratio <= 1
            or not 0 < cfg.entry_max_opposing_wick_to_body <= 2
            or not 0.5 < cfg.entry_close_position <= 1):
        return "invalid_quality_config"

    body_ratio = abs(c - o) / candle_range
    if body_ratio < cfg.entry_min_body_ratio:
        return "weak_body"

    if side == "CALL":
        if c <= o:
            return "wrong_direction"
        opposing_wick_ratio = (h - c) / abs(c - o)
        close_position = (c - low) / candle_range
        if opposing_wick_ratio > cfg.entry_max_opposing_wick_to_body:
            return "opposing_wick"
        if close_position < cfg.entry_close_position:
            return "close_position"
    else:
        if c >= o:
            return "wrong_direction"
        opposing_wick_ratio = (c - low) / abs(c - o)
        close_position = (h - c) / candle_range
        if opposing_wick_ratio > cfg.entry_max_opposing_wick_to_body:
            return "opposing_wick"
        if close_position < cfg.entry_close_position:
            return "close_position"
    return None


@dataclass(frozen=True)
class VolumeAssessment:
    relative_volume: float
    classification: str
    increasing: bool
    score: int


def volume_confirmation(prior_bars: list, current_volume: float, cfg) -> tuple[VolumeAssessment | None, str | None]:
    """Classify current closed-candle volume against the prior same-instrument bars.

    The current candle is excluded from the baseline. Low participation below the
    configured floor is rejected; weak/normal participation is allowed. Increasing
    volume and stronger RVOL contribute a small tie-break ranking score.
    """
    try:
        lookback = int(cfg.volume_lookback_bars)
        minimum = float(cfg.volume_min_relative)
        good = float(cfg.volume_good_relative)
        strong = float(cfg.volume_strong_relative)
        very_high = float(cfg.volume_very_high_relative)
    except (AttributeError, TypeError, ValueError, OverflowError):
        return None, "invalid_volume_config"
    if (lookback < 3 or not all(isfinite(v) for v in (minimum, good, strong, very_high))
            or not 0 < minimum <= 1 or not 1 <= good < strong < very_high):
        return None, "invalid_volume_config"
    if len(prior_bars) < lookback:
        return None, "insufficient_volume_history"
    try:
        baseline_bars = prior_bars[-lookback:]
        baseline = [float(bar[4]) for bar in baseline_bars if len(bar) >= 5]
        current = float(current_volume)
    except (TypeError, ValueError, IndexError, OverflowError):
        return None, "invalid_volume"
    if (len(baseline) != lookback or not all(isfinite(v) and v >= 0 for v in baseline)
            or not isfinite(current) or current < 0):
        return None, "invalid_volume"
    average = sum(baseline) / lookback
    if average <= 0:
        return None, "invalid_volume_history"
    relative = current / average
    if not isfinite(relative):
        return None, "invalid_volume"
    if relative < minimum:
        return None, "low_relative_volume"

    if relative < 1.0:
        classification = "weak"
    elif relative < good:
        classification = "normal"
    elif relative < strong:
        classification = "good"
    elif relative < very_high:
        classification = "strong"
    else:
        classification = "very_high"

    increasing = False
    try:
        previous_two = [float(bar[4]) for bar in prior_bars[-2:]]
        increasing = (len(previous_two) == 2 and all(isfinite(v) and v >= 0 for v in previous_two)
                      and current > previous_two[1] > previous_two[0])
    except (TypeError, ValueError, IndexError, OverflowError):
        increasing = False
    score = (int(relative >= good) + int(relative >= strong)
             + int(relative >= very_high) + int(increasing))
    return VolumeAssessment(relative, classification, increasing, score), None


@dataclass(frozen=True)
class RegimeAssessment:
    classification: str
    efficiency: float
    ema_gap_atr: float


def market_regime(snap: Snap | None, prior_bars: list, cfg) -> tuple[RegimeAssessment | None, str | None]:
    """Detect a clearly sideways market using closed-bar efficiency and EMA spread.

    Efficiency ratio is net close-to-close movement divided by total absolute
    close-to-close movement. EMA separation is normalized by ATR. Only a market
    that is weak on BOTH measures is rejected; mixed conditions remain eligible.
    """
    try:
        lookback = int(cfg.regime_lookback_bars)
        sideways_eff = float(cfg.regime_sideways_efficiency_max)
        sideways_gap = float(cfg.regime_sideways_ema_gap_atr_max)
        trend_eff = float(cfg.regime_trending_efficiency_min)
        trend_gap = float(cfg.regime_trending_ema_gap_atr_min)
    except (AttributeError, TypeError, ValueError, OverflowError):
        return None, "invalid_regime_config"
    limits = (sideways_eff, sideways_gap, trend_eff, trend_gap)
    if (lookback < 4 or not all(isfinite(v) for v in limits)
            or not 0 <= sideways_eff < trend_eff <= 1
            or not 0 <= sideways_gap < trend_gap):
        return None, "invalid_regime_config"
    if snap is None or len(prior_bars) < lookback - 1:
        return None, "insufficient_regime_history"
    try:
        closes = [float(bar[3]) for bar in prior_bars[-(lookback - 1):]] + [float(snap.close)]
        atr = float(snap.atr)
        ema9, ema21 = float(snap.ema9), float(snap.ema21)
    except (TypeError, ValueError, IndexError, OverflowError):
        return None, "invalid_regime_data"
    if (len(closes) != lookback or not all(isfinite(v) and v > 0 for v in closes)
            or not isfinite(atr) or atr <= 0
            or not isfinite(ema9) or not isfinite(ema21)):
        return None, "invalid_regime_data"
    path = sum(abs(closes[i] - closes[i - 1]) for i in range(1, len(closes)))
    efficiency = abs(closes[-1] - closes[0]) / path if path > 0 else 0.0
    gap = abs(ema9 - ema21) / atr
    if not isfinite(efficiency) or not isfinite(gap):
        return None, "invalid_regime_data"
    if efficiency < sideways_eff and gap < sideways_gap:
        return RegimeAssessment("sideways", efficiency, gap), "sideways_market"
    classification = ("trending" if efficiency >= trend_eff and gap >= trend_gap
                      else "mixed")
    return RegimeAssessment(classification, efficiency, gap), None


 
def signal_quality_score(snap: Snap, side: str, stop: float,
                         volume: VolumeAssessment, regime: RegimeAssessment) -> tuple[float, dict[str, float]]:
    """Return a transparent 0-10 quality score for an already-valid setup.

    This is ranking only: it never rejects an entry. Component maxima sum to 10.
    """
    trend = max(0.0, min(2.5, (float(snap.adx) - 15.0) / 20.0 * 2.5))
    o, h, low, close = map(float, (snap.open, snap.high, snap.low, snap.close))
    span = h - low
    body = abs(close - o)
    body_ratio = body / span if span > 0 else 0.0
    if side == "CALL":
        wick_ratio = (h - close) / body if body > 0 else float("inf")
        close_position = (close - low) / span if span > 0 else 0.0
    else:
        wick_ratio = (close - low) / body if body > 0 else float("inf")
        close_position = (h - close) / span if span > 0 else 0.0
    candle_body = max(0.0, min(1.0, (body_ratio - 0.55) / 0.45))
    candle_wick = max(0.0, min(0.5, (0.5 - wick_ratio) / 0.5 * 0.5))
    candle_close = max(0.0, min(0.5, (close_position - 0.75) / 0.25 * 0.5))
    candle = candle_body + candle_wick + candle_close
    volume_points = max(0.0, min(1.4, (volume.relative_volume - 0.70) / 1.30 * 1.4))
    if volume.increasing:
        volume_points = min(1.5, volume_points + 0.1)
    regime_points = 1.5 if regime.classification == "trending" else 0.9
    extension_atr = abs(float(snap.close) - float(snap.ema9)) / float(snap.atr)
    extension = max(0.0, min(1.0, 1.0 - extension_atr / 1.2))
    risk_atr = abs(float(snap.close) - float(stop)) / float(snap.atr)
    stop_points = max(0.0, min(1.5, 1.5 * (2.5 - risk_atr) / 1.5))
    parts = {
        "trend": round(trend, 2), "candle": round(candle, 2),
        "volume": round(volume_points, 2), "regime": round(regime_points, 2),
        "extension": round(extension, 2), "stop": round(stop_points, 2),
    }
    return round(sum(parts.values()), 1), parts


def hybrid_stop(side: str, entry: float, atr: float, prior_bars: list, cfg) -> float | None:
    """Return a stop beyond ATR and the latest confirmed 2-left/2-right swing.

    The signal candle is excluded. A pivot is used only after two subsequent
    closed candles confirm it; absent pivots or excessive risk reject the entry.
    """
    if side not in ("CALL", "PUT") or atr is None or not isfinite(atr) or atr <= 0:
        return None
    if not isfinite(entry) or entry <= 0:
        return None
    lookback = cfg.stop_swing_lookback
    if lookback < 5 or len(prior_bars) < lookback:
        return None
    window = prior_bars[-lookback:]
    if any(len(bar) < 5 or not all(isfinite(float(v)) for v in bar[:4])
           or float(bar[1]) < float(bar[2]) for bar in window):
        return None

    # Search backwards so the most recent confirmed pivot is selected.
    swing = None
    for i in range(len(window) - 3, 1, -1):
        left, pivot, right = window[i - 2:i], window[i], window[i + 1:i + 3]
        if side == "CALL":
            level = float(pivot[2])
            if level <= min(float(bar[2]) for bar in left) and level < min(float(bar[2]) for bar in right):
                swing = level
                break
        else:
            level = float(pivot[1])
            if level >= max(float(bar[1]) for bar in left) and level > max(float(bar[1]) for bar in right):
                swing = level
                break
    if swing is None:
        return None

    buffer = cfg.stop_swing_buffer_atr * atr
    atr_distance = cfg.stop_atr * atr
    if side == "CALL":
        stop = min(entry - atr_distance, swing - buffer)
        risk = entry - stop
    else:
        stop = max(entry + atr_distance, swing + buffer)
        risk = stop - entry
    if risk <= 0 or risk > cfg.max_stop_atr * atr:
        return None
    return stop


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
        # Fire only on the bar where the technical setup appears, with trend strength rising.
        if not side or side == setup(prev, self.cfg) or cur.adx <= prev.adx:
            return None
        rejection = entry_candle_quality(cur, side, self.cfg)
        if rejection:
            self.stats[f"entry_candle_rejected_{rejection}"] += 1
            return None
        prior = [bar for bar_start, bar in sorted(s.bars.items()) if bar_start < cur.start]
        current_bar = s.bars.get(cur.start)
        if current_bar is None or len(current_bar) < 5:
            self.stats["entry_volume_rejected_invalid_volume"] += 1
            return None
        volume, volume_rejection = volume_confirmation(prior, current_bar[4], self.cfg)
        if volume_rejection:
            self.stats[f"entry_volume_rejected_{volume_rejection}"] += 1
            return None
        regime, regime_rejection = market_regime(cur, prior, self.cfg)
        if regime_rejection:
            self.stats[f"entry_regime_rejected_{regime_rejection}"] += 1
            return None
        if now < self.cooldown.get(token, now):
            return None
        stop = hybrid_stop(side, cur.close, cur.atr, prior, self.cfg)
        if stop is None:
            self.stats["stop_rejected"] += 1
            return None
        quality_score, quality_breakdown = signal_quality_score(cur, side, stop, volume, regime)
        self.stats[side] += 1
        self.stats["hybrid_stop_accepted"] += 1
        self.stats["entry_candle_accepted"] += 1
        self.stats["entry_volume_accepted"] += 1
        self.stats[f"entry_volume_{volume.classification}"] += 1
        if volume.increasing:
            self.stats["entry_volume_increasing"] += 1
        self.stats[f"entry_regime_{regime.classification}"] += 1
        return Signal(token, side, cur.close, stop, cur, volume.relative_volume,
                      volume.classification, volume.increasing, volume.score,
                      regime.classification, regime.efficiency, regime.ema_gap_atr,
                      quality_score, quality_breakdown)

    def open(self, sig: Signal, now: datetime):
        self.trades[sig.token] = Trade(sig.side, sig.price, sig.stop, now, sig.snap.start)

    def _close(self, token: str, price: float, reason: str, now: datetime,
               stop_trigger: float | None = None, exit_source: str = "unknown") -> Exit:
        t = self.trades.pop(token)
        self.cooldown[token] = now + timedelta(minutes=self.cfg.cooldown_min)
        self.stats["exits"] += 1
        return Exit(token, t.side, price, t.entry, reason,
                    int((now - t.opened).total_seconds() // 60), stop_trigger, exit_source)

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
        if reason == "stop hit":
            # OHLC cannot reveal the exact intrabar fill. If the candle opens
            # beyond the stop, use that worse open; otherwise model a stop-price fill.
            gap_through = s.open is not None and (
                (s.open < t.stop) if t.side == "CALL" else (s.open > t.stop))
            fill = s.open if gap_through else t.stop
            return self._close(token, fill, reason, now, stop_trigger=t.stop,
                               exit_source="candle_open_gap_estimate" if gap_through else "candle_stop_estimate")
        if reason:
            return self._close(token, s.close, reason, now, exit_source="candle_close")
        trail = s.close - k * self.cfg.trail_atr * s.atr
        # A trailing update may tighten risk, never widen the original or prior stop.
        t.stop = max(t.stop, trail) if k == 1 else min(t.stop, trail)
        return None

    def on_price(self, token: str, ltp: float, now: datetime) -> Exit | None:
        """Live-tick stop and end-of-day square-off."""
        t = self.trades.get(token)
        if not t:
            return None
        if now.time() >= time.fromisoformat(self.cfg.square_off):
            return self._close(token, ltp, "square-off time", now, exit_source="live_ltp_observed")
        if (ltp <= t.stop) if t.side == "CALL" else (ltp >= t.stop):
            return self._close(token, ltp, "stop hit (live)", now,
                               stop_trigger=t.stop, exit_source="live_ltp_observed")
        return None

    def new_day(self):
        self.trades.clear()
        self.cooldown.clear()
        self.stats.clear()

    def retain(self, tokens: set[str]):
        for tok in set(self.series) - tokens:
            del self.series[tok]
            self.trades.pop(tok, None)
