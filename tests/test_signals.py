from datetime import timedelta

import pytest
from aiohttp.test_utils import TestClient, TestServer

from app.indicators import Indicators, Snap
from app.instruments import Contract
from app.service import Service
from app.strategy import (RegimeAssessment, Signal, Strategy, VolumeAssessment,
                          entry_candle_quality, market_regime, signal_quality_score,
                          volume_confirmation)
from app.web import build_app

from .conftest import at, clock_at


def bars(n, step, start=at(9, 15)):
    p = 1000.0
    for i in range(n):
        p += step if i % 3 else -step / 2
        yield start + timedelta(minutes=5 * i), (p - step / 2, p + 1, p - 1, p, 100)


def test_indicators_trend():
    ind = Indicators()
    for s, b in bars(60, 2):
        snap = ind.update(s, *b)
    assert snap.ready and snap.ema9 > snap.ema21 and snap.pdi > snap.mdi and snap.rsi > 50


def test_correction_replays_series(cfg):
    a, b = Strategy(cfg), Strategy(cfg)
    data = list(bars(50, 2))
    for s, x in data:
        a.add("1", [(s, x)], at(15, 0), False)
    for s, x in data[:20] + data[21:] + data[20:21]:
        b.add("1", [(s, x)], at(15, 0), False)
    assert a.series["1"].cur == b.series["1"].cur


def test_gap_through_stop_uses_worse_candle_open_for_call_and_put(cfg):
    for side in ("CALL", "PUT"):
        st = Strategy(cfg)
        history = list(bars(60, 2))
        for start, candle in history:
            st.add("1", [(start, candle)], at(15, 0), False)
        snap = st.series["1"].cur
        stop = snap.close - 1.0 if side == "CALL" else snap.close + 1.0
        signal = Signal("1", side, snap.close, stop, snap)
        st.open(signal, snap.start + timedelta(minutes=5, seconds=10))

        gap_open = stop - 2.0 if side == "CALL" else stop + 2.0
        candle = (gap_open, gap_open + 1.0, gap_open - 1.0, gap_open, 100)
        event = st.add("1", [(snap.start + timedelta(minutes=5), candle)],
                       snap.start + timedelta(minutes=10, seconds=10), False)

        assert event is not None
        assert event.price == gap_open
        assert event.stop_trigger == stop
        assert event.adverse_slippage == 2.0
        assert event.exit_source == "candle_open_gap_estimate"


def test_live_stop_exit_reports_observed_ltp_and_adverse_slippage(cfg):
    st = Strategy(cfg)
    for start, candle in bars(60, 2):
        st.add("1", [(start, candle)], at(15, 0), False)
    snap = st.series["1"].cur
    stop = snap.close - 1.0
    st.open(Signal("1", "CALL", snap.close, stop, snap),
            snap.start + timedelta(minutes=5, seconds=10))

    event = st.on_price("1", stop - 0.75, snap.start + timedelta(minutes=6))
    assert event is not None
    assert event.price == stop - 0.75
    assert event.stop_trigger == stop
    assert event.adverse_slippage == 0.75
    assert event.exit_source == "live_ltp_observed"


def test_signal_then_exit(cfg):
    # Keep this lifecycle test independent of entry-pattern timing. Hybrid-stop
    # selection and entry qualification are covered by their focused tests.
    st = Strategy(cfg)
    history = list(bars(60, 2))
    for start, candle in history:
        st.add("1", [(start, candle)], at(15, 0), False)

    snap = st.series["1"].cur
    assert snap.ready
    signal = Signal("1", "CALL", snap.close, snap.close - 1.0, snap)
    opened = snap.start + timedelta(minutes=5, seconds=10)
    st.open(signal, opened)

    next_start = snap.start + timedelta(minutes=5)
    next_price = snap.close
    exit_event = st.add(
        "1",
        [(next_start, (next_price - 0.5, next_price + 1.0, next_price - 2.0,
                       next_price - 1.0, 100))],
        next_start + timedelta(minutes=5, seconds=10),
        False,
    )

    assert isinstance(signal, Signal)
    assert exit_event is not None and hasattr(exit_event, "reason")
    assert exit_event.side == signal.side
    assert exit_event.reason == "stop hit"
    assert exit_event.price == signal.stop


async def test_history_to_telegram_and_health(cfg):
    sent = []

    class Tg:
        error = None

        def send(self, text, ttl=300, key=None):
            sent.append(text)

    rows = {s: tuple(int(v * 100) for v in b[:4]) + (b[4],) for s, b in bars(30, 2)}

    class Broker:
        failures = 0

        async def candles(self, *a):
            return rows

    cfg.min_bars, cfg.max_extension_atr = 20, 10
    svc = Service(cfg, clock=clock_at(at(11, 45, 10)), broker=Broker(), telegram=Tg())
    svc.engine.register("1", "U001", "U001FUT", at(9, 15).date())
    svc.pending["1"] = {at(9, 15): 0}
    await svc.load("1")
    assert "1" in svc.warmed and not svc.pending["1"]
    assert svc.strategy.series["1"].cur.count == 30

    async with TestClient(TestServer(build_app(svc))) as c:
        r = await c.get("/ping")
        assert r.status == 204 and await r.text() == ""
        assert (await c.get("/health")).status == 200


@pytest.mark.asyncio
async def test_dispatch_caps_and_formats(cfg):
    sent = []

    class Tg:
        error = None

        def send(self, text, ttl=300, key=None):
            sent.append(text)

    svc = Service(cfg, clock=clock_at(at(11, 0)), telegram=Tg())
    snap = Snap(at(10, 55), 100, 101, 99, 100, 99, 99, 60, 2, 30, 10, 25, 200)
    for i in range(8):
        tok = str(i)
        svc.names[tok] = Contract(f"U{i}", tok, f"U{i}FUT", "NFO", at(10, 0).date(), 1, 0.05)
        svc.queue_candidate(Signal(tok, "CALL", 100.0, 97.0, snap))
    svc.clock = clock_at(at(11, 0, 3))  # 2s window from first candidate arrival
    await svc.dispatch()
    assert len(sent) == cfg.max_signals_per_bar and "CALL (CE)" in sent[0]
    assert "RVOL 1.00x (normal)" in sent[0]
    assert "https://www.tradingview.com/chart/?symbol=NSE%3AU0" in sent[0]
    # Replayed candidate on the same finalized candle is suppressed.
    svc.queue_candidate(Signal("0", "CALL", 100.0, 97.0, snap))
    await svc.dispatch()
    assert len(sent) == cfg.max_signals_per_bar
    await svc._send_exit(svc.strategy.on_price("0", 96.0, at(11, 1)))
    assert "EXIT CALL" in sent[-1]
    assert "Stop trigger: 97.00" in sent[-1]
    assert "Adverse slippage: +1.00 pts" in sent[-1]
    assert "Exit source: live_ltp_observed" in sent[-1]
    assert "not a confirmed broker fill" in sent[-1]
    # A later candle is a new setup identity and is not blocked after the prior trade closes.
    later = Snap(at(11, 0), 101, 102, 100, 101, 100, 100, 61, 2, 31, 10, 26, 201)
    svc.clock = clock_at(at(11, 5, 1))
    svc.queue_candidate(Signal("0", "CALL", 101.0, 98.0, later))
    svc.clock = clock_at(at(11, 5, 4))
    await svc.dispatch()
    assert len(sent) == cfg.max_signals_per_bar + 2  # five entries, one exit, one later entry



def test_p2_accepts_strong_directional_call_and_put(cfg):
    call = Snap(at(10, 0), 109, 110, 99, 100, 99, 99, 60, 2, 30, 10, 25, 200, 100)
    put = Snap(at(10, 0), 100, 111, 99, 100, 99, 99, 40, 2, 10, 30, 25, 200, 110)
    assert entry_candle_quality(call, "CALL", cfg) is None
    assert entry_candle_quality(put, "PUT", cfg) is None


def test_p2_rejects_weak_body_wrong_direction_and_opposing_wick(cfg):
    weak = Snap(at(10, 0), 104, 110, 90, 100, 99, 99, 60, 2, 30, 10, 25, 200, 100)
    wrong_direction = Snap(at(10, 0), 90, 111, 89, 100, 99, 99, 60, 2, 30, 10, 25, 200, 110)
    opposing_wick = Snap(at(10, 0), 101, 108, 89, 100, 99, 99, 60, 2, 30, 10, 25, 200, 90)
    assert entry_candle_quality(weak, "CALL", cfg) == "weak_body"
    assert entry_candle_quality(wrong_direction, "CALL", cfg) == "wrong_direction"
    assert entry_candle_quality(opposing_wick, "CALL", cfg) == "opposing_wick"


def test_p2_rejects_close_not_near_directional_extreme(cfg):
    call = Snap(at(10, 0), 100, 104, 90, 100, 99, 99, 60, 2, 30, 10, 25, 200, 90)
    put = Snap(at(10, 0), 94, 104, 90, 100, 99, 99, 40, 2, 10, 30, 25, 200, 104)
    assert entry_candle_quality(call, "CALL", cfg) == "close_position"
    assert entry_candle_quality(put, "PUT", cfg) == "close_position"


def test_p2_fails_closed_for_invalid_ohlc_and_thresholds(cfg):
    zero_range = Snap(at(10, 0), 100, 100, 100, 100, 99, 99, 60, 2, 30, 10, 25, 200, 100)
    missing_open = Snap(at(10, 0), 100, 101, 99, 100, 99, 99, 60, 2, 30, 10, 25, 200)
    assert entry_candle_quality(zero_range, "CALL", cfg) == "invalid_ohlc"
    assert entry_candle_quality(missing_open, "CALL", cfg) == "invalid_ohlc"
    cfg.entry_close_position = 1.2
    assert entry_candle_quality(missing_open, "CALL", cfg) == "invalid_ohlc"
    valid = Snap(at(10, 0), 109, 110, 99, 100, 99, 99, 60, 2, 30, 10, 25, 200, 100)
    assert entry_candle_quality(valid, "CALL", cfg) == "invalid_quality_config"


def test_strategy_applies_p2_before_hybrid_stop(cfg, monkeypatch):
    import app.strategy as strategy_module

    class Series:
        def __init__(self):
            self.cur = Snap(at(9, 30), 104, 110, 90, 100, 99, 99, 60, 2, 30, 10, 25, 200, 100)
            self.prev = Snap(at(9, 25), 100, 101, 99, 100, 99, 99, 60, 2, 30, 10, 24, 199, 99)

        def put(self, items):
            return True

    cfg.min_bars = 1
    st = Strategy(cfg)
    st.series["p2"] = Series()
    monkeypatch.setattr(strategy_module, "setup",
                        lambda snap, _cfg: "CALL" if snap.start == at(9, 30) else None)
    stop_calls = []
    monkeypatch.setattr(strategy_module, "hybrid_stop",
                        lambda *args: stop_calls.append(args) or 95.0)

    result = st.add("p2", [(at(9, 30), (100, 110, 90, 104, 100))],
                    at(9, 35, 10), True)
    assert result is None
    assert st.stats["entry_candle_rejected_weak_body"] == 1
    assert not stop_calls




def test_p3_relative_volume_classification_and_minimum(cfg):
    prior = [(100, 101, 99, 100, 100) for _ in range(20)]
    for current, expected in (
        (70, "weak"),
        (99, "weak"),
        (100, "normal"),
        (129, "normal"),
        (130, "good"),
        (149, "good"),
        (150, "strong"),
        (199, "strong"),
        (200, "very_high"),
    ):
        result, rejection = volume_confirmation(prior, current, cfg)
        assert rejection is None
        assert result.classification == expected
        assert result.relative_volume == current / 100
    result, rejection = volume_confirmation(prior, 69, cfg)
    assert result is None and rejection == "low_relative_volume"


def test_p3_increasing_volume_bonus_and_bad_history(cfg):
    prior = [(100, 101, 99, 100, 100) for _ in range(18)]
    prior += [(100, 101, 99, 100, 80), (100, 101, 99, 100, 90)]
    result, rejection = volume_confirmation(prior, 100, cfg)
    assert rejection is None and result.classification == "normal"
    assert result.increasing and result.score == 1

    result, rejection = volume_confirmation(prior[-5:], 100, cfg)
    assert result is None and rejection == "insufficient_volume_history"
    invalid = prior[:-1] + [(100, 101, 99, 100, -1)]
    result, rejection = volume_confirmation(invalid, 100, cfg)
    assert result is None and rejection == "invalid_volume"


def test_p3_strategy_accepts_normal_volume_and_attaches_rvol(cfg, monkeypatch):
    import app.strategy as strategy_module

    class Series:
        def __init__(self):
            self.cur = Snap(at(9, 30), 109, 110, 99, 100, 99, 99, 60, 2, 30, 10, 25, 200, 100)
            self.prev = Snap(at(9, 25), 100, 101, 99, 100, 99, 99, 60, 2, 30, 10, 24, 199, 99)
            self.bars = {
                at(9, 30) - timedelta(minutes=5 * (20 - i)):
                (100, 101, 99, 100, 100) for i in range(20)
            }

        def put(self, items):
            self.bars.update(items)
            return True

    cfg.min_bars = 1
    st = Strategy(cfg)
    st.series["p3"] = Series()
    monkeypatch.setattr(strategy_module, "setup",
                        lambda snap, _cfg: "CALL" if snap.start == at(9, 30) else None)
    monkeypatch.setattr(strategy_module, "hybrid_stop", lambda *args: 95.0)

    result = st.add("p3", [(at(9, 30), (100, 110, 99, 109, 100))],
                    at(9, 35, 10), True)
    assert isinstance(result, Signal)
    assert result.relative_volume == 1.0
    assert result.volume_classification == "normal"
    assert not result.volume_increasing
    assert st.stats["entry_volume_accepted"] == 1
    assert st.stats["entry_volume_normal"] == 1



def test_p4_market_regime_rejects_only_clear_sideways(cfg):
    prior = [(100, 101, 99, 100, 100) for _ in range(5)]
    sideways = Snap(at(10, 0), 100, 101, 99, 100, 99.9, 99.8,
                    50, 1, 20, 10, 25, 200, 100)
    result, rejection = market_regime(sideways, prior, cfg)
    assert rejection == "sideways_market"
    assert result.classification == "sideways"

    # Mixed conditions pass: either directional efficiency or EMA spread is enough
    # to avoid the strict two-factor sideways rejection.
    mixed = Snap(at(10, 0), 102, 103, 100, 100, 100.4, 100.0,
                 50, 1, 20, 10, 25, 200, 102)
    result, rejection = market_regime(mixed, prior, cfg)
    assert rejection is None
    assert result.classification in ("mixed", "trending")


def test_p4_market_regime_classifies_trending_and_validates_history(cfg):
    prior = [
        (100, 101, 99, close, 100)
        for close in (100, 101, 102, 103, 104)
    ]
    trending = Snap(at(10, 0), 105, 106, 104, 100, 104.5, 102.0,
                    50, 1, 20, 10, 25, 200, 105)
    result, rejection = market_regime(trending, prior, cfg)
    assert rejection is None
    assert result.classification == "trending"
    assert result.efficiency == 1.0

    result, rejection = market_regime(trending, prior[:2], cfg)
    assert result is None and rejection == "insufficient_regime_history"


def test_p4_regime_config_loads_from_environment():
    from app.config import Config

    cfg = Config.from_env({
        "REGIME_LOOKBACK_BARS": "6",
        "REGIME_SIDEWAYS_EFFICIENCY_MAX": "0.2",
        "REGIME_SIDEWAYS_EMA_GAP_ATR_MAX": "0.15",
        "REGIME_TRENDING_EFFICIENCY_MIN": "0.35",
        "REGIME_TRENDING_EMA_GAP_ATR_MIN": "0.2",
    })
    assert cfg.regime_lookback_bars == 6
    assert cfg.regime_sideways_efficiency_max == 0.2
    assert cfg.regime_sideways_ema_gap_atr_max == 0.15
    assert cfg.regime_trending_efficiency_min == 0.35
    assert cfg.regime_trending_ema_gap_atr_min == 0.2


def test_p5_quality_score_is_bounded_and_components_total_ten():
    snap = Snap(at(10, 0), 110, 110, 100, 110, 108, 108, 65, 2,
                35, 8, 35, 200, 100)
    volume = VolumeAssessment(2.0, "very_high", True, 4)
    regime = RegimeAssessment("trending", 1.0, 1.0)
    score, parts = signal_quality_score(snap, "CALL", 108.0, volume, regime)
    assert score == 10.0
    assert sum(parts.values()) == 10.0
    assert set(parts) == {"trend", "candle", "volume", "regime", "extension", "stop"}


def test_p5_mixed_setup_scores_below_strong_setup_but_remains_valid():
    strong = Snap(at(10, 0), 110, 110, 100, 110, 108, 108, 65, 2,
                  35, 8, 35, 200, 100)
    mixed = Snap(at(10, 0), 108, 110, 100, 108, 107, 107, 60, 2,
                 30, 10, 25, 200, 100)
    strong_score, _ = signal_quality_score(
        strong, "CALL", 108.0, VolumeAssessment(2.0, "very_high", True, 4),
        RegimeAssessment("trending", 1.0, 1.0))
    mixed_score, _ = signal_quality_score(
        mixed, "CALL", 106.0, VolumeAssessment(1.0, "normal", False, 0),
        RegimeAssessment("mixed", 0.25, 0.1))
    assert 0 <= mixed_score <= 10
    assert strong_score > mixed_score



@pytest.mark.asyncio
async def test_dispatch_waits_two_seconds_and_ranks_all_same_candle_candidates(cfg):
    sent = []

    class Tg:
        error = None

        def send(self, text, ttl=300, key=None):
            sent.append(text)

    svc = Service(cfg, clock=clock_at(at(11, 0, 1)), telegram=Tg())
    snap = Snap(at(10, 55), 100, 101, 99, 100, 99, 99, 60, 2, 30, 10, 25, 200)
    for i, score in enumerate((4.0, 9.5, 6.0, 8.0, 3.0, 7.0, 5.0)):
        token = str(i)
        svc.names[token] = Contract(f"U{i}", token, f"U{i}FUT", "NFO", at(10, 0).date(), 1, 0.05)
        svc.queue_candidate(Signal(token, "CALL", 100.0, 97.0, snap, quality_score=score))

    await svc.dispatch()
    assert sent == []
    svc.clock = clock_at(at(11, 0, 4))
    await svc.dispatch()
    assert len(sent) == cfg.max_signals_per_bar
    assert "U1" in sent[0]
    assert "U3" in sent[1]
    assert "U5" in sent[2]
    assert svc.stats["signals_capped"] == 2


@pytest.mark.asyncio
async def test_dispatch_expires_late_candidates_and_keeps_candle_groups_separate(cfg):
    sent = []

    class Tg:
        error = None

        def send(self, text, ttl=300, key=None):
            sent.append(text)

    svc = Service(cfg, clock=clock_at(at(11, 0, 3)), telegram=Tg())
    closed = Snap(at(10, 55), 100, 101, 99, 100, 99, 99, 60, 2, 30, 10, 25, 200)
    svc.queue_candidate(Signal("late", "CALL", 100.0, 97.0, closed))
    assert svc.stats["signals_stale_candidate_expired"] == 1
    assert not svc.candidate_batches

    next_snap = Snap(at(11, 0), 101, 102, 100, 101, 100, 100, 61, 2, 31, 10, 26, 201)
    svc.names["next"] = Contract("NEXT", "next", "NEXTFUT", "NFO", at(10, 0).date(), 1, 0.05)
    svc.clock = clock_at(at(11, 5, 1))
    svc.queue_candidate(Signal("next", "CALL", 101.0, 98.0, next_snap, quality_score=8.0))
    await svc.dispatch()
    assert sent == []
    assert at(11, 0) in svc.candidate_batches
    svc.clock = clock_at(at(11, 5, 4))
    await svc.dispatch()
    assert len(sent) == 1 and "NEXT" in sent[0]

    # A candidate cannot be dispatched under a different candle's identity.
    wrong = Snap(at(11, 5), 102, 103, 101, 102, 101, 101, 62, 2, 32, 10, 27, 202)
    svc.candidate_batches[at(11, 0)] = [
        Signal("wrong", "CALL", 102.0, 99.0, wrong)
    ]
    svc.candidate_deadlines[at(11, 0)] = svc.clock.now()
    await svc.dispatch()
    assert svc.stats["signals_candle_identity_mismatch"] == 1



@pytest.mark.asyncio
async def test_dispatched_candle_batch_cannot_reopen_with_late_candidate(cfg):
    sent = []

    class Tg:
        error = None

        def send(self, text, ttl=300, key=None):
            sent.append(text)

    cfg.grace_s = 5.0
    svc = Service(cfg, clock=clock_at(at(11, 0, 0)), telegram=Tg())
    snap = Snap(at(10, 55), 100, 101, 99, 100, 99, 99, 60, 2, 30, 10, 25, 200)
    svc.names["first"] = Contract("FIRST", "first", "FIRSTFUT", "NFO", at(10, 0).date(), 1, 0.05)
    candidate = Signal("first", "CALL", 100.0, 97.0, snap)
    svc.candidate_batches[snap.start] = [candidate]
    svc.candidate_deadlines[snap.start] = at(11, 0, 2)
    svc.clock = clock_at(at(11, 0, 3))
    await svc.dispatch()
    assert at(10, 55) in svc.sealed_candidate_bars

    # Still within the candle-age tolerance, but the original batch is already sealed.
    svc.clock = clock_at(at(11, 0, 7))
    svc.queue_candidate(Signal("first", "CALL", 100.0, 97.0, snap))
    assert svc.stats["signals_stale_candidate_expired"] == 1
    assert at(10, 55) not in svc.candidate_batches
