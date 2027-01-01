from datetime import timedelta

from aiohttp.test_utils import TestClient, TestServer

from app.indicators import Indicators, Snap
from app.instruments import Contract
from app.service import Service
from app.strategy import Signal, Strategy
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


def test_dispatch_caps_and_formats(cfg):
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
        svc.candidates.append(Signal(tok, "CALL", 100.0, 97.0, snap))
    svc.dispatch()
    assert len(sent) == cfg.max_signals_per_bar and "CALL (CE)" in sent[0]
    assert "https://www.tradingview.com/chart/?symbol=NSE%3AU0" in sent[0]
    # Replayed candidate on the same finalized candle is suppressed.
    svc.candidates.append(Signal("0", "CALL", 100.0, 97.0, snap))
    svc.dispatch()
    assert len(sent) == cfg.max_signals_per_bar
    svc.send_exit(svc.strategy.on_price("0", 96.0, at(11, 1)))
    assert "EXIT CALL" in sent[-1]
    assert "Stop trigger: 97.00" in sent[-1]
    assert "Adverse slippage: +1.00 pts" in sent[-1]
    assert "Exit source: live_ltp_observed" in sent[-1]
    assert "not a confirmed broker fill" in sent[-1]
    # A later candle is a new setup identity and is not blocked after the prior trade closes.
    later = Snap(at(11, 0), 101, 102, 100, 101, 100, 100, 61, 2, 31, 10, 26, 201)
    svc.candidates.append(Signal("0", "CALL", 101.0, 98.0, later))
    svc.dispatch()
    assert len(sent) == cfg.max_signals_per_bar + 2  # five entries, one exit, one later entry
