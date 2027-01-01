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


def test_signal_then_exit(cfg):
    cfg.min_bars, cfg.max_extension_atr, cfg.max_stop_atr = 30, 10, 10
    st, events = Strategy(cfg), []
    p = 1000.0
    for i in range(70):
        p += (3 if i % 3 else -2) if 30 <= i < 50 else (-6 if i >= 50 else (1 if i % 2 else -1))
        s = at(9, 15) + timedelta(minutes=5 * i)
        now = s + timedelta(minutes=5, seconds=10)
        r = st.add("1", [(s, (p, p + 1.5, p - 1.5, p, 100))], now, True)
        if r:
            events.append(r)
            if hasattr(r, "snap"):
                st.open(r, now)
    assert isinstance(events[0], Signal) and hasattr(events[1], "reason")
    assert events[1].side == events[0].side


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
    # A later candle is a new setup identity and is not blocked after the prior trade closes.
    later = Snap(at(11, 0), 101, 102, 100, 101, 100, 100, 61, 2, 31, 10, 26, 201)
    svc.candidates.append(Signal("0", "CALL", 101.0, 98.0, later))
    svc.dispatch()
    assert len(sent) == cfg.max_signals_per_bar + 2  # five entries, one exit, one later entry
