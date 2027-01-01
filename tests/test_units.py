from datetime import date

import pytest

from app.candles import (FINALIZED, PROVISIONAL, REPAIR_PENDING)
from app.clock import BUCKET
from app.config import Config
from app.instruments import UniverseError, load_universe, resolve
from app.protocol import PacketError, decode, request

from .conftest import DAY, at, master_rows, ms, packet, tick


def test_decode_quote():
    t = decode(packet(ts=123456, ltp=250055, vol=900, seq=7), 99)
    assert (t.token, t.seq, t.exch_ts, t.ltp, t.volume, t.recv_ts) == ("1001", 7, 123456, 250055, 900, 99)


@pytest.mark.parametrize("raw", [packet(ts=1)[:122], packet(ts=1) + b"x", packet(ts=1, mode=1),
                                 packet(ts=1, exch=1), packet(ts=1, token="AB"),
                                 packet(ts=0), packet(ts=1, ltp=0), packet(ts=1, vol=-1)])
def test_decode_rejects(raw):
    with pytest.raises(PacketError):
        decode(raw, 0)


def test_request_shape():
    import json
    r = json.loads(request(1, ["1", "2"], "abcdefghijkl"))
    assert r == {"correlationID": "abcdefghij", "action": 1,
                 "params": {"mode": 2, "tokenList": [{"exchangeType": 2, "tokens": ["1", "2"]}]}}


def test_calendar_77_buckets_and_holiday(cal):
    assert len(cal.buckets(DAY)) == 77
    assert cal.bucket(at(15, 39, 59)) == at(15, 35)
    assert cal.bucket(at(15, 40)) is None and cal.bucket(at(9, 14, 59)) is None
    assert cal.session(date(2027, 1, 26)) is None and cal.session(date(2027, 1, 9)) is None
    assert cal.session(date(2028, 1, 3)) is None  # uncovered year is not guessed


def names(n=100):
    return [f"U{i:03d}" for i in range(1, n + 1)]


def test_universe_exactly_100(tmp_path):
    p = tmp_path / "u"
    p.write_text("\n".join(names(99)))
    with pytest.raises(UniverseError):
        load_universe(p)
    p.write_text("\n".join(names(99) + ["U001"]))
    with pytest.raises(UniverseError, match="duplicate"):
        load_universe(p)
    p.write_text("\n".join(names()))
    assert len(load_universe(p)) == 100


def test_resolve_and_rollover():
    rows = master_rows(expiry="25JAN2027") + master_rows(expiry="23FEB2027")
    for i, r in enumerate(rows[100:]):
        r["token"] = str(5000 + i)
    found, errors = resolve(rows, names(), date(2027, 1, 25))
    assert len(found) == 100 and not errors and found["U001"].tick_size == 0.05
    assert found["U001"].expiry == date(2027, 1, 25)  # still valid on expiry day
    assert resolve(rows, names(), date(2027, 1, 26))[0]["U001"].expiry == date(2027, 2, 23)
    assert resolve(rows, names(), date(2027, 1, 25), 1)[0]["U001"].expiry == date(2027, 2, 23)


def test_resolve_reports_missing_invalid_duplicate():
    rows = master_rows()
    rows[0]["name"] = "OTHER"
    rows[1]["lotsize"] = "0"
    rows[3]["token"] = rows[2]["token"]
    found, errors = resolve(rows, names(), DAY)
    assert set(errors) == {"U001", "U002", "U003", "U004"} and len(found) == 96


def test_ohlcv_and_states(engine):
    for when, p, v in [(at(9, 15, 1), 100, 10), (at(9, 16), 105, 15), (at(9, 17), 95, 18),
                       (at(9, 19, 59), 102, 30), (at(9, 20, 1), 103, 37)]:
        engine.on_tick(tick(when, p, v))
    first = engine.flush(at(9, 20, 2))[0]
    assert first.state == PROVISIONAL
    c = engine.flush(at(9, 20, 6))[0]
    assert (c.open, c.high, c.low, c.close, c.volume, c.state) == (100, 105, 95, 102, 30, FINALIZED)
    assert (c.start, c.end) == (at(9, 15), at(9, 15) + BUCKET)
    c2 = engine.flush(at(9, 25, 6))[0]
    assert (c2.open, c2.volume) == (103, 7)


def test_duplicate_and_out_of_order(engine):
    engine.on_tick(tick(at(9, 16), 100, 10))
    engine.on_tick(tick(at(9, 18), 101, 20))
    engine.on_tick(tick(at(9, 18), 101, 20))  # duplicate: no extra volume
    engine.on_tick(tick(at(9, 15, 30), 90, 5))  # older, becomes the open
    c = engine.flush(at(9, 20, 6))[0]
    assert (c.open, c.low, c.close, c.volume) == (90, 90, 101, 20)
    assert engine.stats["out_of_order"] == 1 and c.state == FINALIZED


def test_late_tick_within_grace_moves_volume_to_correct_bucket(engine):
    engine.on_tick(tick(at(9, 19), 100, 10))
    engine.on_tick(tick(at(9, 20, 1), 102, 30))
    engine.on_tick(tick(at(9, 19, 59), 104, 25))
    a = engine.flush(at(9, 20, 6))[0]
    b = engine.flush(at(9, 25, 6))[0]
    assert (a.volume, a.close, b.volume) == (25, 104, 5)


def test_late_tick_after_close_demotes(engine):
    engine.on_tick(tick(at(9, 19), 100, 10))
    engine.flush(at(9, 20, 6))
    out = engine.on_tick(tick(at(9, 19, 59), 120, 12))
    assert out[0].state == REPAIR_PENDING and "late_tick" in out[0].reasons


def test_stale_ltp_without_trade_creates_no_candle(engine):
    engine.on_tick(tick(at(9, 16), 100, 10))
    engine.flush(at(9, 20, 6))
    engine.on_tick(tick(at(9, 21), 100, 10))  # quote update only
    c = engine.flush(at(9, 25, 6))[0]
    assert c.open is None and c.volume is None and c.state == REPAIR_PENDING


def test_volume_reset_and_gap_and_late_join(engine):
    engine.on_tick(tick(at(9, 16), 100, 100))
    engine.on_tick(tick(at(9, 17), 100, 5))
    c = engine.flush(at(9, 20, 6))[0]
    assert "volume_reset" in c.reasons and c.state == REPAIR_PENDING
    engine.on_tick(tick(at(9, 21), 101, 20))
    assert engine.flush(at(9, 25, 6))[0].volume == 15  # clean again after the reset
    engine.mark_gap(ms(at(9, 27)))
    engine.on_tick(tick(at(9, 36), 101, 90))
    out = engine.flush(at(9, 40, 6))
    assert len(out) == 3 and all("feed_gap" in c.reasons for c in out)

    engine.register("2", "X", "XFUT", date(2027, 1, 25))
    engine.live_since = None
    engine.on_tick(tick(at(11, 2), 100, 5000, token="2"))
    joined = [c for c in engine.flush(at(11, 5, 6)) if c.token == "2"]
    assert len(joined) == 22 and all(c.state == REPAIR_PENDING and c.open is None for c in joined)


def test_config_repr_and_env():
    c = Config.from_env({"ANGEL_TOTP_SECRET": "TOPSECRET", "PORT": "8000", "ADX_MIN": "25"})
    assert c.totp_secret == "TOPSECRET" and c.port == 8000 and c.adx_min == 25
    assert "TOPSECRET" not in repr(c) and "DATABASE_URL" not in c.missing()



def test_p2_thresholds_load_from_environment():
    cfg = Config.from_env({
        "ENTRY_MIN_BODY_RATIO": "0.6",
        "ENTRY_MAX_OPPOSING_WICK_TO_BODY": "0.4",
        "ENTRY_CLOSE_POSITION": "0.8",
    })
    assert cfg.entry_min_body_ratio == 0.6
    assert cfg.entry_max_opposing_wick_to_body == 0.4
    assert cfg.entry_close_position == 0.8



def test_p3_volume_thresholds_load_from_environment():
    cfg = Config.from_env({
        "VOLUME_LOOKBACK_BARS": "20",
        "VOLUME_MIN_RELATIVE": "0.7",
        "VOLUME_GOOD_RELATIVE": "1.3",
        "VOLUME_STRONG_RELATIVE": "1.5",
        "VOLUME_VERY_HIGH_RELATIVE": "2.0",
    })
    assert cfg.volume_lookback_bars == 20
    assert cfg.volume_min_relative == 0.7
    assert cfg.volume_good_relative == 1.3
    assert cfg.volume_strong_relative == 1.5
    assert cfg.volume_very_high_relative == 2.0
