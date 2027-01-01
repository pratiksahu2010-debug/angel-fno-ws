import struct
from datetime import date, datetime

import pytest

from app.candles import CandleEngine
from app.clock import IST, Calendar, Clock
from app.config import ROOT, Config
from app.protocol import Tick

DAY = date(2027, 1, 4)  # Monday


def at(h, m, s=0) -> datetime:
    return datetime(2027, 1, 4, h, m, s, tzinfo=IST)


def ms(dt) -> int:
    return int(dt.timestamp() * 1000)


def packet(token="1001", seq=1, ts=0, ltp=10000, vol=10, mode=2, exch=2) -> bytes:
    return struct.pack("<BB25sqqqqqqddqqqq", mode, exch, token.encode(), seq, ts, ltp, 1, ltp,
                       vol, 1.0, 1.0, ltp, ltp, ltp, ltp)


def tick(when, ltp, vol, token="1001", seq=0):
    return Tick(token, seq, ms(when), ltp, 1, ltp, vol, ms(when) + 50)


def clock_at(dt) -> Clock:
    return Clock(offset=dt.timestamp() - Clock().time())


def master_rows(n=100, expiry="25JAN2027"):
    return [{"token": str(1000 + i), "symbol": f"U{i:03d}{expiry[:2]}JAN27FUT", "name": f"U{i:03d}",
             "expiry": expiry, "lotsize": "50", "instrumenttype": "FUTSTK", "exch_seg": "NFO",
             "tick_size": "5.000000"} for i in range(1, n + 1)]




@pytest.fixture
def cal():
    return Calendar(ROOT / "config/nse_calendar.json")


@pytest.fixture
def engine(cal):
    e = CandleEngine(cal, grace_s=5)
    e.register("1001", "U001", "U00125JAN27FUT", date(2027, 1, 25))
    e.live_since = ms(at(9, 0))  # subscribed before the open
    return e


@pytest.fixture
def cfg(tmp_path):
    u = tmp_path / "universe.txt"
    u.write_text("\n".join(f"U{i:03d}" for i in range(1, 101)))
    return Config(api_key="KEY-SECRET", client_code="C12345", password="4321",
                  totp_secret="JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP", universe_file=str(u), ledger_path=str(tmp_path / "signal-ledger.sqlite3"), telegram_bot_token="t", telegram_chat_id="1",
                  tick_s=0.05, ping_s=0.1, pong_timeout_s=1, dead_feed_s=2, verify_s=0.5,
                  stale_s=30, grace_s=0.5, backoff_base_s=0.1, backoff_max_s=0.3,
                  history_spacing_s=0, history_lag_s=0)
