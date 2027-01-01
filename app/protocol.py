"""SmartAPI WebSocket 2.0, QUOTE mode only (little-endian, 123-byte packets, prices in paise)."""
from __future__ import annotations

import json
import struct
from dataclasses import dataclass

URL = "wss://smartapisocket.angelone.in/smart-stream"
NSE_FO, QUOTE, SUBSCRIBE, UNSUBSCRIBE = 2, 2, 1, 0
MAX_TOKENS_PER_SESSION = 1000
# mode, exchange, token, seq, exch_ts_ms, ltp, ltq, atp, day_volume, buy_qty, sell_qty, o, h, l, c
_QUOTE = struct.Struct("<BB25sqqqqqqddqqqq")
QUOTE_LEN = _QUOTE.size
assert QUOTE_LEN == 123


class PacketError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class Tick:
    token: str
    seq: int
    exch_ts: int  # epoch ms
    ltp: int  # paise
    ltq: int
    atp: int
    volume: int  # cumulative for the day
    recv_ts: int  # epoch ms


def decode(data: bytes, recv_ms: int) -> Tick:
    if len(data) != QUOTE_LEN:
        raise PacketError(f"length {len(data)} != {QUOTE_LEN}")
    mode, exch, raw, seq, ts, ltp, ltq, atp, vol, buy, sell, *_ohlc = _QUOTE.unpack(data)
    if mode != QUOTE or exch != NSE_FO:
        raise PacketError(f"unexpected mode/exchange {mode}/{exch}")
    token = raw.split(b"\0", 1)[0].decode("ascii", "replace")
    if not token.isdigit():
        raise PacketError("bad token")
    if ltp <= 0 or ts <= 0 or vol < 0 or ltq < 0:
        raise PacketError("field out of range")
    return Tick(token, seq, ts, ltp, ltq, atp, vol, recv_ms)


def request(action: int, tokens: list[str], correlation_id: str) -> str:
    return json.dumps({"correlationID": correlation_id[:10], "action": action,
                       "params": {"mode": QUOTE,
                                  "tokenList": [{"exchangeType": NSE_FO, "tokens": tokens}]}})
