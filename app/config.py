from __future__ import annotations

import os
from dataclasses import dataclass, fields
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


@dataclass
class Config:
    api_key: str = ""
    client_code: str = ""
    password: str = ""
    totp_secret: str = ""
    public_ip: str = "127.0.0.1"
    universe_file: str = str(ROOT / "config/universe.txt")
    calendar_file: str = str(ROOT / "config/nse_calendar.json")
    session_open: str = "09:15"
    session_close: str = "15:40"
    port: int = 10000
    universe_size: int = 100
    rollover_days: int = 0
    queue_size: int = 20000
    grace_s: float = 5.0
    stale_s: float = 120.0
    verify_s: float = 60.0
    dead_feed_s: float = 30.0
    ping_s: float = 10.0
    pong_timeout_s: float = 35.0
    backoff_base_s: float = 1.0
    backoff_max_s: float = 60.0
    history_spacing_s: float = 1.0
    history_lag_s: float = 45.0
    tick_s: float = 1.0
    history_per_hour: int = 4500
    telegram_bot_token: str = ""
    telegram_chat_id: str = ""
    render_external_url: str = ""  # set by Render
    ledger_path: str = str(ROOT / "data/signal-ledger.sqlite3")
    database_url: str = ""
    # strategy
    adx_min: float = 20.0
    max_extension_atr: float = 1.2
    stop_atr: float = 1.5
    stop_swing_lookback: int = 9
    stop_swing_buffer_atr: float = 0.1
    max_stop_atr: float = 2.5
    trail_atr: float = 2.0
    time_stop_min: int = 60
    cooldown_min: int = 30
    fresh_s: float = 180.0
    min_bars: int = 100
    entry_from: str = "09:30"
    entry_to: str = "14:45"
    square_off: str = "15:15"
    max_signals_per_bar: int = 5
    # P2: closed entry-candle quality thresholds (ratios of full candle range).
    entry_min_body_ratio: float = 0.55
    entry_max_opposing_wick_to_body: float = 0.5
    entry_close_position: float = 0.75
    # P3: relative volume uses only the prior closed candles for this instrument.
    volume_lookback_bars: int = 20
    volume_min_relative: float = 0.70
    volume_good_relative: float = 1.30
    volume_strong_relative: float = 1.50
    volume_very_high_relative: float = 2.00
    # P4: conservative sideways-regime filter on finalized 5m candles.
    regime_lookback_bars: int = 6
    regime_sideways_efficiency_max: float = 0.20
    regime_sideways_ema_gap_atr_max: float = 0.15
    regime_trending_efficiency_min: float = 0.35
    regime_trending_ema_gap_atr_min: float = 0.20

    @classmethod
    def from_env(cls, env=os.environ) -> "Config":
        names = {"api_key": "ANGEL_API_KEY", "client_code": "ANGEL_CLIENT_CODE",
                 "password": "ANGEL_PASSWORD", "totp_secret": "ANGEL_TOTP_SECRET"}
        kw = {}
        for f in fields(cls):
            v = env.get(names.get(f.name, f.name.upper()))
            if v is None or v == "":
                continue
            default = f.default
            if isinstance(default, bool):
                kw[f.name] = v.lower() in ("1", "true", "yes")
            else:
                kw[f.name] = type(default)(v)
        return cls(**kw)

    def missing(self) -> list[str]:
        need = {"ANGEL_API_KEY": self.api_key, "ANGEL_CLIENT_CODE": self.client_code,
                "ANGEL_PASSWORD": self.password, "ANGEL_TOTP_SECRET": self.totp_secret}
        out = [k for k, v in need.items() if not v]
        need_tg = {"TELEGRAM_BOT_TOKEN": self.telegram_bot_token, "TELEGRAM_CHAT_ID": self.telegram_chat_id}
        return out + [k for k, v in need_tg.items() if not v]

    def __repr__(self):  # never let secrets reach a log line
        return "Config(<redacted>)"
