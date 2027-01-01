"""Fixed universe and resolution of each underlying to one NFO futures contract."""
from __future__ import annotations

import io
import re
from urllib.parse import quote
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import ijson

def tradingview_url(underlying: str) -> str:
    \"\"\"Build a TradingView NSE chart URL for a validated underlying ticker.\"\"\"
    ticker = str(underlying).strip().upper()
    if not re.fullmatch(r\"[A-Z0-9&.-]+\", ticker):
        raise ValueError(f\"invalid NSE underlying: {underlying!r}\")
    return f\"https://www.tradingview.com/chart/?symbol={quote('NSE:' + ticker, safe='')}\"


MASTER_URL = "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json"


class UniverseError(ValueError):
    pass


@dataclass(frozen=True)
class Contract:
    underlying: str
    token: str
    symbol: str
    exchange: str
    expiry: date
    lot_size: int
    tick_size: float  # rupees


def load_universe(path: str | Path, size: int = 100) -> list[str]:
    p = Path(path)
    names = [ln.split("#")[0].strip().upper() for ln in p.read_text().splitlines()] if p.exists() else []
    names = [n for n in names if n]
    dupes = sorted({n for n in names if names.count(n) > 1})
    if dupes:
        raise UniverseError(f"duplicate underlyings: {dupes}")
    if len(names) != size:
        raise UniverseError(f"universe must list exactly {size} underlyings, found {len(names)}")
    return names


def parse_futures(raw: bytes) -> list[dict]:
    """Stream the ~40 MB master, keeping only NFO futures rows."""
    return [r for r in ijson.items(io.BytesIO(raw), "item")
            if r.get("exch_seg") == "NFO" and r.get("instrumenttype") in ("FUTSTK", "FUTIDX")]


def _expiry(text: str) -> date:
    return datetime.strptime(text, "%d%b%Y").date()


def resolve(rows: list[dict], universe: list[str], today: date, rollover_days: int = 0):
    """Returns ({underlying: Contract}, {underlying: problem}). Never substitutes a contract."""
    cutoff = today + timedelta(days=rollover_days)
    by_name: dict[str, list[tuple[date, dict]]] = {u: [] for u in universe}
    errors: dict[str, str] = {}
    for r in rows:
        name = str(r.get("name", "")).upper()
        if name in by_name:
            try:
                exp = _expiry(r["expiry"])
            except (KeyError, ValueError):
                continue
            if exp >= cutoff:
                by_name[name].append((exp, r))
    found: dict[str, Contract] = {}
    for name, cands in by_name.items():
        if not cands:
            errors[name] = "no unexpired NFO future in instrument master"
            continue
        nearest = min(e for e, _ in cands)
        picks = [r for e, r in cands if e == nearest]
        if len(picks) != 1:
            errors[name] = f"{len(picks)} contracts for expiry {nearest}"
            continue
        r = picks[0]
        try:
            token, symbol = str(r["token"]), str(r["symbol"])
            lot, tick = int(r["lotsize"]), float(Decimal(r["tick_size"]) / 100)  # master uses paise
            if not (token.isdigit() and symbol.endswith("FUT") and lot > 0 and tick > 0):
                raise ValueError
        except (KeyError, ValueError, ArithmeticError):
            errors[name] = "invalid token/symbol/lot/tick in master row"
            continue
        found[name] = Contract(name, token, symbol, "NFO", nearest, lot, tick)
    tokens = [c.token for c in found.values()]
    for name, c in list(found.items()):
        if tokens.count(c.token) > 1:
            errors[name] = f"duplicate token {c.token}"
            del found[name]
    return found, errors
