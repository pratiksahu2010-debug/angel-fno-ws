"""Clock and NSE F&O trading calendar."""
from __future__ import annotations

import json
import time
from datetime import date, datetime, timedelta
from datetime import time as dtime
from pathlib import Path
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
BUCKET = timedelta(minutes=5)


class Clock:
    def __init__(self, offset: float = 0.0):
        self.offset = offset  # only non-zero in tests

    def time(self) -> float:
        return time.time() + self.offset

    def ms(self) -> int:
        return int(self.time() * 1000)

    def now(self) -> datetime:
        return datetime.fromtimestamp(self.time(), IST)


class Calendar:
    def __init__(self, path: str | Path, open_: str = "09:15", close: str = "15:40"):
        raw = json.loads(Path(path).read_text())
        self.years = {int(y) for y in raw["years"]}
        self.holidays = {date.fromisoformat(d) for d in raw["holidays"]}
        self.special = {date.fromisoformat(d): (dtime.fromisoformat(a), dtime.fromisoformat(b))
                        for d, (a, b) in raw.get("special_sessions", {}).items()}
        self.hours = (dtime.fromisoformat(open_), dtime.fromisoformat(close))

    def session(self, d: date) -> tuple[datetime, datetime] | None:
        """(open, close) or None. An uncovered year is treated as closed and reported unhealthy."""
        if d.year not in self.years:
            return None
        if d in self.special:
            a, b = self.special[d]
        elif d.weekday() >= 5 or d in self.holidays:
            return None
        else:
            a, b = self.hours
        return datetime.combine(d, a, IST), datetime.combine(d, b, IST)

    def buckets(self, d: date) -> list[datetime]:
        s = self.session(d)
        if not s:
            return []
        out, t = [], s[0]
        while t < s[1]:
            out.append(t)
            t += BUCKET
        return out

    def bucket(self, ts: datetime) -> datetime | None:
        s = self.session(ts.date())
        if not s or not (s[0] <= ts < s[1]):
            return None
        return s[0] + ((ts - s[0]) // BUCKET) * BUCKET
