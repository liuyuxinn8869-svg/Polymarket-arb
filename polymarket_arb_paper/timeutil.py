from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

SHANGHAI = ZoneInfo("Asia/Shanghai")


def now() -> datetime:
    return datetime.now(SHANGHAI)


def from_unix(ts: float) -> datetime:
    return datetime.fromtimestamp(ts, SHANGHAI)


def from_millis(ms: int | str | None) -> datetime | None:
    if ms is None or ms == "":
        return None
    return from_unix(int(ms) / 1000.0)


def fmt(dt: datetime | None = None) -> str:
    if dt is None:
        dt = now()
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=SHANGHAI)
    return dt.astimezone(SHANGHAI).strftime("%Y-%m-%d %H:%M:%S CST")


def iso(dt: datetime | None = None) -> str:
    if dt is None:
        dt = now()
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=SHANGHAI)
    return dt.astimezone(SHANGHAI).isoformat()


def parse_shanghai(s: str) -> datetime:
    """Parse 'YYYY-MM-DD HH:MM:SS' (optional trailing CST) as Asia/Shanghai."""
    raw = s.strip()
    if raw.endswith("CST"):
        raw = raw[: -len("CST")].strip()
    dt = datetime.strptime(raw, "%Y-%m-%d %H:%M:%S")
    return dt.replace(tzinfo=SHANGHAI)
