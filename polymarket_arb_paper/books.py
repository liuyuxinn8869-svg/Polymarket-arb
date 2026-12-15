from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Iterable

from .fees import d
from .http import get_json
from .timeutil import iso, now

CLOB_BOOK = "https://clob.polymarket.com/book"


def _levels_to_map(levels: Iterable[dict] | None) -> dict[Decimal, Decimal]:
    out: dict[Decimal, Decimal] = {}
    for row in levels or []:
        price = d(row["price"])
        size = d(row["size"])
        if size > 0:
            out[price] = size
    return out


def best_ask(levels: dict[Decimal, Decimal]) -> tuple[Decimal, Decimal] | None:
    if not levels:
        return None
    price = min(levels)
    return price, levels[price]


def best_bid(levels: dict[Decimal, Decimal]) -> tuple[Decimal, Decimal] | None:
    if not levels:
        return None
    price = max(levels)
    return price, levels[price]


@dataclass
class Book:
    asset_id: str
    condition_id: str | None = None
    bids: dict[Decimal, Decimal] = field(default_factory=dict)
    asks: dict[Decimal, Decimal] = field(default_factory=dict)
    hash: str | None = None
    exchange_ts_ms: int | None = None
    min_order_size: Decimal | None = None
    tick_size: Decimal | None = None
    last_trade_price: Decimal | None = None
    source: str = "unknown"
    received_at: str = ""

    def best_ask(self) -> tuple[Decimal, Decimal] | None:
        return best_ask(self.asks)

    def best_bid(self) -> tuple[Decimal, Decimal] | None:
        return best_bid(self.bids)

    def bid_depth_at_or_above(self, floor) -> Decimal:
        """Displayed bid size at prices >= floor (can be sold without crossing below)."""
        floor = d(floor)
        total = Decimal("0")
        for px, sz in self.bids.items():
            if px >= floor and sz > 0:
                total += sz
        return total

    def ask_depth_at_or_below(self, cap) -> Decimal:
        """Displayed ask size at prices <= cap."""
        cap = d(cap)
        total = Decimal("0")
        for px, sz in self.asks.items():
            if px <= cap and sz > 0:
                total += sz
        return total

    def summary(self) -> dict[str, Any]:
        ba = self.best_ask()
        bb = self.best_bid()
        return {
            "asset_id": self.asset_id,
            "condition_id": self.condition_id,
            "best_ask": str(ba[0]) if ba else None,
            "best_ask_size": str(ba[1]) if ba else None,
            "best_bid": str(bb[0]) if bb else None,
            "best_bid_size": str(bb[1]) if bb else None,
            "n_asks": len(self.asks),
            "n_bids": len(self.bids),
            "hash": self.hash,
            "exchange_ts_ms": self.exchange_ts_ms,
            "min_order_size": str(self.min_order_size) if self.min_order_size is not None else None,
            "tick_size": str(self.tick_size) if self.tick_size is not None else None,
            "last_trade_price": str(self.last_trade_price) if self.last_trade_price is not None else None,
            "source": self.source,
            "received_at": self.received_at,
        }


def _parse_ts_ms(value: Any) -> int | None:
    if value is None or value == "":
        return None
    return int(value)


def apply_snapshot(book: Book, payload: dict, source: str) -> Book:
    asset_id = str(payload.get("asset_id") or payload.get("assetId") or book.asset_id)
    book.asset_id = asset_id
    book.condition_id = payload.get("market") or payload.get("conditionId") or book.condition_id
    book.bids = _levels_to_map(payload.get("bids"))
    book.asks = _levels_to_map(payload.get("asks"))
    book.hash = payload.get("hash")
    book.exchange_ts_ms = _parse_ts_ms(payload.get("timestamp"))
    if payload.get("min_order_size") is not None or payload.get("minOrderSize") is not None:
        book.min_order_size = d(payload.get("min_order_size") or payload.get("minOrderSize"))
    if payload.get("tick_size") is not None or payload.get("tickSize") is not None:
        book.tick_size = d(payload.get("tick_size") or payload.get("tickSize"))
    ltp = payload.get("last_trade_price") or payload.get("lastTradePrice")
    if ltp is not None:
        book.last_trade_price = d(ltp)
    book.source = source
    book.received_at = iso(now())
    return book


def apply_price_change(book: Book, change: dict, source: str = "ws_price_change") -> Book:
    """Update a single price level. Size 0 removes the level."""
    price = d(change["price"])
    size = d(change.get("size") or 0)
    side = str(change.get("side") or "").upper()
    # BUY updates bids; SELL updates asks. If side is missing, leave both alone
    # rather than guess.
    target = None
    if side in {"BUY", "BID"}:
        target = book.bids
    elif side in {"SELL", "ASK"}:
        target = book.asks
    if target is not None:
        if size <= 0:
            target.pop(price, None)
        else:
            target[price] = size
    book.hash = change.get("hash") or book.hash
    book.source = source
    book.received_at = iso(now())
    return book




def book_quote_unix(book: Book) -> float | None:
    """Best-effort quote time as a unix timestamp (seconds).

    Prefers the exchange timestamp when the CLOB provides one. Timestamps
    with 13+ digits are treated as milliseconds. If the exchange time is
    missing, fall back to when this process received the snapshot.
    """
    if book.exchange_ts_ms is not None:
        raw = int(book.exchange_ts_ms)
        if raw >= 10_000_000_000:  # 11+ digits → milliseconds
            return raw / 1000.0
        return float(raw)
    if book.received_at:
        try:
            from datetime import datetime
            dt = datetime.fromisoformat(book.received_at)
            return dt.timestamp()
        except (TypeError, ValueError):
            return None
    return None


def book_is_stale(book: Book, now_ts: int | float, stale_sec: float) -> bool:
    """True when the quote is older than stale_sec, or its time cannot be confirmed."""
    if stale_sec <= 0:
        return False
    quote_ts = book_quote_unix(book)
    if quote_ts is None:
        return True  # fail closed: no timestamp, do not trade
    age = float(now_ts) - quote_ts
    if age < 0:
        return False  # clock skew slightly ahead of us
    return age > float(stale_sec)


def fetch_book(token_id: str) -> tuple[Book, dict]:
    url = f"{CLOB_BOOK}?token_id={token_id}"
    payload, meta = get_json(url)
    book = Book(asset_id=str(payload.get("asset_id") or token_id))
    apply_snapshot(book, payload, source="rest_get_book")
    return book, meta
