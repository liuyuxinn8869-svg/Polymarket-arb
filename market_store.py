"""In-memory CLOB books fed by the official public market WebSocket.

REST snapshots are a conservative fallback / periodic resync, not the primary
quote path. Message handling matches the paper desk collector.
"""
from __future__ import annotations

from polymarket_arb_paper.books import Book, apply_price_change, apply_snapshot, fetch_book
from polymarket_arb_paper.timeutil import iso, now


def rest_action(
    ws_ok: bool,
    now_ts: float,
    last_resync: float,
    last_poll: float,
    resync_sec: float,
    poll_sec: float,
) -> str | None:
    """Decide whether a REST book fetch is due.

    - websocket healthy: periodic snapshot resync only (paper: 30s)
    - websocket down/stale: poll at poll_sec (POLL_INTERVAL)
    """
    if ws_ok:
        if resync_sec > 0 and (now_ts - last_resync) >= resync_sec:
            return "resync"
        return None
    if poll_sec > 0 and (now_ts - last_poll) >= poll_sec:
        return "poll"
    return None


class BookStore:
    def __init__(self) -> None:
        self.books: dict[str, Book] = {}
        self.n_ws_messages = 0
        self.last_resync_at: str | None = None
        self.last_error: str | None = None

    def get(self, token_id: str) -> Book | None:
        return self.books.get(token_id)

    def mark_all_quotes_stale(self) -> int:
        """Force every book stale until a fresh REST/WS snapshot refreshes it.

        Clearing only exchange_ts_ms is not enough: book_quote_unix falls back
        to received_at, so a book that still has a recent receive time would
        look fresh. Clear both timestamps and mark the source.
        """
        n = 0
        for book in self.books.values():
            book.exchange_ts_ms = None
            book.received_at = ""
            book.source = "stale_backpressure"
            n += 1
        return n

    def apply_rest_book(self, book: Book) -> None:
        self.books[book.asset_id] = book

    def apply_ws_message(self, msg: dict) -> list[str]:
        """Apply an official market-channel event. Returns touched asset ids."""
        if not isinstance(msg, dict):
            return []
        self.n_ws_messages += 1
        et = msg.get("event_type") or msg.get("type") or msg.get("eventType")
        if et == "book":
            return self._apply_book(msg)
        if et == "price_change":
            return self._apply_price_change(msg)
        # last_trade_price / tick_size_change are ignored for arb decisions
        return []

    def _apply_book(self, msg: dict) -> list[str]:
        payload = msg.get("payload") or msg
        if not isinstance(payload, dict):
            return []
        asset_id = str(payload.get("asset_id") or payload.get("assetId") or "")
        if not asset_id:
            return []
        book = self.books.get(asset_id) or Book(asset_id=asset_id)
        apply_snapshot(book, payload, source="ws_book")
        self.books[asset_id] = book
        return [asset_id]

    def _apply_price_change(self, msg: dict) -> list[str]:
        payload = msg.get("payload") or msg
        if not isinstance(payload, dict):
            return []
        changes = payload.get("price_changes") or payload.get("priceChanges") or []
        ts = payload.get("timestamp")
        touched: list[str] = []
        for ch in changes:
            if not isinstance(ch, dict):
                continue
            asset_id = str(ch.get("asset_id") or ch.get("assetId") or "")
            if not asset_id:
                continue
            book = self.books.get(asset_id) or Book(asset_id=asset_id)
            if ts is not None:
                try:
                    book.exchange_ts_ms = int(ts)
                except (TypeError, ValueError):
                    pass
            apply_price_change(book, ch, source="ws_price_change")
            self.books[asset_id] = book
            touched.append(asset_id)
        return touched

    def ingest_rest_token(self, token_id: str) -> Book | None:
        """Synchronous REST GET /book. Caller should run this in a worker thread."""
        try:
            book, _meta = fetch_book(token_id)
        except Exception as e:  # noqa: BLE001
            self.last_error = f"GET /book failed for {token_id}: {e}"
            return None
        self.apply_rest_book(book)
        self.last_resync_at = iso(now())
        return book


def tokens_for_markets(markets) -> list[str]:
    tokens: list[str] = []
    for m in markets:
        tokens.append(m.up_token)
        tokens.append(m.down_token)
    return list(dict.fromkeys(tokens))
