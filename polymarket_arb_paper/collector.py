"""Read-only 48-hour paper collector for official 5m/15m complementary arb.

Covers every official Gamma 5m/15m prediction-market series (not only Bitcoin).
Never connects a wallet, never posts an order, never spends money.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import signal
import sys
import time
import traceback
from decimal import Decimal
from pathlib import Path
from typing import Any

from . import paths
from .books import Book, apply_price_change, apply_snapshot, fetch_book
from .fees import d
from .ledger import STARTING_CASH, Ledger, new_pair
from .markets import Market, TIMEFRAMES, discover, discover_current_and_next, parse_market_key, refresh_resolution, refresh_resolution_for_key
from .persist import append_jsonl, read_json, write_json
from .simulator import SimState, apply_conservative, apply_optimistic, marks_from_books, observe_gap, position_budget
from .timeutil import fmt, from_unix, iso, now, parse_shanghai
from .ws_feed import MarketFeed

log = logging.getLogger("arb.collector")

DURATION_HOURS = 48
REST_RESYNC_SEC = 30.0
POLL_SEC = 1.0
HEARTBEAT_SEC = 10.0
MARKET_REFRESH_SEC = 15.0
# Expired one-leg inventory: do not hit Gamma or append hold rows on every eval.
RESOLUTION_REFRESH_SEC = 30.0
HOLD_LOG_SEC = 60.0
BOOK_LOG_QUEUE_MAX = 1000
RESYNC_CONCURRENCY = 8
DOCS = {
    "fees": "https://docs.polymarket.com/trading/fees",
    "market_details": "https://docs.polymarket.com/market-data/market-details",
    "manage_positions": "https://docs.polymarket.com/trading/positions/manage",
    "get_book": "https://docs.polymarket.com/api-reference/market-data/get-order-book",
    "get_fee_rate": "https://docs.polymarket.com/api-reference/market-data/get-fee-rate",
    "realtime": "https://docs.polymarket.com/market-data/realtime-data",
    "events_keyset": "https://docs.polymarket.com/api-reference/events/list-events-keyset-pagination",
}


def _setup_logging(log_path: Path) -> None:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    fmt_ = "%(asctime)s %(levelname)s %(name)s %(message)s"
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    root.handlers.clear()
    fh = logging.FileHandler(log_path)
    fh.setFormatter(logging.Formatter(fmt_))
    root.addHandler(fh)
    if sys.stdout.isatty():
        sh = logging.StreamHandler(sys.stdout)
        sh.setFormatter(logging.Formatter(fmt_))
        root.addHandler(sh)


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def write_pid(pid_file: Path) -> None:
    if pid_file.exists():
        try:
            old = int(pid_file.read_text().strip())
        except ValueError:
            old = 0
        if old and old != os.getpid() and _pid_alive(old):
            raise SystemExit(f"collector already running as pid {old}")
    pid_file.write_text(str(os.getpid()) + "\n")


def clear_pid(pid_file: Path) -> None:
    try:
        if pid_file.exists() and pid_file.read_text().strip() == str(os.getpid()):
            pid_file.unlink()
    except OSError:
        pass


def fee_record(markets: list[Market], note: str | None = None) -> dict[str, Any]:
    fetched = now()
    return {
        "recorded_at": iso(fetched),
        "recorded_at_shanghai": fmt(fetched),
        "formula": "fee = C * rate * (p * (1-p)) ** exponent, rounded to 5 decimal places (official docs use exponent=1: C * rate * p * (1-p))",
        "formula_source": DOCS["fees"],
        "schedule_source": DOCS["market_details"],
        "changelog_note": "2026-03-31 Polymarket changelog: calculate fees from the market feeSchedule object, not a hard-coded category rate.",
        "merge_redeem_protocol_fee_usd": "0",
        "merge_redeem_source": DOCS["manage_positions"],
        "merge_redeem_note": "Official manage-positions documents a 1:1 pUSD exchange for merge and for redeeming a winning share. No protocol fee is listed. On-chain gas is not modeled in this paper desk.",
        "rebates_applied": False,
        "rebate_note": "feeSchedule.rebateRate is a market-level maker rebate fraction, not applied here. No taker-rebate tier is assumed because this desk has no account.",
        "clob_base_fee_note": (
            "GET /fee-rate returns base_fee, documented as basis points "
            f"({DOCS['get_fee_rate']}). Live books in this run also show "
            "taker_base_fee=1000. That integer is recorded but is NOT used as "
            "feeRate: paper taker fees are booked from each market's live "
            "feeSchedule.rate and exponent, not from a hard-coded category rate "
            "and not from base_fee."
        ),
        "note": note,
        "markets": [m.as_record() for m in markets],
    }


SIZING_RULE = (
    "Each open deploys at most size_fraction of that model's current equity. "
    "Optimistic: two-leg cost (shares*(up_ask+down_ask)+both taker fees) is capped "
    "by min(available cash, size_fraction*equity) and by min(displayed best-ask sizes). "
    "Conservative first leg: first-leg cost (shares*price+fee) is capped by "
    "min(available cash, size_fraction*equity) and by the thinner displayed size. "
    "Shares are floored to 0.01 and rejected below the market minimum_order_size. "
    "The entire top of book is not taken when that would exceed the equity cap. "
    "If size_fraction is unset, only remaining cash and displayed size apply (original $10k desk)."
)



def run_has_ended(run: dict[str, Any] | None) -> bool:
    if not run:
        return False
    end = run.get("end_unix")
    return end is not None and time.time() >= int(end)


class Desk:
    def __init__(
        self,
        data: Path,
        duration_hours: float = DURATION_HOURS,
        starting_cash: Decimal | None = None,
        size_fraction: Decimal | None = None,
        end_unix: int | None = None,
        open_ended: bool = False,
    ):
        self.data = data
        self.duration_hours = duration_hours
        self.starting_cash = starting_cash if starting_cash is not None else STARTING_CASH
        self.size_fraction = size_fraction
        self.fixed_end_unix = end_unix
        self.open_ended = open_ended
        self.markets: dict[str, Market] = {}
        self.books: dict[str, Book] = {}  # asset_id -> Book
        self.ledgers = new_pair(starting_cash=self.starting_cash)
        self.sim = SimState()
        self.mode = "starting"
        self.last_eval_at = None
        self.last_resync_at = None
        self.last_error = None
        self.n_snapshots = 0
        self.n_opportunities = 0
        self.n_ws_messages = 0
        self.n_eval = 0
        self.start_unix: int | None = None
        self.end_unix: int | None = None
        self.stop = asyncio.Event()
        self._eval_lock = asyncio.Lock()
        self.feed: MarketFeed | None = None
        self.run_id: str | None = None
        self._eval_scheduled = False
        self._pending_trigger = "tick"
        self._last_snapshot_mono = 0.0
        self._last_persist_mono = 0.0
        self._last_opp_hash: dict[str, str] = {}
        self._book_log_queue: asyncio.Queue[dict[str, Any]] | None = None
        self._book_log_dropped = 0
        self._book_log_task: asyncio.Task[None] | None = None
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._last_resolution_mono: dict[str, float] = {}
        self._last_hold_log_mono: dict[str, float] = {}

    def _p(self, name: str) -> Path:
        return self.data / name

    def active_markets(self, ts: int | None = None) -> list[Market]:
        ts = int(time.time() if ts is None else ts)
        return [m for m in self.markets.values() if m.start_unix <= ts < m.end_unix + 5]

    def books_for(self, market: Market) -> tuple[Book | None, Book | None]:
        return self.books.get(market.up_token), self.books.get(market.down_token)

    def marks(self) -> dict[str, dict[str, Decimal | None]]:
        grouped: dict[str, dict[str, Book]] = {}
        for m in self.markets.values():
            up, down = self.books_for(m)
            pair: dict[str, Book] = {}
            if up:
                pair["Up"] = up
            if down:
                pair["Down"] = down
            grouped[m.key()] = pair
        return marks_from_books(grouped)

    def save_ledgers(self) -> None:
        marks = self.marks()
        self.ledgers["optimistic"].save(self._p("ledger_optimistic.json"), marks)
        self.ledgers["conservative"].save(self._p("ledger_conservative.json"), marks)

    def latest(self) -> dict[str, Any]:
        marks = self.marks()
        return {
            "run_id": self.run_id,
            "mode": self.mode,
            "now_shanghai": fmt(now()),
            "now_iso": iso(now()),
            "start_shanghai": fmt(from_unix(self.start_unix)) if self.start_unix else None,
            "end_shanghai": fmt(from_unix(self.end_unix)) if self.end_unix else None,
            "start_unix": self.start_unix,
            "end_unix": self.end_unix,
            "pid": os.getpid(),
            "starting_cash": str(self.starting_cash),
            "size_fraction": str(self.size_fraction) if self.size_fraction is not None else None,
            "n_eval": self.n_eval,
            "n_snapshots": self.n_snapshots,
            "n_opportunities": self.n_opportunities,
            "n_ws_messages": self.n_ws_messages,
            "last_eval_at": self.last_eval_at,
            "last_resync_at": self.last_resync_at,
            "last_error": self.last_error,
            "ws_connected": bool(self.feed.connected) if self.feed else False,
            "ws_healthy": bool(self.feed.is_healthy()) if self.feed else False,
            "book_log_dropped": self._book_log_dropped,
            "markets": [m.as_record() for m in self.active_markets()],
            "coverage": {
                "n_markets": len(self.active_markets()),
                "n_discovered": len(self.markets),
                "series": sorted({m.series_key() for m in self.markets.values()}),
                "assets": sorted({m.asset for m in self.markets.values()}),
                "timeframes": sorted({m.tf for m in self.markets.values()}),
            },
            "ledgers": {k: v.as_dict(marks) for k, v in self.ledgers.items()},
            "pending": self.sim.as_dict()["pending"],
        }

    def persist_status(self) -> None:
        write_json(self._p("latest.json"), self.latest())
        write_json(self._p("sim_state.json"), self.sim.as_dict())
        self.save_ledgers()

    def record_fees(self, markets: list[Market], note: str | None = None) -> None:
        rec = fee_record(markets, note)
        write_json(self._p("fee_schedule.json"), rec)
        append_jsonl(self._p("fee_schedule_history.jsonl"), rec)

    async def refresh_markets(self) -> None:
        found = await asyncio.to_thread(discover_current_and_next)
        new_fee = False
        for key, market in found.items():
            prev = self.markets.get(key)
            self.markets[key] = market
            if prev is None or prev.fee_rate != market.fee_rate or prev.fee_exponent != market.fee_exponent:
                new_fee = True
            for token in (market.up_token, market.down_token):
                if token not in self.books:
                    self.books[token] = Book(asset_id=token, condition_id=market.condition_id)
        if new_fee:
            self.record_fees(list(found.values()), note="market discover / fee refresh")
        write_json(
            self._p("series.json"),
            {
                "recorded_at": iso(now()),
                "recorded_at_shanghai": fmt(now()),
                "source": "https://gamma-api.polymarket.com/events?tag_slug=5m|15m",
                "series": sorted({m.series_key() for m in found.values()}),
                "assets": sorted({m.asset for m in found.values()}),
                "markets": [
                    {
                        "key": m.key(),
                        "asset": m.asset,
                        "tf": m.tf,
                        "slug": m.slug,
                        "title": m.title,
                        "fee_type": m.fee_type,
                        "fees_enabled": m.fees_enabled,
                        "fee_rate": str(m.fee_rate),
                        "fee_exponent": str(m.fee_exponent),
                        "fee_schedule_missing": m.fee_schedule_missing,
                        "complement_ok": m.complement_ok,
                        "skip_reason": m.skip_reason,
                    }
                    for m in found.values()
                ],
            },
        )
        if self.feed:
            wanted: set[str] = set()
            for m in self.active_markets():
                wanted.add(m.up_token)
                wanted.add(m.down_token)
            # Also keep the next window subscribed if already discovered.
            for m in found.values():
                wanted.add(m.up_token)
                wanted.add(m.down_token)
            self.feed.set_wanted(wanted)
            await self.feed.resync()

    def _enqueue_book_log(self, row: dict[str, Any]) -> None:
        q = self._book_log_queue
        if q is None:
            return
        try:
            q.put_nowait(row)
        except asyncio.QueueFull:
            self._book_log_dropped += 1

    async def _book_log_writer(self) -> None:
        q = self._book_log_queue
        assert q is not None
        while not self.stop.is_set() or not q.empty():
            batch: list[dict[str, Any]] = []
            try:
                batch.append(await asyncio.wait_for(q.get(), timeout=0.5))
            except asyncio.TimeoutError:
                continue
            while len(batch) < 50:
                try:
                    batch.append(q.get_nowait())
                except asyncio.QueueEmpty:
                    break

            def _flush(rows: list[dict[str, Any]] = batch) -> None:
                path = self._p("books.jsonl")
                path.parent.mkdir(parents=True, exist_ok=True)
                with path.open("a") as f:
                    for row in rows:
                        if "recorded_at" not in row:
                            row["recorded_at"] = iso(now())
                        f.write(json.dumps(row, default=str) + "\n")

            try:
                await asyncio.to_thread(_flush)
            except Exception:
                log.exception("book log write failed")

    def _heartbeat_row(self) -> dict[str, Any]:
        feed = self.feed
        last_age = None
        if feed and feed.last_message_at is not None:
            try:
                last_age = round(feed._now() - feed.last_message_at, 3)
            except Exception:  # noqa: BLE001
                last_age = None
        return {
            "kind": "heartbeat",
            "run_id": self.run_id,
            "mode": self.mode,
            "now_shanghai": fmt(now()),
            "now_iso": iso(now()),
            "pid": os.getpid(),
            "n_eval": self.n_eval,
            "n_snapshots": self.n_snapshots,
            "n_opportunities": self.n_opportunities,
            "n_ws_messages": self.n_ws_messages,
            "last_eval_at": self.last_eval_at,
            "last_resync_at": self.last_resync_at,
            "last_error": self.last_error,
            "ws_connected": bool(feed.connected) if feed else False,
            "ws_healthy": bool(feed.is_healthy()) if feed else False,
            "last_ws_age_sec": last_age,
            "book_log_dropped": self._book_log_dropped,
            "ledgers": {k: v.as_dict(self.marks()) for k, v in self.ledgers.items()},
            "pending": self.sim.as_dict()["pending"],
        }

    def _write_heartbeat(self) -> None:
        append_jsonl(self._p("heartbeats.jsonl"), self._heartbeat_row())
        self.persist_status()

    async def _heartbeat_loop(self) -> None:
        """Write heartbeats on their own task so HTTP resync cannot stall them."""
        while not self.stop.is_set():
            try:
                await asyncio.to_thread(self._write_heartbeat)
            except Exception:
                log.exception("heartbeat write failed")
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=HEARTBEAT_SEC)
            except asyncio.TimeoutError:
                pass

    async def resync_rest(self, tokens: list[str] | None = None) -> None:
        if tokens is None:
            tokens = []
            for m in self.active_markets():
                tokens.extend([m.up_token, m.down_token])
        tokens = list(dict.fromkeys(tokens))
        sem = asyncio.Semaphore(RESYNC_CONCURRENCY)

        async def _one(token: str) -> tuple[str, tuple[Any, dict] | None, Exception | None]:
            async with sem:
                try:
                    return token, await asyncio.to_thread(fetch_book, token), None
                except Exception as e:  # noqa: BLE001
                    return token, None, e

        results = await asyncio.gather(*[_one(token) for token in tokens]) if tokens else []
        for token, fetched, err in results:
            if err is not None:
                self.last_error = f"GET /book failed for {token}: {err}"
                log.warning(self.last_error)
                await asyncio.to_thread(
                    append_jsonl, self._p("errors.jsonl"), {"error": self.last_error}
                )
                continue
            assert fetched is not None
            book, meta = fetched
            self.books[token] = book
            self._enqueue_book_log({"kind": "rest_book", "meta": meta, **book.summary()})
        self.last_resync_at = iso(now())
        await self.evaluate("rest_resync")

    def _on_ws(self, msg: dict) -> None:
        self.n_ws_messages += 1
        et = msg.get("event_type") or msg.get("type") or msg.get("eventType")
        if et == "book":
            payload = msg.get("payload") or msg
            asset_id = str(payload.get("asset_id") or payload.get("assetId") or "")
            if not asset_id:
                return
            book = self.books.get(asset_id) or Book(asset_id=asset_id)
            apply_snapshot(book, payload, source="ws_book")
            self.books[asset_id] = book
            self._enqueue_book_log({"kind": "ws_book", **book.summary()})
            asyncio.create_task(self.request_eval("ws_book"))
        elif et == "price_change":
            payload = msg.get("payload") or msg
            changes = payload.get("price_changes") or payload.get("priceChanges") or []
            ts = payload.get("timestamp")
            touched = False
            for ch in changes:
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
                touched = True
            if touched:
                asyncio.create_task(self.request_eval("ws_price_change"))
        # last_trade_price / tick_size_change ignored for arb decisions

    async def request_eval(self, trigger: str) -> None:
        """Coalesce high-frequency websocket ticks into one evaluation."""
        self._pending_trigger = trigger
        if self._eval_scheduled:
            return
        self._eval_scheduled = True

        async def _run() -> None:
            try:
                await asyncio.sleep(0.05)
                trig = self._pending_trigger
                self._eval_scheduled = False
                await self.evaluate(trig)
            except Exception:
                self._eval_scheduled = False
                log.exception("debounced evaluate failed")

        asyncio.create_task(_run())

    async def evaluate(self, trigger: str) -> None:
        async with self._eval_lock:
            self.n_eval += 1
            self.last_eval_at = iso(now())
            ts = int(time.time())
            snapshot_books = []
            for market in list(self.markets.values()):
                up, down = self.books_for(market)
                if not up or not down:
                    continue
                if up.best_ask() is None or down.best_ask() is None:
                    continue
                # Observe gaps against optimistic cash / equity-fraction budget.
                marks = self.marks()
                opt = self.ledgers["optimistic"]
                cash_ref = opt.cash
                budget = position_budget(opt.cash, opt.mark_equity(marks), self.size_fraction)
                opp = observe_gap(market, up, down, cash_ref, budget=budget)
                activity = False
                if opp:
                    hp = opp.get("hash_pair") or ""
                    if self._last_opp_hash.get(market.key()) != hp:
                        opp["trigger"] = trigger
                        append_jsonl(self._p("opportunities.jsonl"), opp)
                        self.n_opportunities += 1
                        self._last_opp_hash[market.key()] = hp
                        activity = True
                if (
                    market.start_unix <= ts < market.end_unix
                    and market.accepting_orders
                    and getattr(market, "complement_ok", True)
                    and not getattr(market, "fee_schedule_missing", False)
                ):
                    for ev in apply_optimistic(
                        market, up, down, self.ledgers["optimistic"], self.sim,
                        size_fraction=self.size_fraction, marks=marks,
                    ):
                        append_jsonl(self._p("trades.jsonl"), ev)
                        activity = True
                    for ev in apply_conservative(
                        market, up, down, self.ledgers["conservative"], self.sim,
                        size_fraction=self.size_fraction, marks=marks,
                    ):
                        append_jsonl(self._p("trades.jsonl"), ev)
                        activity = True
                if activity:
                    # ensure the snapshot policy below writes immediately
                    self._last_snapshot_mono = 0.0
                    self._last_persist_mono = 0.0
                snapshot_books.append(
                    {
                        "market_key": market.key(),
                        "slug": market.slug,
                        "up": up.summary(),
                        "down": down.summary(),
                        "gross_sum": (
                            str(up.best_ask()[0] + down.best_ask()[0])
                            if up.best_ask() and down.best_ask()
                            else None
                        ),
                    }
                )
            mono = time.monotonic()
            force = trigger in {"rest_resync", "heartbeat", "dry_cycle", "final", "market_refresh"}
            write_snapshot = force or (mono - self._last_snapshot_mono >= 10.0)
            write_latest = write_snapshot or (mono - self._last_persist_mono >= 1.0)
            if write_snapshot:
                row = {
                    "kind": "snapshot",
                    "trigger": trigger,
                    "mode": self.mode,
                    "books": snapshot_books,
                    "ledgers": {k: v.as_dict(self.marks()) for k, v in self.ledgers.items()},
                }
                append_jsonl(self._p("snapshots.jsonl"), row)
                self.n_snapshots += 1
                self._last_snapshot_mono = mono
            if write_latest or write_snapshot:
                self.persist_status()
                self._last_persist_mono = mono
            await self._handle_expired(ts)

    def _expired_inventory_keys(self, ts: int) -> list[str]:
        """Ledger leftovers and pending legs whose window has ended, even if not in self.markets."""
        keys: set[str] = set()

        def _ended(key: str) -> bool:
            market = self.markets.get(key)
            if market is not None:
                return ts >= market.end_unix
            parsed = parse_market_key(key)
            if parsed is None:
                return False
            _asset, tf, start = parsed
            return ts >= start + TIMEFRAMES[tf]

        for market in self.markets.values():
            if ts >= market.end_unix:
                keys.add(market.key())
        for led in self.ledgers.values():
            for key, pos in led.positions.items():
                if not pos.is_flat() and _ended(key):
                    keys.add(key)
        for key in self.sim.pending:
            if _ended(key):
                keys.add(key)
        return sorted(keys)

    async def _handle_expired(self, ts: int) -> None:
        settled = False
        for key in self._expired_inventory_keys(ts):
            market = self.markets.get(key)
            pending = self.sim.pending.get(key)
            has_pos = any(
                (pos := led.positions.get(key)) is not None and not pos.is_flat()
                for led in self.ledgers.values()
            )
            if not pending and not has_pos:
                continue
            if pending and market is not None:
                up, down = self.books_for(market)
                if up and down:
                    from .simulator import _complete_or_unwind

                    evs = _complete_or_unwind(market, up, down, self.ledgers["conservative"], pending)
                    mono = time.monotonic()
                    last_hold = self._last_hold_log_mono.get(key, 0.0)
                    for ev in evs:
                        if ev.get("action") == "hold_no_bid_to_unwind" and mono - last_hold < HOLD_LOG_SEC:
                            continue
                        if ev.get("action") == "hold_no_bid_to_unwind":
                            self._last_hold_log_mono[key] = mono
                        append_jsonl(self._p("trades.jsonl"), ev)
                    if not any(e.get("kind") == "pending_remains" or e.get("action") == "hold_no_bid_to_unwind" for e in evs):
                        self.sim.pending.pop(key, None)
            # Try resolution / redeem leftover one-leg inventory.
            # Throttle: a tight per-eval Gamma GET starves market refresh and the thread pool.
            # HTTP stays in a worker thread so a slow/timed-out GET cannot block the eval loop.
            mono = time.monotonic()
            last_res = self._last_resolution_mono.get(key, 0.0)
            if mono - last_res < RESOLUTION_REFRESH_SEC:
                continue
            self._last_resolution_mono[key] = mono
            try:
                if market is not None:
                    updated = await asyncio.to_thread(refresh_resolution, market)
                else:
                    updated = await asyncio.to_thread(refresh_resolution_for_key, key)
                self.markets[key] = updated
            except Exception as e:  # noqa: BLE001
                log.info("resolution refresh failed for %s: %s", key, e)
                continue
            prices = updated.outcome_prices
            if not prices:
                continue
            # outcomes are [Up, Down]; a resolved winner is typically "1" / "0".
            try:
                up_p, down_p = d(prices[0]), d(prices[1])
            except Exception:
                continue
            if up_p + down_p != 1:
                continue
            for name, led in self.ledgers.items():
                for ev in led.apply_resolution(key, up_p, down_p):
                    append_jsonl(
                        self._p("trades.jsonl"),
                        {"kind": "trade", "model": name, "market_key": key, **ev},
                    )
                    settled = True
                if name == "conservative":
                    pos = led.positions.get(key)
                    if not pos or pos.is_flat():
                        self.sim.pending.pop(key, None)
        if settled:
            self.persist_status()

    async def dry_cycle(self) -> dict[str, Any]:
        paths.ensure_data_dirs(self.data)
        self.mode = "dry_cycle"
        await self.refresh_markets()
        tokens = []
        for m in self.markets.values():
            tokens.extend([m.up_token, m.down_token])
        await self.resync_rest(tokens)
        self.persist_status()
        result = {
            "ok": True,
            "markets": [m.as_record() for m in self.markets.values()],
            "ledgers": {k: v.as_dict(self.marks()) for k, v in self.ledgers.items()},
            "snapshot_path": str(self._p("snapshots.jsonl")),
            "fee_path": str(self._p("fee_schedule.json")),
        }
        write_json(self._p("dry_cycle.json"), result)
        return result

    def load_ledgers_if_present(self) -> None:
        """Resume paper balances after a mid-window restart. Never invent cash."""
        from .ledger import Position

        for name, filename in (("optimistic", "ledger_optimistic.json"), ("conservative", "ledger_conservative.json")):
            rec = read_json(self._p(filename))
            if not rec:
                continue
            led = self.ledgers[name]
            led.cash = d(rec["cash"])
            led.starting_cash = d(rec.get("starting_cash") or STARTING_CASH)
            led.realized_pnl = d(rec.get("realized_pnl") or 0)
            led.fees_paid = d(rec.get("fees_paid") or 0)
            led.n_trades = int(rec.get("n_trades") or 0)
            led.n_merges = int(rec.get("n_merges") or 0)
            led.n_unwinds = int(rec.get("n_unwinds") or 0)
            led.n_redeems = int(rec.get("n_redeems") or 0)
            led.updated_at = rec.get("updated_at") or ""
            led.positions = {}
            for key, pos in (rec.get("open_positions") or {}).items():
                led.positions[key] = Position(up=d(pos.get("Up") or 0), down=d(pos.get("Down") or 0))
        sim = read_json(self._p("sim_state.json"))
        if sim:
            from .simulator import PendingLeg

            self.sim.last_opt_hash = sim.get("last_opt_hash") or {}
            self.sim.last_con_hash = sim.get("last_con_hash") or {}
            self.sim.pending = {}
            for key, v in (sim.get("pending") or {}).items():
                self.sim.pending[key] = PendingLeg(
                    market_key=v["market_key"],
                    filled_side=v["filled_side"],
                    other_side=v["other_side"],
                    shares=d(v["shares"]),
                    entry_price=d(v["entry_price"]),
                    entry_fee=d(v["entry_fee"]),
                    entry_hash_pair=v["entry_hash_pair"],
                    opened_at=v["opened_at"],
                )

    def init_run(self) -> dict[str, Any]:
        if self._p("stopped_early.md").exists():
            raise SystemExit(
                f"data dir {self.data} was frozen (stopped_early.md present); not starting"
            )
        existing = read_json(self._p("run.json"))
        if existing and existing.get("run_id") and existing.get("start_unix"):
            ended = run_has_ended(existing)
            if ended and not self.open_ended and (
                self.fixed_end_unix is None or int(self.fixed_end_unix) <= int(time.time())
            ):
                raise SystemExit(
                    f"run window already ended at {existing.get('end_shanghai')}; not restarting"
                )
            self.start_unix = int(existing["start_unix"])
            self.run_id = existing.get("run_id")
            if existing.get("size_fraction") is not None:
                self.size_fraction = d(existing["size_fraction"])
            if existing.get("starting_cash") is not None:
                self.starting_cash = d(existing["starting_cash"])
            self.load_ledgers_if_present()
            if self.open_ended:
                self.end_unix = None
                existing["end_unix"] = None
                existing["end_shanghai"] = None
                existing["end_iso"] = None
                existing["open_ended"] = True
                existing["duration_hours"] = None
                existing["extended_at_shanghai"] = fmt(now())
                existing["end_note"] = "User asked to keep this paper desk running with no end time."
            elif self.fixed_end_unix is not None and (
                ended
                or existing.get("end_unix") is None
                or int(self.fixed_end_unix) > int(existing["end_unix"])
            ):
                self.end_unix = int(self.fixed_end_unix)
                existing["end_unix"] = self.end_unix
                existing["end_shanghai"] = fmt(from_unix(self.end_unix))
                existing["end_iso"] = iso(from_unix(self.end_unix))
                existing["open_ended"] = False
                existing["duration_hours"] = (self.end_unix - self.start_unix) / 3600.0
                existing["extended_at_shanghai"] = fmt(now())
            else:
                self.end_unix = int(existing["end_unix"]) if existing.get("end_unix") is not None else None
            existing["pid"] = os.getpid()
            existing["resumed_at_shanghai"] = fmt(now())
            write_json(self._p("run.json"), existing)
            log.info(
                "resuming paper window %s → %s",
                existing.get("start_shanghai"),
                existing.get("end_shanghai") or "open-ended",
            )
            return existing
        started = now()
        self.start_unix = int(started.timestamp())
        if self.open_ended:
            self.end_unix = None
            self.duration_hours = None
        elif self.fixed_end_unix is not None:
            self.end_unix = int(self.fixed_end_unix)
        else:
            self.end_unix = self.start_unix + int(self.duration_hours * 3600)
        if self.end_unix is not None and self.end_unix <= self.start_unix:
            raise SystemExit(
                f"end time {fmt(from_unix(self.end_unix))} is not after start {fmt(from_unix(self.start_unix))}"
            )
        if self.end_unix is not None:
            self.duration_hours = (self.end_unix - self.start_unix) / 3600.0
        self.run_id = started.strftime("%Y%m%d-%H%M%S")
        run = {
            "run_id": self.run_id,
            "paper_only": True,
            "starting_cash": str(self.starting_cash),
            "size_fraction": str(self.size_fraction) if self.size_fraction is not None else None,
            "sizing_rule": SIZING_RULE,
            "duration_hours": self.duration_hours,
            "start_unix": self.start_unix,
            "end_unix": self.end_unix,
            "start_shanghai": fmt(from_unix(self.start_unix)),
            "end_shanghai": fmt(from_unix(self.end_unix)) if self.end_unix is not None else None,
            "start_iso": iso(from_unix(self.start_unix)),
            "end_iso": iso(from_unix(self.end_unix)) if self.end_unix is not None else None,
            "open_ended": bool(self.open_ended),
            "data_dir": str(self.data),
            "pid": os.getpid(),
            "isolation": "This desk lives under /workspace/polymarket-arb-paper/ and does not read or write /workspace/polymarket-maker-paper, /workspace/polymarket-price-level-paper, or /workspace/polymarket-paper.",
            "order_entry": "disabled",
        }
        write_json(self._p("run.json"), run)
        return run

    def past_end(self) -> bool:
        return self.end_unix is not None and time.time() >= self.end_unix

    async def run(self) -> None:
        paths.ensure_data_dirs(self.data)
        write_pid(self._p("collector.pid"))
        run = self.init_run()
        log.info("paper collector starting %s → %s", run["start_shanghai"], run.get("end_shanghai") or "open-ended")
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.stop.set)
            except NotImplementedError:
                pass
        self._book_log_queue = asyncio.Queue(maxsize=BOOK_LOG_QUEUE_MAX)
        self._book_log_task = asyncio.create_task(self._book_log_writer())
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        ws_task: asyncio.Task[None] | None = None
        try:
            self.mode = "poll"
            await self.refresh_markets()
            await self.resync_rest()
            self.feed = MarketFeed(self._on_ws)
            wanted: set[str] = set()
            for m in self.markets.values():
                wanted.add(m.up_token)
                wanted.add(m.down_token)
            self.feed.set_wanted(wanted)
            ws_task = asyncio.create_task(self.feed.run_forever(self.stop))
            self.mode = "websocket"
            last_refresh = 0.0
            last_resync = time.time()
            last_poll = 0.0
            while not self.stop.is_set() and not self.past_end():
                await asyncio.sleep(0.2)
                t = time.time()
                feed = self.feed
                ws_ok = bool(feed and feed.is_healthy())
                if feed and feed.connected and not ws_ok:
                    await feed.force_reconnect()
                self.mode = "websocket" if ws_ok else "poll"
                if t - last_refresh >= MARKET_REFRESH_SEC:
                    try:
                        await self.refresh_markets()
                    except Exception as e:  # noqa: BLE001
                        self.last_error = f"market refresh: {e}"
                        log.warning(self.last_error)
                    last_refresh = t
                if t - last_resync >= REST_RESYNC_SEC:
                    await self.resync_rest()
                    last_resync = t
                if not ws_ok and t - last_poll >= POLL_SEC:
                    await self.resync_rest()
                    last_poll = t
                    last_resync = t
            self.mode = "stopped"
            if self.past_end():
                log.info("window ended at %s; stopping collection", fmt(from_unix(self.end_unix)))
            self.stop.set()
            # Final expired-market handling and snapshot.
            await self._handle_expired(int(time.time()))
            self.persist_status()
            append_jsonl(self._p("heartbeats.jsonl"), {**self._heartbeat_row(), "kind": "final"})
        finally:
            self.stop.set()
            for task in (ws_task, self._heartbeat_task, self._book_log_task):
                if task is None:
                    continue
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass
            clear_pid(self._p("collector.pid"))
            log.info("collector stopped")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Read-only Polymarket UP+DOWN paper arb collector")
    p.add_argument("--data-dir", default=str(paths.DATA))
    p.add_argument("--dry-cycle", action="store_true")
    p.add_argument("--duration-hours", type=float, default=DURATION_HOURS)
    p.add_argument(
        "--starting-cash",
        default=None,
        help="paper USDC starting cash for a new run (default 10000)",
    )
    p.add_argument(
        "--size-fraction",
        default=None,
        help="max fraction of current equity spent on one open (e.g. 0.05). Default: no equity cap.",
    )
    p.add_argument(
        "--end-shanghai",
        default=None,
        help="YYYY-MM-DD HH:MM:SS Asia/Shanghai end for a new or extended run; overrides --duration-hours",
    )
    p.add_argument(
        "--open-ended",
        action="store_true",
        help="keep (or start) this paper run with no end time; cannot be combined with --end-shanghai",
    )
    p.add_argument("--acceptance-dir", action="store_true", help="use data/acceptance")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    data = Path(args.data_dir)
    if args.acceptance_dir:
        data = paths.ACCEPTANCE
    paths.ensure_data_dirs(data)
    _setup_logging(data / "logs" / "collector.log")
    starting_cash = d(args.starting_cash) if args.starting_cash is not None else None
    size_fraction = d(args.size_fraction) if args.size_fraction is not None else None
    if args.open_ended and args.end_shanghai:
        raise SystemExit("use only one of --open-ended and --end-shanghai")
    end_unix = int(parse_shanghai(args.end_shanghai).timestamp()) if args.end_shanghai else None
    desk = Desk(
        data=data,
        duration_hours=args.duration_hours,
        starting_cash=starting_cash,
        size_fraction=size_fraction,
        end_unix=end_unix,
        open_ended=args.open_ended,
    )
    try:
        if (data / "stopped_early.md").exists() and not args.dry_cycle:
            raise SystemExit(f"data dir {data} was frozen (stopped_early.md present); not starting")
        if args.dry_cycle:
            result = asyncio.run(desk.dry_cycle())
            print(json.dumps(result, indent=2, default=str))
            opt = result["ledgers"]["optimistic"]
            con = result["ledgers"]["conservative"]
            if d(opt["cash"]) != desk.starting_cash or d(con["cash"]) != desk.starting_cash:
                raise SystemExit(f"ledger cash is not {desk.starting_cash}: {opt['cash']} {con['cash']}")
            if opt["open_positions"] or con["open_positions"]:
                raise SystemExit("dry cycle left open positions")
            if not (data / "snapshots.jsonl").exists():
                raise SystemExit("dry cycle did not write a snapshot")
            if not (data / "fee_schedule.json").exists():
                raise SystemExit("dry cycle did not record a fee schedule")
            return 0
        # Refuse to start if this data dir already finished its window,
        # unless the caller is extending it (--open-ended or a later --end-shanghai).
        existing = read_json(data / "run.json")
        if existing and run_has_ended(existing) and not args.open_ended:
            if end_unix is None or end_unix <= int(time.time()):
                log.info("existing run window already ended at %s; not starting", existing.get("end_shanghai"))
                print(json.dumps({"started": False, "reason": "window_ended", "run": existing}, indent=2))
                return 0
        asyncio.run(desk.run())
        return 0
    except Exception:
        log.error("collector failed:\n%s", traceback.format_exc())
        raise


if __name__ == "__main__":
    raise SystemExit(main())
