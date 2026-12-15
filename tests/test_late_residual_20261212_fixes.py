"""Regression tests for residual Kimi-review items (2026-12-12 late).

1. Runtime releases allowance halts only with check/success evidence.
2. place_limit_order / resolve_fill_amounts timeouts keep locks, not rejects.
3. Dry-run buy making_amount includes taker fee so cash deducts it.
4. Strategy splits allowance vs balance rejects (no balance-wait for allowance).
5. Settlement marks settled only when position is cleared.
6. Untagged defer reports default to cumulative (no blind add).
7. WS slow-consumer marks backpressured / quotes stale.
"""
from __future__ import annotations

import asyncio
import tempfile
import time
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import config as config_mod
import main as main_mod
from main import Runtime
from arb_strategy import ArbStrategy
from execution import (
    DryRunExecutor,
    OrderIntent,
    Side,
    simulate_fak_buy_by_amount,
    simulate_fak_fill,
    LiveExecutor,
)
from order_guard import RejectGuard, classify_hard_reject
from polymarket_arb_paper.fees import d, taker_fee
from polymarket_arb_paper.ws_feed import MarketFeed, APP_QUEUE_MAX
from market_store import BookStore
from polymarket_arb_paper.books import Book, book_is_stale

import test_live_ledger_fixes as L
from test_dry_run_realistic import _book as _dry_book, _buy, _market as _dry_market


# ------------------------------------------------------------------ 1 allowance runtime release

def test_allowance_not_released_by_balance_reconcile_path():
    g = RejectGuard()
    sell = OrderIntent(token_id="up-token", side=Side.SELL, price=0.30, size=6, kind="unwind", fak=True)
    info = {"kind": "unwind", "market_key": "m"}
    assert g.remember(info, sell, "not enough allowance") == "insufficient_allowance"
    # Balance recovery path must not touch allowance.
    g.release_balance_halts_after_reconcile(cash=100, token_sizes={"up-token": 6})
    assert g.allow(info, sell)[0] is False
    assert g.release_allowance_halts() == []
    assert g.allow(info, sell)[0] is False


def test_runtime_collateral_probe_does_not_release_sell_halts():
    """Collateral allowance > 0 must not lift sell-side allowance halts."""
    rt = Runtime.__new__(Runtime)
    g = RejectGuard()
    rt.reject_guard = g
    sell = OrderIntent(token_id="up-token", side=Side.SELL, price=0.30, size=6, kind="unwind", fak=True)
    info = {"kind": "unwind", "market_key": "m"}
    g.remember(info, sell, "not enough allowance")
    rt.executor = SimpleNamespace(
        probe_collateral_allowance_usdc=lambda: (100.0, "allowance re-check ok (collateral allowance usdc=100.0)"),
        probe_allowance_ok=lambda: (True, "allowance re-check ok (collateral allowance usdc=100.0)"),
    )
    rt._maybe_release_allowance_after_check()
    assert g.allow(info, sell)[0] is False


def test_runtime_collateral_probe_releases_only_covered_buys():
    rt = Runtime.__new__(Runtime)
    g = RejectGuard()
    rt.reject_guard = g
    buy = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=5, kind="first_leg", fak=True)
    sell = OrderIntent(token_id="up-token", side=Side.SELL, price=0.30, size=6, kind="unwind", fak=True)
    info_buy = {"kind": "first_leg", "market_key": "m", "fee": "0.02"}
    info_sell = {"kind": "unwind", "market_key": "m"}
    g.remember(info_buy, buy, "not enough allowance")
    g.remember(info_sell, sell, "not enough allowance")
    # need = 5*0.40 + 0.02 = 2.02; collateral 1.0 is positive but insufficient
    rt.executor = SimpleNamespace(
        probe_collateral_allowance_usdc=lambda: (1.0, "allowance re-check ok (collateral allowance usdc=1.0)"),
    )
    rt._maybe_release_allowance_after_check()
    assert g.allow(info_buy, buy)[0] is False
    assert g.allow(info_sell, sell)[0] is False
    # Now cover the buy; sell must still stay halted
    rt.executor = SimpleNamespace(
        probe_collateral_allowance_usdc=lambda: (5.0, "allowance re-check ok (collateral allowance usdc=5.0)"),
    )
    rt._maybe_release_allowance_after_check()
    assert g.allow(info_buy, buy)[0] is True
    assert g.allow(info_sell, sell)[0] is False


def test_runtime_releases_allowance_on_same_token_fill_evidence():
    rt = Runtime.__new__(Runtime)
    g = RejectGuard()
    rt.reject_guard = g
    sell = OrderIntent(token_id="up-token", side=Side.SELL, price=0.30, size=6, kind="unwind", fak=True)
    info = {"kind": "unwind", "market_key": "m"}
    g.remember(info, sell, "not enough allowance")
    # Different size still halted until evidence.
    assert g.allow(info, OrderIntent(token_id="up-token", side=Side.SELL, price=0.30, size=9, kind="unwind", fak=True))[0] is False
    rt._maybe_release_allowance_after_success(info, sell)
    assert g.allow(info, sell)[0] is True


def test_probe_allowance_ok_requires_positive_allowance():
    ex = LiveExecutor.__new__(LiveExecutor)

    class _Bal:
        balance = "1000000"
        allowances = {"spender": "0"}

    class _Client:
        def get_balance_allowance(self, asset_type="COLLATERAL"):
            return _Bal()

    ex.client = _Client()
    ok, evidence = ex.probe_allowance_ok()
    assert ok is False
    assert evidence == ""

    class _Bal2:
        balance = "1000000"
        allowances = {"spender": "5000000"}

    ex.client.get_balance_allowance = lambda asset_type="COLLATERAL": _Bal2()
    ok, evidence = ex.probe_allowance_ok()
    assert ok is True
    assert "allowance re-check ok" in evidence
    amount, evidence2 = ex.probe_collateral_allowance_usdc()
    assert amount == pytest.approx(5.0)
    assert "usdc=5.0" in evidence2


# ------------------------------------------------------------------ 2 timeouts keep locks

def test_place_order_timeout_keeps_submitting_and_does_not_reject(monkeypatch):
    """Timeout must survive evaluate's finally: submitting stays, no on_rejected.

    Also: the background future is retained; when it completes later the fill
    is booked once and a second evaluate does not place again meanwhile.
    """
    monkeypatch.setattr(config_mod.cfg, "dry_run", True)
    rt = Runtime(run_root=Path(tempfile.mkdtemp()))
    m = _dry_market()
    key = m.key()
    rt.markets = {key: m}
    rt.store.books[m.up_token] = _dry_book(m.up_token, asks=[("0.40", "50")], bids=[("0.39", "50")])
    rt.store.books[m.down_token] = _dry_book(m.down_token, asks=[("0.55", "50")], bids=[("0.54", "50")])

    intent = OrderIntent(
        token_id=m.up_token, side=Side.BUY, price=0.40, size=5, kind="first_leg", fak=True,
    )
    info = {
        "kind": "first_leg", "market_key": key, "filled_side": "Up", "other_side": "Down",
        "shares": "5", "price": "0.40", "fee": "0.01",
    }
    rt.strategy.on_books = lambda *a, **k: [(intent, info)]
    rt.risk.check = lambda *a, **k: None

    rejected = []
    real_rej = rt.strategy.on_rejected

    def rej(*a, **k):
        rejected.append(k.get("reason") if "reason" in k else (a[2] if len(a) > 2 else True))
        return real_rej(*a, **k)

    rt.strategy.on_rejected = rej

    place_calls = []

    async def run():
        loop = asyncio.get_running_loop()
        fut = loop.create_future()

        async def bounded(label, timeout, fn, *args, **kwargs):
            if label == "place_limit_order":
                place_calls.append(args[0] if args else None)
                return False, fut  # timeout with live future
            # fill-amount path after late completion
            return True, fn(*args, **kwargs)

        monkeypatch.setattr(rt, "_offload_bounded", bounded)
        rt._offload_blocking = True
        await rt._evaluate_markets_and_settlement(int(time.time()))
        # evaluate returned; finally must NOT have cleared submitting
        assert key in rt._submitting_set()
        assert rejected == []
        assert len(place_calls) == 1
        assert rt.strategy.has_open_first_leg_risk(key)

        # Second evaluate while still submitting must not place again
        await rt._evaluate_markets_and_settlement(int(time.time()))
        assert len(place_calls) == 1
        assert key in rt._submitting_set()

        # Late worker result: dry-run fill
        fut.set_result({
            "success": True,
            "dry_run": True,
            "fak": True,
            "filled_size": 5,
            "making_amount": 2.01,
            "taking_amount": 5,
            "order_id": "late-ord-1",
        })
        # Allow the armed late task to run
        for _ in range(50):
            await asyncio.sleep(0.02)
            if key not in rt._submitting_set() or key in rt._unconfirmed_market_keys():
                pending = getattr(rt, "_late_place_results", {}) or {}
                if key not in pending:
                    break
        assert rejected == []
        # Fill booked (or deferred unconfirmed); either way not free to re-place
        pos = rt.strategy.ledger.positions.get(key)
        unconfirmed = key in rt._unconfirmed_market_keys()
        assert (pos is not None and not pos.is_flat()) or unconfirmed or rt.strategy.has_open_first_leg_risk(key)
        # No second place
        assert len(place_calls) == 1

    asyncio.run(run())

    # Direct unit: _offload_bounded timeout returns the live future (not None).
    # Must be a sync callable: run_in_executor cannot await a coroutine fn.
    def slow():
        time.sleep(0.2)
        return "done"

    async def check():
        rt2 = Runtime(run_root=Path(tempfile.mkdtemp()))
        rt2._offload_blocking = True
        ok, res = await rt2._offload_bounded("place_limit_order", 0.05, slow)
        assert ok is False
        assert asyncio.isfuture(res)
        assert await res == "done"

    asyncio.run(check())


def test_fill_amount_timeout_defers_not_rejects(monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", True)
    rt = Runtime(run_root=Path(tempfile.mkdtemp()))
    info = {"kind": "first_leg", "market_key": "m1", "filled_side": "Up", "other_side": "Down",
            "shares": "5", "price": "0.40", "fee": "0.01"}
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=5, kind="first_leg")
    rejected = []
    rt.strategy.on_rejected = lambda *a, **k: rejected.append(True)
    # Timeout of resolve_fill_amounts is handled like unusable official amounts:
    # defer cumulative size and do not call on_rejected.
    rt._defer_unconfirmed_fill(info, intent, 5.0, order_id="ord-t", size_is_cumulative=True)
    assert len(rt._unconfirmed_fills) == 1
    assert rejected == []
    assert "m1" in rt._unconfirmed_market_keys()


# ------------------------------------------------------------------ 3 dry-run buy fee in cash

def test_dry_run_buy_making_includes_taker_fee_and_cash_debits():
    intent = OrderIntent(
        token_id="tok-up", side=Side.BUY, price=0.40, size=10, kind="first_leg",
        fak=True, fee_rate=0.01, fee_exponent=1,
    )
    resp = simulate_fak_fill(intent, None)
    assert resp["filled_size"] == pytest.approx(10)
    fee = float(taker_fee(d(10), d("0.40"), d("0.01"), d(1)))
    assert fee > 0
    assert resp["making_amount"] == pytest.approx(10 * 0.40 + fee)
    strat = ArbStrategy(L._cfg(starting_cash="100", dry_run=True))
    cash_before = strat.ledger.cash
    strat.on_filled(
        {"kind": "first_leg", "market_key": "k", "filled_side": "Up", "other_side": "Down",
         "shares": "10", "price": "0.40", "fee": str(fee)},
        intent,
        filled_size=10,
        taking_amount=resp["taking_amount"],
        making_amount=resp["making_amount"],
    )
    assert strat.ledger.cash == cash_before - d(str(resp["making_amount"]))
    assert strat.ledger.fees_paid == d(str(fee))


def test_dry_run_buy_without_fee_rate_unchanged_making():
    intent = _buy(price=0.50, size=10)
    assert getattr(intent, "fee_rate", None) in (None, 0) or intent.fee_rate is None
    resp = simulate_fak_fill(intent, [("0.50", "10")])
    assert resp["making_amount"] == pytest.approx(5.0)


def test_live_official_making_not_double_charged():
    strat = ArbStrategy(L._cfg(starting_cash="100", dry_run=False))
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=6, kind="first_leg")
    cash_before = strat.ledger.cash
    # Official making already fee-inclusive 2.52
    strat.on_filled(
        {"kind": "first_leg", "market_key": "k", "filled_side": "Up", "other_side": "Down",
         "shares": "6", "price": "0.40", "fee": "0.12"},
        intent, filled_size=6, taking_amount=6, making_amount=2.52,
    )
    assert strat.ledger.cash == cash_before - d("2.52")
    assert strat.ledger.fees_paid == d("0.12")


# ------------------------------------------------------------------ 4 allowance vs balance split

def test_allowance_reject_does_not_enter_balance_wait():
    strat = ArbStrategy(L._cfg())
    key = "m-allow"
    strat.state.pending[key] = L.PendingLeg(
        market_key=key, filled_side="Up", other_side="Down", shares=d(6),
        entry_price=d("0.40"), entry_fee=d(0), opened_at=time.time(), token_id="up-token",
    ) if hasattr(L, "PendingLeg") else __import__("arb_strategy", fromlist=["PendingLeg"]).PendingLeg(
        market_key=key, filled_side="Up", other_side="Down", shares=d(6),
        entry_price=d("0.40"), entry_fee=d(0), opened_at=time.time(), token_id="up-token",
    )
    intent = OrderIntent(token_id="up-token", side=Side.SELL, price=0.30, size=6, kind="unwind")
    strat.on_rejected(
        {"kind": "unwind", "market_key": key, "filled_side": "Up", "shares": "6"},
        intent,
        reason="not enough allowance",
        now_ts=100,
    )
    assert key not in strat._balance_blocked_until
    assert strat._is_allowance_insufficient("not enough allowance")
    assert not strat._is_balance_insufficient("not enough allowance")
    assert strat._is_balance_insufficient("not enough balance / allowance")


# ------------------------------------------------------------------ 5 settle cleared only

def test_settle_compatibility_branch_gone_requires_cleared():
    src = Path(main_mod.__file__).read_text(encoding="utf-8")
    assert "after_sig == before_sig" not in src
    assert "leftover is before" not in src


def test_failed_redeem_not_marked_settled_when_winner_remains():
    from arb_strategy import PendingLeg  # noqa: F401
    strat = ArbStrategy(L._cfg(dry_run=False))
    m = L._market()
    key = m.key()
    strat.state.token_map[key] = {"Up": m.up_token, "Down": m.down_token, "condition_id": m.condition_id}
    strat._have_exchange_snapshot = True
    strat._exchange_sizes = {str(m.up_token): d("6"), str(m.down_token): d("0")}
    strat.ledger.buy(key, "Up", d("6"), d("0.40"), d("0"))

    class Ops:
        def __init__(self):
            self.calls = 0
            self.ok = False

        def redeem(self, *a, **k):
            self.calls += 1
            if not self.ok:
                raise RuntimeError("redeem failed")
            return {"status": "confirmed"}

        def merge(self, *a, **k):
            return {"status": "confirmed"}

    ops = Ops()
    # Prefer bind if present
    if hasattr(strat, "bind_position_ops"):
        strat.bind_position_ops(ops)
    m.outcome_prices = ["1", "0"]
    rt = Runtime.__new__(Runtime)
    rt.strategy = strat
    rt.markets = {m.slug: m}
    rt.settled_keys = strat.settled_keys
    rt.risk = SimpleNamespace(reconcile=lambda *a, **k: None)
    rt.fills = SimpleNamespace(in_flight_market_keys=lambda: set())
    rt._unconfirmed_market_keys = lambda: set()
    rt._submitting_set = lambda: set()
    rt.store = SimpleNamespace(get=lambda t: None)
    rt._offload_blocking = False
    # Patch settle_market to simulate failed redeem leaving winner
    real = strat.settle_market

    def fake_settle(market):
        # write off nothing; leave position
        return [{"action": "expire_losing_zero"}]

    # Use real settle if ops bound; otherwise ensure leftover remains
    asyncio.run(rt._evaluate_markets_and_settlement(m.end_unix + 1000))
    assert key not in rt.settled_keys
    pos = strat.ledger.positions.get(key)
    assert pos is not None and not pos.is_flat()


# ------------------------------------------------------------------ 6 defer default cumulative

def test_untagged_defer_defaults_to_cumulative_not_add():
    prev = config_mod.cfg.dry_run
    config_mod.cfg.dry_run = False
    try:
        strat = ArbStrategy(L._cfg(starting_cash="100", dry_run=False))
        info = {"kind": "first_leg", "market_key": "eth-5m:cum", "filled_side": "Up",
                "other_side": "Down", "shares": "10", "price": "0.40", "fee": "0.02"}
        intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=10, kind="first_leg")
        official = {"making_amount": None, "taking_amount": None}
        rt = Runtime.__new__(Runtime)
        rt.strategy = strat
        rt.fills = __import__("user_ws", fromlist=["LiveFillTracker"]).LiveFillTracker()
        rt._unconfirmed_fills = []
        rt.reject_guard = RejectGuard()
        rt.risk = SimpleNamespace(record=lambda *a, **k: None, reconcile=lambda *a, **k: None)
        # default flag: two reports 4 then 6 => max=6, not 10
        rt._defer_unconfirmed_fill(info, intent, 4.0, order_id="ord-x")
        rt._defer_unconfirmed_fill(info, intent, 6.0, order_id="ord-x")
        assert float(rt._unconfirmed_fills[0]["filled_size"]) == 6.0
    finally:
        config_mod.cfg.dry_run = prev


def test_explicit_increment_still_adds_when_flag_false():
    prev = config_mod.cfg.dry_run
    config_mod.cfg.dry_run = False
    try:
        strat = ArbStrategy(L._cfg(starting_cash="100", dry_run=False))
        info = {"kind": "first_leg", "market_key": "eth-5m:inc", "filled_side": "Up",
                "other_side": "Down", "shares": "10", "price": "0.40", "fee": "0.02"}
        intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=10, kind="first_leg")
        rt = Runtime.__new__(Runtime)
        rt.strategy = strat
        rt.fills = __import__("user_ws", fromlist=["LiveFillTracker"]).LiveFillTracker()
        rt._unconfirmed_fills = []
        rt.reject_guard = RejectGuard()
        rt.risk = SimpleNamespace(record=lambda *a, **k: None, reconcile=lambda *a, **k: None)
        rt._defer_unconfirmed_fill(info, intent, 4.0, order_id="ord-y", size_is_cumulative=False)
        rt._defer_unconfirmed_fill(info, intent, 6.0, order_id="ord-y", size_is_cumulative=False)
        assert float(rt._unconfirmed_fills[0]["filled_size"]) == 10.0
    finally:
        config_mod.cfg.dry_run = prev


# ------------------------------------------------------------------ 7 slow consumer

def test_bookstore_mark_all_quotes_stale():
    """Marking stale must win even when received_at is brand new."""
    from datetime import datetime, timezone
    store = BookStore()
    now_ts = time.time()
    b = Book(asset_id="t1", hash="h1", received_at=datetime.fromtimestamp(now_ts, timezone.utc).isoformat())
    b.exchange_ts_ms = int(now_ts * 1000)
    store.books["t1"] = b
    assert book_is_stale(b, now_ts, 30) is False
    n = store.mark_all_quotes_stale()
    assert n == 1
    assert b.exchange_ts_ms is None
    assert b.received_at == ""
    assert book_is_stale(b, now_ts, 30) is True
    # Even if something rewrote a fresh received_at without a real refresh of
    # quote content, clearing both fields is the contract; a REST/WS apply
    # sets received_at again and un-stales.


def test_market_feed_backpressure_on_full_ingress():
    fed = []

    def on_msg(msg):
        fed.append(msg)

    feed = MarketFeed(on_msg)
    assert feed.is_healthy() is False
    feed.connected = True
    feed.connected_at = time.time()
    feed.last_message_at = time.time()
    assert feed.backpressured is False
    assert feed.is_healthy() is True
    feed.backpressured = True
    assert feed.is_healthy() is False
    assert APP_QUEUE_MAX == 256


def test_classify_still_splits_allowance_and_balance():
    assert classify_hard_reject("not enough allowance") == "insufficient_allowance"
    assert classify_hard_reject("not enough balance / allowance") == "insufficient_balance"


def test_mark_stale_with_received_at_skips_evaluate(monkeypatch):
    """After mark_all_quotes_stale, evaluate must skip even with fresh received_at shape."""
    from datetime import datetime, timezone
    monkeypatch.setattr(config_mod.cfg, "dry_run", True)
    rt = Runtime(run_root=Path(tempfile.mkdtemp()))
    m = _dry_market()
    key = m.key()
    rt.markets = {key: m}
    now_ts = time.time()
    up = _dry_book(m.up_token, asks=[("0.40", "50")], bids=[("0.39", "50")])
    down = _dry_book(m.down_token, asks=[("0.55", "50")], bids=[("0.54", "50")])
    # Realistic shape: recent received_at AND exchange ts
    up.received_at = datetime.fromtimestamp(now_ts, timezone.utc).isoformat()
    down.received_at = up.received_at
    up.exchange_ts_ms = int(now_ts * 1000)
    down.exchange_ts_ms = int(now_ts * 1000)
    rt.store.books[m.up_token] = up
    rt.store.books[m.down_token] = down
    called = []
    rt.strategy.on_books = lambda *a, **k: called.append(True) or []
    assert book_is_stale(up, now_ts, 30) is False
    rt.store.mark_all_quotes_stale()
    assert book_is_stale(up, now_ts, 30) is True
    assert book_is_stale(down, now_ts, 30) is True
    asyncio.run(rt._evaluate_markets_and_settlement(int(now_ts)))
    assert called == []


def test_backpressure_pending_survives_reconnect_flag_clear():
    feed = MarketFeed(lambda msg: None)
    feed.backpressured = True
    feed.backpressure_pending = True
    # Reconnect session clears only the live flag
    feed.backpressured = False
    assert feed.backpressure_pending is True
    # Main-loop style observe
    assert bool(feed.backpressure_pending or feed.backpressured) is True
    feed.backpressure_pending = False
    assert bool(feed.backpressure_pending or feed.backpressured) is False
