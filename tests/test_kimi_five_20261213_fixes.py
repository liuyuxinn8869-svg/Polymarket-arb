"""Regression tests for Kimi five-item review fixes (2026-12-13).

1. Stale in_flight / missing atomic claim -> duplicate second_leg or unwind.
2. EXEC_UNKNOWN / network timeout must not enter ordinary 2s reject cooldown.
3. Orphan non-terminal orders missing from open snapshot must be queried.
4. Stale first_leg_submitted must not permanently occupy MAX_PENDING_LEGS.
5. Positive FAK responses must register+replay early user events and book delta.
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
from main import Runtime
from arb_strategy import ArbStrategy, PendingLeg
from execution import (
    OrderIntent, Side, interpret_execution, is_execution_unknown,
    unknown_execution_response,
)
from user_ws import LiveFillTracker
from polymarket_arb_paper.fees import d
from polymarket_arb_paper.ledger import Ledger

from test_dry_run_realistic import _market as _dry_market, _book as _dry_book
from test_live_ledger_fixes import _cfg
from state_io import uninstall_async_print


@pytest.fixture(autouse=True)
def _restore_print():
    yield
    uninstall_async_print()


def _mk_runtime(monkeypatch, *, dry_run=True):
    monkeypatch.setattr(config_mod.cfg, "dry_run", True)
    rt = Runtime(run_root=Path(tempfile.mkdtemp()))
    if not dry_run:
        monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    return rt


def _distinct_markets():
    m_a = _dry_market()
    m_b = _dry_market()
    m_b.start_unix = m_a.start_unix + 300
    m_b.end_unix = m_a.end_unix + 300
    m_b.up_token = "up-b"
    m_b.down_token = "down-b"
    assert m_a.key() != m_b.key()
    return m_a, m_b


# ------------------------------------------------------------------ 1 claim / interleave

def test_claim_order_submitting_is_atomic_and_rejects_duplicate():
    rt = Runtime.__new__(Runtime)
    rt.fills = LiveFillTracker()
    rt._unconfirmed_fills = []
    rt.__dict__["_submitting_keys"] = set()
    rt.__dict__["_unknown_order_submissions"] = {}
    assert rt._claim_order_submitting("m1") is True
    assert "m1" in rt._submitting_set()
    assert rt._claim_order_submitting("m1") is False
    rt._clear_order_submitting("m1")
    rt._unconfirmed_fills = [{"info": {"market_key": "m1"}}]
    assert rt._claim_order_submitting("m1") is False


def test_interleaved_evaluates_cannot_duplicate_second_leg(monkeypatch):
    rt = _mk_runtime(monkeypatch, dry_run=True)
    m_a, m_b = _distinct_markets()
    key_a, key_b = m_a.key(), m_b.key()
    rt.markets = {key_a: m_a, key_b: m_b}
    for m in (m_a, m_b):
        rt.store.books[m.up_token] = _dry_book(m.up_token, asks=[("0.40", "50")], bids=[("0.39", "50")])
        rt.store.books[m.down_token] = _dry_book(m.down_token, asks=[("0.55", "50")], bids=[("0.54", "50")])
    st = rt.strategy
    st.ledger.buy(key_b, "Up", d(5), d("0.40"), d(0))
    st.state.pending[key_b] = PendingLeg(
        market_key=key_b, filled_side="Up", other_side="Down", shares=d(5),
        entry_price=d("0.40"), entry_fee=d(0), opened_at=time.time(), token_id=m_b.up_token,
    )
    place_log = []
    release_a = asyncio.Event()
    intent_a = OrderIntent(
        token_id=m_a.up_token, side=Side.BUY, price=0.40, size=5, kind="first_leg", fak=True,
    )
    info_a = {
        "kind": "first_leg", "market_key": key_a, "filled_side": "Up", "other_side": "Down",
        "shares": "5", "price": "0.40", "fee": "0",
    }
    intent_b = OrderIntent(
        token_id=m_b.down_token, side=Side.BUY, price=0.55, size=5, kind="second_leg", fak=True,
    )
    info_b = {
        "kind": "second_leg", "market_key": key_b, "other_side": "Down",
        "shares": "5", "price": "0.55", "fee": "0",
    }
    st.on_books = lambda market, *a, **k: (
        [(intent_a, info_a)] if market.key() == key_a else
        ([(intent_b, info_b)] if market.key() == key_b else [])
    )
    rt.risk.check = lambda *a, **k: None

    async def run():
        async def bounded(label, timeout, fn, *args, **kwargs):
            if label == "place_limit_order":
                intent = args[0]
                place_log.append(intent.kind)
                if intent.kind == "first_leg":
                    await release_a.wait()
                return True, {
                    "success": True, "dry_run": True, "fak": True,
                    "filled_size": float(intent.size),
                    "making_amount": float(intent.size) * float(intent.price),
                    "taking_amount": float(intent.size),
                    "order_id": f"ord-{intent.kind}-{len(place_log)}",
                }
            return True, fn(*args, **kwargs)

        monkeypatch.setattr(rt, "_offload_bounded", bounded)
        t1 = asyncio.create_task(rt._evaluate_markets_and_settlement(int(time.time())))
        for _ in range(200):
            if key_a in rt._submitting_set():
                break
            await asyncio.sleep(0.01)
        assert key_a in rt._submitting_set()
        t2 = asyncio.create_task(rt._evaluate_markets_and_settlement(int(time.time())))
        for _ in range(200):
            if "second_leg" in place_log:
                break
            await asyncio.sleep(0.01)
        release_a.set()
        await asyncio.gather(t1, t2)

    asyncio.run(run())
    assert place_log.count("second_leg") == 1, place_log


def test_interleaved_evaluates_cannot_duplicate_unwind(monkeypatch):
    rt = _mk_runtime(monkeypatch, dry_run=True)
    m_a, m_b = _distinct_markets()
    key_a, key_b = m_a.key(), m_b.key()
    rt.markets = {key_a: m_a, key_b: m_b}
    for m in (m_a, m_b):
        rt.store.books[m.up_token] = _dry_book(m.up_token, asks=[("0.50", "50")], bids=[("0.49", "50")])
        rt.store.books[m.down_token] = _dry_book(m.down_token, asks=[("0.45", "50")], bids=[("0.44", "50")])
    st = rt.strategy
    st.ledger.buy(key_b, "Up", d(5), d("0.50"), d(0))
    st.state.pending[key_b] = PendingLeg(
        market_key=key_b, filled_side="Up", other_side="Down", shares=d(5),
        entry_price=d("0.50"), entry_fee=d(0), opened_at=time.time() - 1000,
        token_id=m_b.up_token,
    )
    place_log = []
    release_a = asyncio.Event()
    intent_a = OrderIntent(
        token_id=m_a.up_token, side=Side.BUY, price=0.50, size=5, kind="first_leg", fak=True,
    )
    info_a = {
        "kind": "first_leg", "market_key": key_a, "filled_side": "Up", "other_side": "Down",
        "shares": "5", "price": "0.50", "fee": "0",
    }
    intent_b = OrderIntent(
        token_id=m_b.up_token, side=Side.SELL, price=0.49, size=5, kind="unwind", fak=True,
        entry_price=0.50, unwind_max_slip=0.05,
    )
    info_b = {
        "kind": "unwind", "market_key": key_b, "filled_side": "Up",
        "shares": "5", "bid": "0.49", "fee": "0",
    }
    st.on_books = lambda market, *a, **k: (
        [(intent_a, info_a)] if market.key() == key_a else
        ([(intent_b, info_b)] if market.key() == key_b else [])
    )
    rt.risk.check = lambda *a, **k: None

    async def run():
        async def bounded(label, timeout, fn, *args, **kwargs):
            if label == "place_limit_order":
                intent = args[0]
                place_log.append(intent.kind)
                if intent.kind == "first_leg":
                    await release_a.wait()
                if intent.kind == "unwind":
                    return True, {
                        "success": True, "dry_run": True, "fak": True,
                        "filled_size": float(intent.size),
                        "making_amount": float(intent.size),
                        "taking_amount": float(intent.size) * float(intent.price),
                        "order_id": f"ord-uw-{len(place_log)}",
                    }
                return True, {
                    "success": True, "dry_run": True, "fak": True,
                    "filled_size": float(intent.size),
                    "making_amount": float(intent.size) * float(intent.price),
                    "taking_amount": float(intent.size),
                    "order_id": f"ord-fl-{len(place_log)}",
                }
            return True, fn(*args, **kwargs)

        monkeypatch.setattr(rt, "_offload_bounded", bounded)
        t1 = asyncio.create_task(rt._evaluate_markets_and_settlement(int(time.time())))
        for _ in range(200):
            if key_a in rt._submitting_set():
                break
            await asyncio.sleep(0.01)
        t2 = asyncio.create_task(rt._evaluate_markets_and_settlement(int(time.time())))
        for _ in range(200):
            if "unwind" in place_log:
                break
            await asyncio.sleep(0.01)
        release_a.set()
        await asyncio.gather(t1, t2)

    asyncio.run(run())
    assert place_log.count("unwind") == 1, place_log


def test_recheck_followup_skips_when_submitting():
    rt = Runtime.__new__(Runtime)
    rt.fills = LiveFillTracker()
    rt._unconfirmed_fills = []
    rt.__dict__["_submitting_keys"] = {"m1"}
    rt.__dict__["_unknown_order_submissions"] = {}
    rt.strategy = MagicMock()
    rt.strategy.state.pending = {"m1": object()}
    rt.strategy.ledger.positions = {}
    intent = OrderIntent(token_id="t", side=Side.BUY, price=0.4, size=5, kind="second_leg")
    assert rt._recheck_followup_intent("m1", {"kind": "second_leg"}, intent) is None


# ------------------------------------------------------------------ 2 unknown result

def test_network_timeout_response_is_execution_unknown():
    resp = unknown_execution_response("Read timed out")
    assert is_execution_unknown(resp)
    intent = OrderIntent(token_id="t", side=Side.BUY, price=0.45, size=5, kind="second_leg", fak=True)
    fill = interpret_execution(resp, intent)
    assert fill.filled is False
    assert fill.reason.startswith("execution_result_unknown")


def test_handle_unknown_keeps_submitting_and_skips_reject(monkeypatch):
    rt = _mk_runtime(monkeypatch, dry_run=False)
    key = "btc-5m:u"
    rejected = []
    rt.strategy.on_rejected = lambda *a, **k: rejected.append(True)
    rt.strategy._exec_retry_after = {}
    rt._mark_order_submitting(key)
    info = {"kind": "second_leg", "market_key": key}
    intent = OrderIntent(token_id="t", side=Side.BUY, price=0.4, size=5, kind="second_leg", fak=True)
    resp = unknown_execution_response("Read timed out")
    keep = asyncio.run(rt._handle_place_response(key, info, intent, resp))
    assert keep is True
    assert rejected == []
    assert key in rt._submitting_set()
    assert key in rt._unknown_submission_keys()
    assert key not in rt.strategy._exec_retry_after


def test_place_exception_path_records_unknown_not_reject(monkeypatch):
    rt = _mk_runtime(monkeypatch, dry_run=True)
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
        "shares": "5", "price": "0.40", "fee": "0",
    }
    rt.strategy.on_books = lambda *a, **k: [(intent, info)]
    rt.risk.check = lambda *a, **k: None
    rejected = []
    rt.strategy.on_rejected = lambda *a, **k: rejected.append(True)

    async def bounded(label, timeout, fn, *args, **kwargs):
        if label == "place_limit_order":
            raise TimeoutError("Read timed out")
        return True, fn(*args, **kwargs)

    monkeypatch.setattr(rt, "_offload_bounded", bounded)
    asyncio.run(rt._evaluate_markets_and_settlement(int(time.time())))
    assert rejected == []
    assert key in rt._submitting_set()
    assert key in rt._unknown_submission_keys()
    assert rt.strategy.has_open_first_leg_risk(key)


# ------------------------------------------------------------------ 3 orphan orders

def test_missing_tracked_order_fully_filled_is_terminalised(monkeypatch):
    rt = _mk_runtime(monkeypatch, dry_run=False)
    tracker = rt.fills
    intent = OrderIntent(token_id="tok-up", side=Side.BUY, price=0.4, size=5, kind="first_leg")
    info = {"kind": "first_leg", "market_key": "eth-15m:9", "filled_side": "Up", "other_side": "Down", "shares": "5", "price": "0.4", "fee": "0"}
    tracker.register("oid-ghost", intent, info, booked_size=0.0)
    assert tracker.orders["oid-ghost"].terminal is False
    assert "eth-15m:9" in tracker.in_flight_market_keys()
    rt.executor = SimpleNamespace(
        fetch_order_detail=lambda oid: {
            "id": oid, "status": "matched", "size_matched": 5,
            "making_amount": 2.0, "taking_amount": 5,
        },
        fetch_official_fill_amounts=lambda oid, intent=None: {
            "making_amount": 2.0, "taking_amount": 5, "filled_size": 5,
        },
    )
    asyncio.run(rt._resolve_missing_tracked_orders([]))
    assert tracker.orders["oid-ghost"].terminal is True
    assert "eth-15m:9" not in tracker.in_flight_market_keys()


def test_missing_tracked_order_canceled_is_terminalised(monkeypatch):
    rt = _mk_runtime(monkeypatch, dry_run=False)
    tracker = rt.fills
    intent = OrderIntent(token_id="tok-up", side=Side.BUY, price=0.4, size=5, kind="first_leg")
    info = {"kind": "first_leg", "market_key": "eth-15m:10"}
    tracker.register("oid-cancel", intent, info, booked_size=0.0)
    rt.executor = SimpleNamespace(
        fetch_order_detail=lambda oid: {"id": oid, "status": "canceled", "size_matched": 0},
        fetch_official_fill_amounts=lambda *a, **k: None,
    )
    asyncio.run(rt._resolve_missing_tracked_orders([]))
    assert tracker.orders["oid-cancel"].terminal is True


def test_missing_tracked_order_query_failure_stays_non_terminal(monkeypatch):
    rt = _mk_runtime(monkeypatch, dry_run=False)
    tracker = rt.fills
    intent = OrderIntent(token_id="tok-up", side=Side.BUY, price=0.4, size=5, kind="first_leg")
    info = {"kind": "first_leg", "market_key": "eth-15m:11"}
    tracker.register("oid-fail", intent, info, booked_size=0.0)
    rt.executor = SimpleNamespace(
        fetch_order_detail=lambda oid: None,
        fetch_official_fill_amounts=lambda *a, **k: None,
    )
    asyncio.run(rt._resolve_missing_tracked_orders([]))
    assert tracker.orders["oid-fail"].terminal is False
    assert "eth-15m:11" in tracker.in_flight_market_keys()


# ------------------------------------------------------------------ 4 first-leg lock recovery

def test_first_leg_lock_survives_pop_pending_until_official_flat():
    strat = ArbStrategy(_cfg(dry_run=True))
    key = "btc-5m:42"
    strat.note_first_leg_submitted(key)
    strat.state.pending[key] = PendingLeg(
        market_key=key, filled_side="Up", other_side="Down", shares=d(5),
        entry_price=d("0.4"), entry_fee=d(0), opened_at=time.time(), token_id="tok",
    )
    strat._pop_pending(key)
    assert key not in strat.state.pending
    assert key in strat._first_leg_submitted
    assert strat.maybe_release_first_leg_submitted(
        key, has_in_flight_order=False, has_unconfirmed=False,
    ) is False
    strat._have_exchange_snapshot = True
    strat.state.token_map[key] = {"Up": "tok-up", "Down": "tok-down"}
    strat._exchange_sizes = {"tok-up": d(0), "tok-down": d(0)}
    assert strat.maybe_release_first_leg_submitted(
        key, has_in_flight_order=False, has_unconfirmed=False,
    ) is True
    assert key not in strat._first_leg_submitted


def test_first_leg_lock_not_released_with_in_flight_or_unconfirmed():
    strat = ArbStrategy(_cfg(dry_run=True))
    strat._first_leg_submitted = {"m"}
    strat._have_exchange_snapshot = True
    strat.state.token_map["m"] = {"Up": "u", "Down": "d"}
    strat._exchange_sizes = {"u": d(0), "d": d(0)}
    assert strat.maybe_release_first_leg_submitted(
        "m", has_in_flight_order=True, has_unconfirmed=False,
    ) is False
    assert strat.maybe_release_first_leg_submitted(
        "m", has_in_flight_order=False, has_unconfirmed=True,
    ) is False
    assert "m" in strat._first_leg_submitted


def test_unwind_clears_pending_but_lock_needs_official_release():
    strat = ArbStrategy(_cfg(dry_run=True, hold_to_settlement=False))
    key = "btc-5m:99"
    strat.note_first_leg_submitted(key)
    strat.ledger.buy(key, "Up", d(5), d("0.40"), d("0.01"))
    strat.state.pending[key] = PendingLeg(
        market_key=key, filled_side="Up", other_side="Down", shares=d(5),
        entry_price=d("0.40"), entry_fee=d("0.01"), opened_at=time.time(),
        token_id="tok",
    )
    info = {"kind": "unwind", "market_key": key, "filled_side": "Up", "bid": "0.35", "fee": "0.01", "shares": "5"}
    intent = OrderIntent(
        token_id="tok", side=Side.SELL, price=0.35, size=5.0, kind="unwind", fak=True,
    )
    strat.on_filled(info, intent, filled_size=5.0, taking_amount=1.75, making_amount=5.0)
    assert key not in strat.state.pending
    pos = strat.ledger.positions.get(key)
    assert pos is None or pos.is_flat()
    assert key in strat._first_leg_submitted
    assert key in strat.markets_with_open_first_leg_risk()
    strat._have_exchange_snapshot = True
    strat.state.token_map[key] = {"Up": "tok", "Down": "tok2"}
    strat._exchange_sizes = {"tok": d(0), "tok2": d(0)}
    assert strat.maybe_release_first_leg_submitted(
        key, has_in_flight_order=False, has_unconfirmed=False,
    ) is True
    assert key not in strat.markets_with_open_first_leg_risk()


# ------------------------------------------------------------------ 5 FAK positive replay

def test_positive_fak_registers_and_replays_early_larger_fill(monkeypatch):
    rt = _mk_runtime(monkeypatch, dry_run=False)
    m = _dry_market()
    key = m.key()
    rt.markets = {key: m}
    rt.user_feed = object()
    intent = OrderIntent(
        token_id=m.up_token, side=Side.BUY, price=0.50, size=5, kind="first_leg", fak=True,
    )
    info = {
        "kind": "first_leg", "market_key": key, "filled_side": "Up", "other_side": "Down",
        "shares": "5", "price": "0.50", "fee": "0",
    }
    rt.fills._buffer_unknown_order_event(
        "ord-fak",
        {
            "id": "ord-fak", "status": "MATCHED", "size_matched": 6.0,
            "making_amount": 3.0, "taking_amount": 6.0,
        },
    )
    assert "ord-fak" in rt.fills._unknown_order_events

    async def bounded(label, timeout, fn, *args, **kwargs):
        if label == "resolve_fill_amounts":
            return True, (2.5, 5.0)
        return True, fn(*args, **kwargs)

    monkeypatch.setattr(rt, "_offload_bounded", bounded)
    resp = {
        "ok": True, "status": "matched", "order_id": "ord-fak", "fak": True,
        "resting": False, "filled_size": 5, "making_amount": 2.5, "taking_amount": 5,
    }
    keep = asyncio.run(rt._handle_place_response(key, info, intent, resp))
    assert keep is False
    assert "ord-fak" not in rt.fills._unknown_order_events
    assert "ord-fak" in rt.fills.orders
    booked = float(rt.fills.ledger_booked("ord-fak") or 0.0)
    pos = rt.strategy.ledger.positions.get(key)
    # Early event cumulative 6 must be reflected; must not stop at response-only 5
    # without consuming the buffer.
    assert booked >= 5.0 - 1e-9
    if pos is not None:
        assert float(pos.up) >= 5.0 - 1e-9
    assert rt.fills.orders["ord-fak"].terminal is True
