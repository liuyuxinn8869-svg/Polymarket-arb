"""Regression tests for Kimi review of the 0226 ready version (three items), 2026-12-13.

1. A same-size terminal/amount event must not poison the booked-amount base;
   observed amounts and ledger-booked amounts are separate.
2. Terminal evidence from a zero-increment event is persisted (order_done) and
   survives a restart.
3. Explicit zero share field conflicting with a positive share-side amount is
   execution_result_unknown, checked before ordinary zero-fill exits.
"""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

import config as config_mod
import main as main_mod
from arb_strategy import ArbStrategy
from execution import (
    OrderIntent, Side, interpret_execution, is_definite_zero_fill_reason,
)
from test_kimi_0103_followup_20261213_fixes import _rt_bare, _fake_client_response
from test_live_ledger_fixes import _cfg
from execution import LiveExecutor
from state_io import uninstall_async_print


@pytest.fixture(autouse=True)
def _restore_print():
    yield
    uninstall_async_print()


FL = OrderIntent(token_id="tok-fake-up", side=Side.BUY, price=0.5, size=5, kind="first_leg", fak=True)


def _info(key):
    return {"kind": "first_leg", "market_key": key, "filled_side": "Up", "other_side": "Down",
            "shares": "5", "price": "0.50", "fee": "0"}


def _pos_up(rt, key):
    p = rt.strategy.ledger.positions.get(key)
    return float(p.up) if p else 0.0


def _setup(tmp_path, monkeypatch, tag):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    key, oid = f"m-{tag}", f"ord-{tag}"
    info = _info(key)
    rt.fills.register(oid, FL, info, booked_size=0.0)
    rt._mark_order_submitting(key)
    return rt, key, oid


def _lookup(rt, making, taking):
    rt.executor = SimpleNamespace(
        fetch_order_detail=None,
        fetch_official_fill_amounts=lambda o, i: (
            None if making is None else {"making_amount": making, "taking_amount": taking, "filled_size": 4.0}
        ),
    )


def _early(rt, oid):
    rt._book_user_deltas(rt.fills.apply_message(
        {"event_type": "order", "id": oid, "status": "live", "size_matched": "4"}))


def _save_unconfirmed(rt):
    rt._sync_unconfirmed_tracker_snapshot()
    saved = rt.strategy._json_safe_unconfirmed(rt.strategy._unconfirmed_fills_state)
    return json.loads(json.dumps(saved, default=str))


def _restart(tmp_path, saved, name="r2"):
    (tmp_path / name).mkdir(exist_ok=True)
    rt2 = _rt_bare(tmp_path / name, dry_run=False)
    rt2.strategy._unconfirmed_fills_state = saved
    rt2._unconfirmed_fills = rt2._restore_unconfirmed_fills()
    return rt2


# ------------------------------------------------------------------ 1

def test_same_size_canceled_with_amounts_then_lookup_books(tmp_path, monkeypatch):
    rt, key, oid = _setup(tmp_path, monkeypatch, "k1a")
    _lookup(rt, None, None)
    _early(rt, oid)
    assert len(rt._unconfirmed_fills) == 1
    assert rt.fills.ledger_booked(oid) == 0.0
    deltas = rt.fills.apply_message({"event_type": "order", "id": oid, "status": "canceled",
                                     "size_matched": "4", "making_amount": "2", "taking_amount": "4"})
    assert len(deltas) == 1 and deltas[0].incremental_size == 0.0 and deltas[0].terminal
    tracked = rt.fills.orders[oid]
    # Observation must not advance the ledger-booked amount base before booking.
    assert tracked.observed_making == 2.0 and tracked.observed_taking == 4.0
    rt._book_user_deltas(deltas)
    # Amounts carried by the same-size terminal event complete the booking.
    assert rt.fills.ledger_booked(oid) == 4.0
    assert _pos_up(rt, key) == 4.0
    assert rt._unconfirmed_fills == []
    assert tracked.booked_making == 2.0 and tracked.booked_taking == 4.0
    assert tracked.terminal is True
    assert key not in rt._in_flight_market_keys_now()
    _lookup(rt, 2.0, 4.0)
    cash = rt.strategy.ledger.cash
    for _ in range(3):
        rt._retry_unconfirmed_fills()
    assert rt.strategy.ledger.cash == cash
    assert _pos_up(rt, key) == 4.0


def test_same_size_amount_event_not_booked_keeps_base_and_lookup_books(tmp_path, monkeypatch):
    """Terminal event carries amounts, but booking cannot happen yet (on_filled fails)."""
    rt, key, oid = _setup(tmp_path, monkeypatch, "k1b")
    _lookup(rt, None, None)
    _early(rt, oid)
    real = rt.strategy.on_filled

    def boom(*a, **k):
        raise ValueError("simulated booking failure")

    rt.strategy.on_filled = boom
    deltas = rt.fills.apply_message({"event_type": "order", "id": oid, "status": "canceled",
                                     "size_matched": "4", "making_amount": "2", "taking_amount": "4"})
    rt._book_user_deltas(deltas)
    tracked = rt.fills.orders[oid]
    assert rt.fills.ledger_booked(oid) == 0.0
    assert len(rt._unconfirmed_fills) == 1
    assert tracked.booked_making is None and tracked.booked_taking is None
    assert rt._unconfirmed_fills[0].get("order_done") is True
    rt.strategy.on_filled = real
    _lookup(rt, 2.0, 4.0)
    rt._retry_unconfirmed_fills()
    assert rt.fills.ledger_booked(oid) == 4.0
    assert _pos_up(rt, key) == 4.0
    assert rt._unconfirmed_fills == []
    assert tracked.terminal is True
    assert key not in rt._in_flight_market_keys_now()


def test_amounts_stay_missing_then_lookup_books_once(tmp_path, monkeypatch):
    rt, key, oid = _setup(tmp_path, monkeypatch, "k1c")
    _lookup(rt, None, None)
    _early(rt, oid)
    rt._book_user_deltas(rt.fills.apply_message(
        {"event_type": "order", "id": oid, "status": "canceled", "size_matched": "4"}))
    assert len(rt._unconfirmed_fills) == 1
    assert rt.fills.ledger_booked(oid) == 0.0
    _lookup(rt, 2.0, 4.0)
    rt._retry_unconfirmed_fills()
    rt._retry_unconfirmed_fills()
    assert rt.fills.ledger_booked(oid) == 4.0
    assert _pos_up(rt, key) == 4.0
    assert rt._unconfirmed_fills == []
    assert float(rt.strategy.ledger.cash) == pytest.approx(998.0)
    assert rt.fills.orders[oid].terminal is True
    assert key not in rt._in_flight_market_keys_now()


def test_same_size_nonterminal_amount_event_books_but_does_not_terminalise(tmp_path, monkeypatch):
    rt, key, oid = _setup(tmp_path, monkeypatch, "k1d")
    _lookup(rt, None, None)
    _early(rt, oid)
    rt._book_user_deltas(rt.fills.apply_message(
        {"event_type": "order", "id": oid, "status": "live", "size_matched": "4",
         "making_amount": "2", "taking_amount": "4"}))
    assert rt.fills.ledger_booked(oid) == 4.0
    assert rt._unconfirmed_fills == []
    assert rt.fills.orders[oid].terminal is False


# ------------------------------------------------------------------ 2

def test_zero_increment_terminal_persisted_restart_then_lookup_books(tmp_path, monkeypatch):
    rt, key, oid = _setup(tmp_path, monkeypatch, "k2a")
    _lookup(rt, None, None)
    _early(rt, oid)
    assert not rt._unconfirmed_fills[0].get("order_done")
    rt._book_user_deltas(rt.fills.apply_message(
        {"event_type": "order", "id": oid, "status": "canceled", "size_matched": "4"}))
    assert rt._unconfirmed_fills[0].get("order_done") is True
    saved = _save_unconfirmed(rt)
    assert saved[0]["order_done"] is True
    rt2 = _restart(tmp_path, saved)
    assert rt2.fills.orders[oid].final_done is True
    _lookup(rt2, 2.0, 4.0)
    rt2._retry_unconfirmed_fills()
    assert rt2.fills.ledger_booked(oid) == 4.0
    assert _pos_up(rt2, key) == 4.0
    assert rt2._unconfirmed_fills == []
    assert rt2.fills.orders[oid].terminal is True
    assert key not in rt2._in_flight_market_keys_now()
    assert key not in rt2.fills.in_flight_market_keys()


def test_zero_increment_terminal_with_amounts_booking_fails_restart_observed_books(tmp_path, monkeypatch):
    """Combined: terminal event carries amounts, booking fails, restart, lookup unavailable."""
    rt, key, oid = _setup(tmp_path, monkeypatch, "k2b")
    _lookup(rt, None, None)
    _early(rt, oid)

    def boom(*a, **k):
        raise ValueError("simulated booking failure")

    rt.strategy.on_filled = boom
    rt._book_user_deltas(rt.fills.apply_message(
        {"event_type": "order", "id": oid, "status": "canceled", "size_matched": "4",
         "making_amount": "2", "taking_amount": "4"}))
    assert len(rt._unconfirmed_fills) == 1
    assert rt._unconfirmed_fills[0].get("order_done") is True
    saved = _save_unconfirmed(rt)
    assert saved[0]["tracker"]["observed_making"] == 2.0
    assert saved[0]["tracker"]["booked_making"] is None
    rt2 = _restart(tmp_path, saved)
    _lookup(rt2, None, None)
    rt2._retry_unconfirmed_fills()
    assert rt2.fills.ledger_booked(oid) == 4.0
    assert _pos_up(rt2, key) == 4.0
    assert rt2._unconfirmed_fills == []
    assert rt2.fills.orders[oid].terminal is True
    assert key not in rt2._in_flight_market_keys_now()


def test_zero_increment_terminal_with_amounts_booked_then_restart_state(tmp_path, monkeypatch):
    """Combined: terminal event with amounts books before restart; saved state keeps booking."""
    rt, key, oid = _setup(tmp_path, monkeypatch, "k2c")
    _lookup(rt, None, None)
    _early(rt, oid)
    rt._book_user_deltas(rt.fills.apply_message(
        {"event_type": "order", "id": oid, "status": "canceled", "size_matched": "4",
         "making_amount": "2", "taking_amount": "4"}))
    assert rt.fills.ledger_booked(oid) == 4.0
    assert rt.fills.orders[oid].terminal is True
    assert key not in rt._in_flight_market_keys_now()
    rt._sync_unconfirmed_tracker_snapshot()
    rt.strategy.save_state()
    state_path = tmp_path / "a.json"
    loaded = ArbStrategy.load(_cfg(dry_run=False, starting_cash=1000, hold_to_settlement=False),
                              path=str(state_path))
    assert float(loaded.ledger.positions[key].up) == 4.0
    assert float(loaded.ledger.cash) == pytest.approx(998.0)
    assert not list(getattr(loaded, "_unconfirmed_fills_state", []) or [])


def test_early_partial_without_final_evidence_not_terminal_after_restart(tmp_path, monkeypatch):
    rt, key, oid = _setup(tmp_path, monkeypatch, "k2d")
    _lookup(rt, None, None)
    _early(rt, oid)
    # same-size non-terminal event without amounts changes nothing
    rt._book_user_deltas(rt.fills.apply_message(
        {"event_type": "order", "id": oid, "status": "live", "size_matched": "4"}))
    assert len(rt._unconfirmed_fills) == 1
    assert not rt._unconfirmed_fills[0].get("order_done")
    saved = _save_unconfirmed(rt)
    rt2 = _restart(tmp_path, saved)
    _lookup(rt2, 2.0, 4.0)
    rt2._retry_unconfirmed_fills()
    assert rt2.fills.ledger_booked(oid) == 4.0
    assert _pos_up(rt2, key) == 4.0
    assert rt2._unconfirmed_fills == []
    assert rt2.fills.orders[oid].terminal is False


# ------------------------------------------------------------------ 3

BUY = OrderIntent(token_id="tok-fake-up", side=Side.BUY, price=0.5, size=5, kind="second_leg", fak=True, max_price=0.5)
SELL = OrderIntent(token_id="tok-fake-up", side=Side.SELL, price=0.35, size=5, kind="unwind", fak=True, min_price=0.35)


def _place(payload, intent):
    ex = LiveExecutor.__new__(LiveExecutor)
    ex.client = _fake_client_response(payload)
    ex._market_meta = lambda tid: None
    return LiveExecutor._place_fak(ex, intent, intent.price, intent.size)


CONFLICTS = [
    (BUY, {"ok": True, "filled_size": 0, "taking_amount": 4, "making_amount": 0}),
    (SELL, {"ok": True, "filled_size": 0, "making_amount": 4, "taking_amount": 0}),
    (BUY, {"ok": True, "status": "canceled", "filled_size": 0, "taking_amount": 4}),
    (SELL, {"ok": True, "status": "canceled", "filled_size": 0, "making_amount": 4}),
    (BUY, {"ok": True, "filled_size": 0, "size_matched": 4}),
    (BUY, {"ok": False, "error": "no orders found to match", "filled_size": 0, "taking_amount": 4}),
    (BUY, {"ok": True, "filled_size": 4, "taking_amount": 0}),
]


@pytest.mark.parametrize("intent,payload", CONFLICTS)
def test_share_side_conflict_is_unknown(intent, payload):
    data = _place(payload, intent)
    fill = interpret_execution(data, intent)
    assert fill.filled is False
    assert "execution_result_unknown" in fill.reason
    assert not is_definite_zero_fill_reason(fill.reason)


DEFINITE_ZERO = [
    (BUY, {"ok": True, "taking_amount": 0}),
    (BUY, {"ok": True, "filled_size": 0, "taking_amount": 0, "making_amount": 0}),
    (SELL, {"ok": True, "filled_size": 0, "making_amount": 0, "taking_amount": 0}),
    (BUY, {"ok": True, "status": "canceled", "filled_size": 0}),
    (BUY, {"ok": True, "status": "unfilled", "filled_size": 0}),
]


@pytest.mark.parametrize("intent,payload", DEFINITE_ZERO)
def test_definite_zero_still_ordinary(intent, payload):
    fill = interpret_execution(_place(payload, intent), intent)
    assert fill.filled is False
    assert is_definite_zero_fill_reason(fill.reason)


PREVIOUS_CONTRA = [
    (BUY, {"ok": True, "taking_amount": 0, "making_amount": 2.5}),
    (BUY, {"ok": True, "status": "matched", "taking_amount": 0, "making_amount": 0}),
    (SELL, {"ok": True, "making_amount": 0, "taking_amount": 1.75}),
]


@pytest.mark.parametrize("intent,payload", PREVIOUS_CONTRA)
def test_previous_contradictions_stay_unknown(intent, payload):
    fill = interpret_execution(_place(payload, intent), intent)
    assert "execution_result_unknown" in fill.reason


async def _handle(tmp_path, intent, info, payload, tag):
    (tmp_path / tag).mkdir(exist_ok=True)
    rt = _rt_bare(tmp_path / tag, dry_run=False)
    key = f"m-{tag}"
    info = dict(info, market_key=key)
    rt._mark_order_submitting(key)
    await rt._handle_place_response(key, info, intent, _place(payload, intent))
    retry_after = getattr(rt.strategy, "_exec_retry_after", {}) or {}
    return key in rt._unknown_submission_keys(), key in retry_after


def test_conflict_responses_keep_lock_through_place_response(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    sinfo = {"kind": "second_leg", "other_side": "Down", "shares": "5", "price": "0.5", "fee": "0"}
    uinfo = {"kind": "unwind", "filled_side": "Up", "other_side": "Down", "bid": "0.35", "fee": "0",
             "price": "0.35", "shares": "5"}
    cases = [
        (BUY, sinfo, {"ok": True, "filled_size": 0, "taking_amount": 4, "making_amount": 0}, "b"),
        (SELL, uinfo, {"ok": True, "filled_size": 0, "making_amount": 4, "taking_amount": 0}, "s"),
        (BUY, sinfo, {"ok": True, "status": "canceled", "filled_size": 0, "taking_amount": 4}, "c"),
    ]
    for intent, info, payload, tag in cases:
        unknown, ordinary = asyncio.run(_handle(tmp_path, intent, info, payload, tag))
        assert unknown is True, tag
        assert ordinary is False, tag
    unknown, ordinary = asyncio.run(_handle(tmp_path, BUY, sinfo, {"ok": True, "taking_amount": 0}, "z"))
    assert unknown is False
    assert ordinary is True
