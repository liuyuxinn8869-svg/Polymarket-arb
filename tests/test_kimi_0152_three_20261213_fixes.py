"""Regression tests for Kimi review of the 0152 ready version (three items), 2026-12-13.

1. Completed info must be the info actually booked (user deltas and unconfirmed retry).
2. FAK final partial fill with delayed official amounts must terminalise and release.
3. Contradictory zero-fill responses are result-unknown, not ordinary rejects.
"""
from __future__ import annotations

import asyncio
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import config as config_mod
import main as main_mod
from arb_strategy import PendingLeg
from execution import (
    LiveExecutor, OrderIntent, Side, interpret_execution, is_definite_zero_fill_reason,
)
from user_ws import UserFillDelta
from polymarket_arb_paper.fees import d
from test_kimi_0103_followup_20261213_fixes import _rt_bare
from state_io import uninstall_async_print


@pytest.fixture(autouse=True)
def _restore_print():
    yield
    uninstall_async_print()


def _pos_up(rt, key):
    p = rt.strategy.ledger.positions.get(key)
    return float(p.up) if p else 0.0


def _pending_unwind(rt, key):
    rt.strategy.ledger.buy(key, "Up", d("5"), d("0.40"), d("0"))
    rt.strategy.state.pending[key] = PendingLeg(
        market_key=key, filled_side="Up", other_side="Down",
        shares=d("5"), entry_price=d("0.40"), entry_fee=d("0"),
        opened_at=time.time(), token_id="tok-fake-up",
    )


UW_INTENT = OrderIntent(token_id="tok-fake-up", side=Side.SELL, price=0.35, size=5, fak=True, kind="unwind")
FL_INTENT = OrderIntent(token_id="tok-fake-up", side=Side.BUY, price=0.5, size=5, kind="first_leg", fak=True)


# ------------------------------------------------------------------ 1 info completion

def test_user_delta_books_with_completed_info(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    key, oid = "m-info-delta", "ord-info-delta"
    _pending_unwind(rt, key)
    rt.fills.register(oid, UW_INTENT, {"kind": "unwind", "market_key": key}, booked_size=0.0)
    delta = UserFillDelta(
        order_id=oid, incremental_size=5.0, cumulative_size=5.0, terminal=True, rejected=False,
        reason="user matched", intent=UW_INTENT, info=rt.fills.orders[oid].info,
        making_amount=5.0, taking_amount=1.75,
    )
    rt._book_user_deltas([delta])  # must not raise KeyError('shares')
    assert float(rt.fills.ledger_booked(oid)) == pytest.approx(5.0)
    assert _pos_up(rt, key) == pytest.approx(0.0)
    assert "shares" in rt.fills.orders[oid].info
    assert "bid" in rt.fills.orders[oid].info


def test_unconfirmed_retry_books_with_completed_info(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    key, oid = "m-info-unc", "ord-info-unc"
    _pending_unwind(rt, key)
    rt.fills.register(oid, UW_INTENT, {"kind": "unwind", "market_key": key}, booked_size=0.0)
    delta = UserFillDelta(
        order_id=oid, incremental_size=5.0, cumulative_size=5.0, terminal=True, rejected=False,
        reason="user matched", intent=UW_INTENT, info=rt.fills.orders[oid].info,
        making_amount=None, taking_amount=None,
    )
    rt._book_user_deltas([delta])
    assert len(rt._unconfirmed_fills) == 1
    monkeypatch.setattr(main_mod, "resolve_fill_amounts", lambda *a, **k: (5.0, 1.75))
    rt._retry_unconfirmed_fills()  # must not raise KeyError
    assert float(rt.fills.ledger_booked(oid)) == pytest.approx(5.0)
    assert _pos_up(rt, key) == pytest.approx(0.0)
    assert rt._unconfirmed_fills == []
    assert key not in rt._in_flight_market_keys_now()


def _legacy_unwind_unknown(tmp_path, key, oid, detail):
    rt = _rt_bare(tmp_path, dry_run=False)
    rt.strategy.ledger.buy(key, "Up", d("5"), d("0.40"), d("0"))
    rt.strategy._unknown_submissions_state[key] = {
        "reason": "execution_result_unknown: timeout", "ts": time.time(),
        "order_id": oid, "kind": "unwind",
    }
    rt._restore_unknown_submissions_from_strategy()
    rt.executor = SimpleNamespace(fetch_order_detail=lambda o: detail, fetch_official_fill_amounts=None)
    return rt


@pytest.mark.parametrize("with_amounts", [False, True])
def test_legacy_unknown_incomplete_then_unconfirmed_then_mapping(tmp_path, monkeypatch, with_amounts):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    key, oid = "m-legacy-inc", "ord-legacy-inc"
    detail = {"id": oid, "status": "matched", "size_matched": "5", "asset_id": "tok-fake-up",
              "side": "SELL", "price": "0.35", "original_size": "5"}
    if with_amounts:
        detail.update({"making_amount": "5", "taking_amount": "1.75"})
    rt = _legacy_unwind_unknown(tmp_path, key, oid, detail)
    asyncio.run(rt._recover_unknown_submissions_after_snapshot([]))  # no exception
    assert len(rt._unconfirmed_fills) == 1
    assert float(rt.fills.ledger_booked(oid) or 0) == 0.0
    # Still not completable: retry keeps unconfirmed and lock, no exception.
    monkeypatch.setattr(main_mod, "resolve_fill_amounts", lambda *a, **k: (5.0, 1.75))
    rt._retry_unconfirmed_fills()
    assert len(rt._unconfirmed_fills) == 1
    assert key in rt._in_flight_market_keys_now()
    assert _pos_up(rt, key) == pytest.approx(5.0)
    # Mapping becomes available later -> booking completes.
    rt.strategy.state.pending[key] = PendingLeg(
        market_key=key, filled_side="Up", other_side="Down",
        shares=d("5"), entry_price=d("0.40"), entry_fee=d("0"),
        opened_at=time.time(), token_id="tok-fake-up",
    )
    rt._retry_unconfirmed_fills()
    assert rt._unconfirmed_fills == []
    assert float(rt.fills.ledger_booked(oid)) == pytest.approx(5.0)
    assert _pos_up(rt, key) == pytest.approx(0.0)
    assert key not in rt._in_flight_market_keys_now()


# ------------------------------------------------------------------ 2 FAK final partial

def _bounded(box):
    async def bounded(label, timeout, fn, *args, **kwargs):
        if label == "resolve_fill_amounts":
            return True, box["v"]
        return True, fn(*args, **kwargs)
    return bounded


def test_early_partial_4_of_5_not_terminal(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    key, oid = "m-early", "ord-early"
    info = {"kind": "first_leg", "market_key": key, "filled_side": "Up", "other_side": "Down",
            "shares": "5", "price": "0.50", "fee": "0"}
    rt.fills.register(oid, FL_INTENT, info, booked_size=0.0)
    rt._book_user_deltas([UserFillDelta(
        order_id=oid, incremental_size=4.0, cumulative_size=4.0, terminal=False, rejected=False,
        reason="user early", intent=FL_INTENT, info=info, making_amount=2.0, taking_amount=4.0,
    )])
    assert rt.fills.orders[oid].terminal is False
    assert key in rt.fills.in_flight_market_keys()


def test_early_partial_deferred_then_final_place_response_done(tmp_path, monkeypatch):
    """Early user partial 4/5 with missing amounts -> unconfirmed; FAK place response
    final 4 with missing amounts merges; later amounts book -> terminal."""
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    key, oid = "m-early-def", "ord-early-def"
    info = {"kind": "first_leg", "market_key": key, "filled_side": "Up", "other_side": "Down",
            "shares": "5", "price": "0.50", "fee": "0"}
    rt.fills.register(oid, FL_INTENT, info, booked_size=0.0)
    rt._book_user_deltas([UserFillDelta(
        order_id=oid, incremental_size=4.0, cumulative_size=4.0, terminal=False, rejected=False,
        reason="user early", intent=FL_INTENT, info=info, making_amount=None, taking_amount=None,
    )])
    assert len(rt._unconfirmed_fills) == 1
    assert not rt._unconfirmed_fills[0].get("order_done")
    box = {"v": (None, None)}
    rt._offload_bounded = _bounded(box)
    resp = {"ok": True, "status": "matched", "order_id": oid, "fak": True, "resting": False,
            "filled_size": 4, "taking_amount": 4}
    asyncio.run(rt._handle_place_response(key, info, FL_INTENT, resp))
    assert rt._unconfirmed_fills[0].get("order_done") is True
    monkeypatch.setattr(main_mod, "resolve_fill_amounts", lambda *a, **k: (2.0, 4.0))
    rt._retry_unconfirmed_fills()
    assert float(rt.fills.ledger_booked(oid)) == pytest.approx(4.0)
    assert rt.fills.orders[oid].terminal is True
    assert key not in rt._in_flight_market_keys_now()


def test_fak_first_leg_final_partial_delayed_amounts_terminal(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    key, oid = "m-fak-final", "ord-fak-final"
    info = {"kind": "first_leg", "market_key": key, "filled_side": "Up", "other_side": "Down",
            "shares": "5", "price": "0.50", "fee": "0"}
    box = {"v": (None, None)}
    rt._offload_bounded = _bounded(box)
    rt._mark_order_submitting(key)
    resp = {"ok": True, "status": "matched", "order_id": oid, "fak": True, "resting": False,
            "filled_size": 4, "taking_amount": 4}
    asyncio.run(rt._handle_place_response(key, info, FL_INTENT, resp))
    assert len(rt._unconfirmed_fills) == 1
    assert rt.fills.orders[oid].terminal is False
    monkeypatch.setattr(main_mod, "resolve_fill_amounts", lambda *a, **k: (2.0, 4.0))
    rt._retry_unconfirmed_fills()
    t = rt.fills.orders[oid]
    assert float(rt.fills.ledger_booked(oid)) == pytest.approx(4.0)
    assert rt._unconfirmed_fills == []
    assert t.terminal is True
    assert key not in rt.fills.in_flight_market_keys()
    assert key not in rt._submitting_set()
    assert key not in rt._in_flight_market_keys_now()
    assert _pos_up(rt, key) == pytest.approx(4.0)


def test_unwind_final_partial_delayed_amounts_allows_next_unwind(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    key, oid = "m-uw-final", "ord-uw-final"
    _pending_unwind(rt, key)
    uinfo = {"kind": "unwind", "market_key": key, "filled_side": "Up", "other_side": "Down",
             "bid": "0.35", "fee": "0", "price": "0.35", "shares": "5"}
    box = {"v": (None, None)}
    rt._offload_bounded = _bounded(box)
    rt._mark_order_submitting(key)
    resp = {"ok": True, "status": "matched", "order_id": oid, "fak": True, "resting": False,
            "filled_size": 4, "making_amount": 4}
    asyncio.run(rt._handle_place_response(key, uinfo, UW_INTENT, resp))
    monkeypatch.setattr(main_mod, "resolve_fill_amounts", lambda *a, **k: (4.0, 1.4))
    rt._retry_unconfirmed_fills()
    assert float(rt.fills.ledger_booked(oid)) == pytest.approx(4.0)
    assert rt.fills.orders[oid].terminal is True
    assert _pos_up(rt, key) == pytest.approx(1.0)
    assert float(rt.strategy.state.pending[key].shares) == pytest.approx(1.0)
    assert key not in rt._in_flight_market_keys_now()
    assert rt._claim_order_submitting(key) is True
    # Re-registering the finished partial FAK must not reopen it.
    rt.fills.register(oid, UW_INTENT, uinfo, booked_size=0.0)
    assert rt.fills.orders[oid].terminal is True


def test_fak_final_partial_amounts_in_response_still_terminal(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    key, oid = "m-fak-direct", "ord-fak-direct"
    info = {"kind": "first_leg", "market_key": key, "filled_side": "Up", "other_side": "Down",
            "shares": "5", "price": "0.50", "fee": "0"}
    rt._offload_bounded = _bounded({"v": (2.0, 4.0)})
    rt._mark_order_submitting(key)
    resp = {"ok": True, "status": "matched", "order_id": oid, "fak": True, "resting": False,
            "filled_size": 4, "taking_amount": 4, "making_amount": 2.0}
    asyncio.run(rt._handle_place_response(key, info, FL_INTENT, resp))
    rt._clear_order_submitting(key)
    assert rt.fills.orders[oid].terminal is True
    assert key not in rt._in_flight_market_keys_now()


def test_final_done_survives_restart_restore(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    key, oid = "m-restart", "ord-restart"
    info = {"kind": "first_leg", "market_key": key, "filled_side": "Up", "other_side": "Down",
            "shares": "5", "price": "0.50", "fee": "0"}
    rt._defer_unconfirmed_fill(info, FL_INTENT, 4.0, order_id=oid, size_is_cumulative=True,
                               order_done=True, done_source="place_response_fak_done")
    saved = [dict(x) for x in rt._unconfirmed_fills]
    assert saved[0]["order_done"] is True
    rt2 = _rt_bare(tmp_path / "r2", dry_run=False)
    (tmp_path / "r2").mkdir(exist_ok=True)
    rt2 = _rt_bare(tmp_path / "r2", dry_run=False)
    rt2.strategy._unconfirmed_fills_state = saved
    rt2._unconfirmed_fills = rt2._restore_unconfirmed_fills()
    assert rt2.fills.orders[oid].final_done is True
    monkeypatch.setattr(main_mod, "resolve_fill_amounts", lambda *a, **k: (2.0, 4.0))
    rt2._retry_unconfirmed_fills()
    assert rt2.fills.orders[oid].terminal is True
    assert key not in rt2._in_flight_market_keys_now()


# ------------------------------------------------------------------ 3 contradictory zero fill

def _place(payload, intent):
    ex = LiveExecutor.__new__(LiveExecutor)
    client = MagicMock()
    resp = MagicMock()
    resp.model_dump = lambda: dict(payload)
    client.place_market_order = MagicMock(return_value=resp)
    ex.client = client
    ex._market_meta = lambda tid: None
    return LiveExecutor._place_fak(ex, intent, intent.price, intent.size)


BUY = OrderIntent(token_id="tok-fake-up", side=Side.BUY, price=0.5, size=5, kind="second_leg", fak=True, max_price=0.5)
SELL = OrderIntent(token_id="tok-fake-up", side=Side.SELL, price=0.35, size=5, kind="unwind", fak=True, min_price=0.35)

CONTRA = [
    (BUY, {"ok": True, "taking_amount": 0, "making_amount": 2.5}),
    (BUY, {"ok": True, "status": "matched", "taking_amount": 0, "making_amount": 0}),
    (SELL, {"ok": True, "making_amount": 0, "taking_amount": 1.75}),
    (SELL, {"ok": True, "status": "matched", "making_amount": 0}),
]
DEFINITE = [
    (BUY, {"ok": True, "taking_amount": 0}),
    (BUY, {"ok": True, "taking_amount": 0, "making_amount": 0}),
    (BUY, {"ok": True, "status": "unfilled"}),
    (SELL, {"ok": True, "making_amount": 0}),
]


@pytest.mark.parametrize("intent,payload", CONTRA)
def test_contradictory_zero_is_unknown(intent, payload):
    data = _place(payload, intent)
    fill = interpret_execution(data, intent)
    assert fill.filled is False
    assert str(fill.reason).startswith("execution_result_unknown")
    assert is_definite_zero_fill_reason(fill.reason) is False


@pytest.mark.parametrize("intent,payload", DEFINITE)
def test_consistent_zero_still_definite(intent, payload):
    data = _place(payload, intent)
    fill = interpret_execution(data, intent)
    assert fill.filled is False
    assert is_definite_zero_fill_reason(fill.reason) is True


def test_missing_fields_ack_still_unknown():
    data = _place({"ok": True}, BUY)
    fill = interpret_execution(data, BUY)
    assert str(fill.reason).startswith("execution_result_unknown")


@pytest.mark.parametrize("intent,payload", CONTRA)
def test_contradictory_zero_handle_place_enters_unknown(tmp_path, monkeypatch, intent, payload):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    key = "m-contra"
    if intent.side == Side.SELL:
        info = {"kind": "unwind", "market_key": key, "filled_side": "Up", "other_side": "Down",
                "bid": "0.35", "fee": "0", "price": "0.35", "shares": "5"}
    else:
        info = {"kind": "second_leg", "market_key": key, "other_side": "Down",
                "shares": "5", "price": "0.5", "fee": "0"}
    resp = _place(payload, intent)
    rt._mark_order_submitting(key)
    keep = asyncio.run(rt._handle_place_response(key, info, intent, resp))
    assert keep is True
    assert key in rt._unknown_submission_keys()
    assert key not in (rt.strategy._exec_retry_after or {})


def test_consistent_zero_handle_place_ordinary_reject(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    key = "m-zero"
    info = {"kind": "second_leg", "market_key": key, "other_side": "Down",
            "shares": "5", "price": "0.5", "fee": "0"}
    resp = _place({"ok": True, "taking_amount": 0}, BUY)
    rt._mark_order_submitting(key)
    keep = asyncio.run(rt._handle_place_response(key, info, BUY, resp))
    assert keep is False
    assert key not in rt._unknown_submission_keys()
    assert key in (rt.strategy._exec_retry_after or {})
