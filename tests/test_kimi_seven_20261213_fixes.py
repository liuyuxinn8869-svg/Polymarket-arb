"""Regression tests for Kimi seven-item review fixes 1-6 (2026-12-13).

1. Restart unknown with intent restored; open-snapshot second_leg must register track.
2. Ambiguous ACK / HTTP 500 -> unknown, no ordinary 2s reject cooldown.
3. Unwind early-4 / final-5: incremental making/taking, no cannot-sell crash.
4. matched without size: must not terminalise or clear unknown.
5. unknown oid not in open snapshot: must fetch order detail.
6. canceled unknown: clear unknown AND submitting together.
"""
from __future__ import annotations

import asyncio
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

import config as config_mod
from main import Runtime
from arb_strategy import ArbStrategy, PendingLeg
from execution import (
    OrderIntent, Side, interpret_execution, is_execution_unknown,
    order_intent_from_jsonable, order_intent_to_jsonable,
    unknown_execution_response, is_definite_client_reject,
)
from user_ws import LiveFillTracker
from polymarket_arb_paper.fees import d
from test_live_ledger_fixes import _cfg
from state_io import uninstall_async_print


@pytest.fixture(autouse=True)
def _restore_print():
    yield
    uninstall_async_print()


def _rt_bare(tmp: Path):
    rt = Runtime.__new__(Runtime)
    rt.fills = LiveFillTracker()
    rt._unconfirmed_fills = []
    rt.__dict__["_submitting_keys"] = set()
    rt.__dict__["_unknown_order_submissions"] = {}
    rt.persister = SimpleNamespace(mark_critical=lambda: None)
    rt.reject_guard = SimpleNamespace(
        remember=lambda *a, **k: None,
        allow=lambda *a, **k: (True, ""),
        should_log_skip=lambda *a, **k: False,
    )
    rt.risk = SimpleNamespace(record=lambda *a, **k: None, reconcile=lambda *a, **k: None)
    rt.strategy = ArbStrategy(_cfg(dry_run=True, starting_cash=1000), state_path=str(tmp / "a.json"))
    rt.user_feed = None
    rt.executor = SimpleNamespace(fetch_order_detail=None, fetch_official_fill_amounts=None)
    return rt


# ------------------------------------------------------------------ 1 restart intent + track

def test_unknown_persist_restores_full_intent(tmp_path):
    strat = ArbStrategy(_cfg(dry_run=True, starting_cash=1000), state_path=str(tmp_path / "a.json"))
    intent = OrderIntent(token_id="tok-up", side=Side.BUY, price=0.4, size=5, kind="second_leg", fak=True)
    info = {"kind": "second_leg", "market_key": "m-restart", "shares": "5", "price": "0.4", "fee": "0"}
    strat.note_unknown_submission("m-restart", {
        "reason": "execution_result_unknown: timeout",
        "ts": time.time(),
        "order_id": "ord-restart-1",
        "info": info,
        "intent": intent,
    })
    row = strat._unknown_submissions_state["m-restart"]
    assert row.get("intent") is not None
    assert row["intent"]["token_id"] == "tok-up"
    assert row["intent"]["kind"] == "second_leg"
    assert row["intent"]["fak"] is True
    assert row["info"]["kind"] == "second_leg"

    rt = _rt_bare(tmp_path)
    rt.strategy = strat
    rt._restore_unknown_submissions_from_strategy()
    item = rt._unknown_submissions()["m-restart"]
    assert item["intent"] is not None
    assert item["intent"].token_id == "tok-up"
    assert item["intent"].kind == "second_leg"


def test_restart_unknown_second_leg_in_open_snapshot_registers_track(tmp_path):
    strat = ArbStrategy(_cfg(dry_run=True, starting_cash=1000), state_path=str(tmp_path / "a.json"))
    intent = OrderIntent(token_id="tok-up", side=Side.BUY, price=0.4, size=5, kind="second_leg", fak=True)
    info = {"kind": "second_leg", "market_key": "m-restart", "shares": "5", "price": "0.4", "fee": "0"}
    strat.note_unknown_submission("m-restart", {
        "reason": "execution_result_unknown: timeout",
        "ts": time.time(),
        "order_id": "ord-restart-1",
        "info": info,
        "intent": intent,
    })
    rt = _rt_bare(tmp_path)
    rt.strategy = strat
    rt._restore_unknown_submissions_from_strategy()
    assert "m-restart" in rt._in_flight_market_keys_now()

    snapshot = [{
        "id": "ord-restart-1", "status": "live", "size_matched": "0",
        "original_size": "5", "asset_id": "tok-up", "side": "BUY", "price": "0.4",
    }]
    asyncio.run(rt._recover_unknown_submissions_after_snapshot(snapshot))

    assert "ord-restart-1" in rt.fills.orders
    assert rt.fills.orders["ord-restart-1"].intent is not None
    # Protection transferred to fills tracking (in_flight via fills).
    assert "m-restart" in rt.fills.in_flight_market_keys() or "m-restart" in rt._in_flight_market_keys_now()
    assert list(rt.fills.orders.keys()) == ["ord-restart-1"]


def test_old_persisted_unknown_without_intent_stays_locked(tmp_path):
    """Legacy rows that only stored kind/order_id must not unlock on recover."""
    strat = ArbStrategy(_cfg(dry_run=True, starting_cash=1000), state_path=str(tmp_path / "a.json"))
    # Simulate old persistence format (no intent, no info).
    strat._unknown_submissions_state["m-old"] = {
        "reason": "execution_result_unknown: timeout",
        "ts": time.time(),
        "order_id": "ord-old",
        "kind": "second_leg",
    }
    rt = _rt_bare(tmp_path)
    rt.strategy = strat
    rt._restore_unknown_submissions_from_strategy()
    assert rt._unknown_submissions()["m-old"]["intent"] is None
    # Snapshot has the order but no enough fields to rebuild AND we strip asset —
    # use empty asset so rebuild fails.
    snapshot = [{"id": "ord-old", "status": "live", "size_matched": "0"}]
    asyncio.run(rt._recover_unknown_submissions_after_snapshot(snapshot))
    assert "m-old" in rt._unknown_submissions()
    assert "m-old" in rt._submitting_set()
    assert "ord-old" not in rt.fills.orders
    assert "m-old" in rt._in_flight_market_keys_now()


# ------------------------------------------------------------------ 2 ambiguous ACK / HTTP 500

def test_ambiguous_ack_is_execution_unknown():
    intent = OrderIntent(token_id="t", side=Side.BUY, price=0.4, size=5, kind="second_leg", fak=True)
    fill = interpret_execution({"ok": True, "fak": True}, intent)
    assert fill.filled is False
    assert str(fill.reason).startswith("execution_result_unknown")


def test_http_500_place_result_is_unknown():
    resp = unknown_execution_response("500 Server Error: Internal Server Error")
    assert is_execution_unknown(resp)
    intent = OrderIntent(token_id="t", side=Side.BUY, price=0.4, size=5, kind="second_leg", fak=True)
    # Simulate LiveExecutor exception path: non-client-reject -> unknown
    assert is_definite_client_reject("500 Server Error: Internal Server Error") is False
    fill = interpret_execution(
        {"ok": False, "code": "EXEC_ERROR", "message": "500 Server Error: Internal Server Error"},
        intent,
    )
    assert str(fill.reason).startswith("execution_result_unknown")


def test_ambiguous_ack_second_leg_enters_unknown_not_cooldown(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path)
    key = "m-ack"
    intent = OrderIntent(token_id="t", side=Side.BUY, price=0.4, size=5, kind="second_leg", fak=True)
    info = {"kind": "second_leg", "market_key": key, "shares": "5", "price": "0.4", "fee": "0"}
    rt._mark_order_submitting(key)
    keep = asyncio.run(rt._handle_place_response(key, info, intent, {"ok": True, "fak": True}))
    assert keep is True
    assert key in rt._unknown_submission_keys()
    assert key not in (rt.strategy._exec_retry_after or {})


def test_http500_second_leg_enters_unknown_not_rejected(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path)
    key = "m-500"
    intent = OrderIntent(token_id="t", side=Side.BUY, price=0.4, size=5, kind="second_leg", fak=True)
    info = {"kind": "second_leg", "market_key": key, "shares": "5", "price": "0.4", "fee": "0"}
    rt._mark_order_submitting(key)
    resp = {"ok": False, "code": "EXEC_ERROR", "message": "500 Server Error: Internal Server Error"}
    keep = asyncio.run(rt._handle_place_response(key, info, intent, resp))
    assert keep is True
    assert key in rt._unknown_submission_keys()
    assert key not in (rt.strategy._exec_retry_after or {})


def test_definite_zero_fill_still_ordinary_reject(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path)
    key = "m-zero"
    intent = OrderIntent(token_id="t", side=Side.BUY, price=0.4, size=5, kind="second_leg", fak=True)
    info = {"kind": "second_leg", "market_key": key, "shares": "5", "price": "0.4", "fee": "0"}
    rt._mark_order_submitting(key)
    resp = {"ok": True, "status": "unfilled", "filled_size": 0, "fak": True}
    keep = asyncio.run(rt._handle_place_response(key, info, intent, resp))
    assert keep is False
    assert key not in rt._unknown_submission_keys()


# ------------------------------------------------------------------ 3 unwind incremental

def test_unwind_early4_final5_incremental_no_crash(tmp_path):
    strat = ArbStrategy(
        _cfg(dry_run=True, starting_cash=1000, hold_to_settlement=False),
        state_path=str(tmp_path / "a.json"),
    )
    key = "btc-updown-1"
    strat.ledger.buy(key, "Up", d("5"), d("0.40"), d("0"))
    strat.state.pending[key] = PendingLeg(
        market_key=key, filled_side="Up", other_side="Down",
        shares=d("5"), entry_price=d("0.40"), entry_fee=d("0"),
        opened_at=time.time(), token_id="tok-up",
    )
    cash0 = strat.ledger.cash
    intent = OrderIntent(token_id="tok-up", side=Side.SELL, price=0.35, size=5, fak=True, kind="unwind")
    info = {
        "kind": "unwind", "market_key": key, "filled_side": "Up", "other_side": "Down",
        "bid": "0.35", "fee": "0", "price": "0.35", "shares": "5",
    }
    strat.on_filled(info, intent, filled_size=4.0, taking_amount=1.4, making_amount=4.0)
    assert float(strat.ledger.positions[key].up) == pytest.approx(1.0)
    assert float(strat.state.pending[key].shares) == pytest.approx(1.0)

    # Cumulative final response amounts with incremental to_book=1
    strat.on_filled(info, intent, filled_size=1.0, taking_amount=1.75, making_amount=5.0)
    pos = strat.ledger.positions.get(key)
    up = float(pos.up) if pos else 0.0
    assert up == pytest.approx(0.0)
    assert key not in strat.state.pending
    assert float(strat.ledger.cash - cash0) == pytest.approx(1.75)


def test_buy_incremental_still_works(tmp_path):
    """BUY early-4 / final-5 must remain correct after sell-amount changes."""
    strat = ArbStrategy(_cfg(dry_run=True, starting_cash=1000), state_path=str(tmp_path / "a.json"))
    key = "m-buy"
    intent = OrderIntent(token_id="tok", side=Side.BUY, price=0.5, size=5, kind="first_leg", fak=True)
    info = {
        "kind": "first_leg", "market_key": key, "filled_side": "Up", "other_side": "Down",
        "shares": "5", "price": "0.50", "fee": "0",
    }
    cash0 = strat.ledger.cash
    strat.on_filled(info, intent, filled_size=4.0, taking_amount=4.0, making_amount=2.0)
    strat.on_filled(info, intent, filled_size=1.0, taking_amount=5.0, making_amount=2.5)
    pos = strat.ledger.positions[key]
    assert float(pos.up) == pytest.approx(5.0)
    assert float(cash0 - strat.ledger.cash) == pytest.approx(2.5)


# ------------------------------------------------------------------ 4 matched without size

def test_matched_without_size_does_not_terminalise_or_clear_unknown(tmp_path):
    rt = _rt_bare(tmp_path)
    mkey, oid = "m-matched", "oid-m2"
    intent = OrderIntent(token_id="t1", side=Side.BUY, price=0.4, size=5, kind="second_leg")
    info = {"kind": "second_leg", "market_key": mkey}
    rt.fills.register(oid, intent, info, booked_size=0.0)
    rt._record_unknown_submission(mkey, info, intent, "execution_result_unknown: x", order_id=oid)
    rt.executor = SimpleNamespace(
        fetch_order_detail=lambda o: {"id": o, "status": "matched"},
        fetch_official_fill_amounts=None,
    )
    asyncio.run(rt._resolve_missing_tracked_orders([]))
    t = rt.fills.orders[oid]
    assert t.booked_size == 0
    assert t.terminal is False
    assert mkey in rt._unknown_submissions()
    assert mkey in rt._in_flight_market_keys_now()


# ------------------------------------------------------------------ 5 unknown oid fetch detail

def test_unknown_oid_not_in_snapshot_fetches_detail(tmp_path):
    rt = _rt_bare(tmp_path)
    mkey, oid = "m-orphan", "ord-gone"
    intent = OrderIntent(token_id="t1", side=Side.BUY, price=0.4, size=5, fak=True, kind="second_leg")
    info = {"kind": "second_leg", "market_key": mkey}
    rt._record_unknown_submission(mkey, info, intent, "execution_result_unknown: timeout", order_id=oid)
    calls = []
    rt.executor = SimpleNamespace(
        fetch_order_detail=lambda o: calls.append(o) or {
            "id": o, "status": "canceled", "size_matched": "0",
        },
        fetch_official_fill_amounts=None,
    )
    asyncio.run(rt._recover_unknown_submissions_after_snapshot([]))
    assert len(calls) >= 1
    assert calls[0] == oid
    # canceled with zero size -> released
    assert mkey not in rt._unknown_submissions()
    assert mkey not in rt._submitting_set()


# ------------------------------------------------------------------ 6 submitting residual

def test_canceled_unknown_clears_submitting_too(tmp_path):
    rt = _rt_bare(tmp_path)
    mkey, oid = "m-cancel", "ord-c"
    intent = OrderIntent(token_id="t1", side=Side.BUY, price=0.4, size=5, kind="second_leg")
    info = {"kind": "second_leg", "market_key": mkey}
    rt._record_unknown_submission(mkey, info, intent, "execution_result_unknown: x", order_id=oid)
    rt.fills.register(oid, intent, info, booked_size=0.0)
    assert mkey in rt._submitting_set()
    rt.executor = SimpleNamespace(
        fetch_order_detail=lambda o: {"id": o, "status": "canceled", "size_matched": "0"},
        fetch_official_fill_amounts=None,
    )
    asyncio.run(rt._resolve_missing_tracked_orders([]))
    tracked = rt.fills.orders[oid]
    assert tracked.terminal is True
    assert mkey not in rt._unknown_submissions()
    assert mkey not in rt._submitting_set()
    assert mkey not in rt._in_flight_market_keys_now()


def test_order_intent_json_roundtrip():
    intent = OrderIntent(token_id="tok", side=Side.SELL, price=0.35, size=5.5, kind="unwind", fak=True)
    row = order_intent_to_jsonable(intent)
    back = order_intent_from_jsonable(row)
    assert back is not None
    assert back.token_id == "tok"
    assert back.side == Side.SELL
    assert back.price == 0.35
    assert back.size == 5.5
    assert back.kind == "unwind"
    assert back.fak is True
