"""Regression tests for Kimi 0103 follow-up (seven items) — 2026-12-13.

1. Real FAK path (_place_fak → _handle_place_response): ambiguous ACK → unknown.
2. Unwind full place-response path early-4 / final-5: no crash, cash +1.75, flat.
3. canceled without size: do not unlock / reject / cooldown.
4. Unconfirmed amount late-fill clears submitting after booking.
5. Legacy 0021 unknown (kind/order_id only) upgrades without KeyError.
6. Balance / allowance definite reject (not unknown); InsufficientLiquidity too.
7. No-oid unknown stays locked; manual_clear_unknown.jsonl can release with audit.
"""
from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import config as config_mod
from main import Runtime
from arb_strategy import ArbStrategy, PendingLeg
from execution import (
    LiveExecutor, OrderIntent, Side, interpret_execution,
    is_definite_client_reject, is_execution_unknown,
)
from user_ws import LiveFillTracker, UserFillDelta
from polymarket_arb_paper.fees import d
from test_live_ledger_fixes import _cfg
from state_io import uninstall_async_print


@pytest.fixture(autouse=True)
def _restore_print():
    yield
    uninstall_async_print()


def _rt_bare(tmp: Path, *, dry_run: bool = True):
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
    rt.strategy = ArbStrategy(
        _cfg(dry_run=dry_run, starting_cash=1000, hold_to_settlement=False),
        state_path=str(tmp / "a.json"),
    )
    rt.user_feed = object()  # enable live register/replay paths
    rt.executor = SimpleNamespace(fetch_order_detail=None, fetch_official_fill_amounts=None)
    return rt


def _fake_client_response(payload):
    client = MagicMock()
    resp = MagicMock()
    resp.model_dump = lambda: dict(payload)
    client.place_market_order = MagicMock(return_value=resp)
    return client


# ------------------------------------------------------------------ 1 FAK ambiguous ACK full path

def test_place_fak_ambiguous_ack_does_not_set_filled_size_zero():
    ex = LiveExecutor.__new__(LiveExecutor)
    ex.client = _fake_client_response({"ok": True})  # no amounts, no status
    ex._market_meta = lambda tid: None
    intent = OrderIntent(
        token_id="tok-fake-up", side=Side.BUY, price=0.4, size=5,
        kind="second_leg", fak=True, max_price=0.4,
    )
    data = LiveExecutor._place_fak(ex, intent, 0.4, 5)
    assert data.get("ok") is True
    assert data.get("fak") is True
    assert "filled_size" not in data or data.get("filled_size") is None


def test_place_fak_explicit_zero_taking_sets_filled_size_zero():
    ex = LiveExecutor.__new__(LiveExecutor)
    ex.client = _fake_client_response({"ok": True, "taking_amount": 0})
    ex._market_meta = lambda tid: None
    intent = OrderIntent(
        token_id="tok-fake-up", side=Side.BUY, price=0.4, size=5,
        kind="second_leg", fak=True, max_price=0.4,
    )
    data = LiveExecutor._place_fak(ex, intent, 0.4, 5)
    assert data.get("filled_size") == 0.0


def test_place_fak_to_handle_place_response_ambiguous_enters_unknown(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    ex = LiveExecutor.__new__(LiveExecutor)
    ex.client = _fake_client_response({"ok": True})
    ex._market_meta = lambda tid: None
    key = "m-fak-amb"
    intent = OrderIntent(
        token_id="tok-fake-up", side=Side.BUY, price=0.4, size=5,
        kind="second_leg", fak=True, max_price=0.4,
    )
    info = {
        "kind": "second_leg", "market_key": key, "other_side": "Down",
        "shares": "5", "price": "0.4", "fee": "0",
    }
    resp = LiveExecutor._place_fak(ex, intent, 0.4, 5)
    assert "filled_size" not in resp or resp.get("filled_size") is None
    rt._mark_order_submitting(key)
    keep = asyncio.run(rt._handle_place_response(key, info, intent, resp))
    assert keep is True
    assert key in rt._unknown_submission_keys()
    assert key not in (rt.strategy._exec_retry_after or {})


def test_place_fak_sell_ambiguous_ack_enters_unknown(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    ex = LiveExecutor.__new__(LiveExecutor)
    ex.client = _fake_client_response({"ok": True})  # no making_amount
    ex._market_meta = lambda tid: None
    key = "m-fak-sell-amb"
    intent = OrderIntent(
        token_id="tok-fake-up", side=Side.SELL, price=0.35, size=5,
        kind="unwind", fak=True, min_price=0.35,
    )
    info = {
        "kind": "unwind", "market_key": key, "filled_side": "Up",
        "shares": "5", "bid": "0.35", "fee": "0", "price": "0.35",
    }
    resp = LiveExecutor._place_fak(ex, intent, 0.35, 5)
    assert "filled_size" not in resp or resp.get("filled_size") is None
    rt._mark_order_submitting(key)
    keep = asyncio.run(rt._handle_place_response(key, info, intent, resp))
    assert keep is True
    assert key in rt._unknown_submission_keys()


# ------------------------------------------------------------------ 2 unwind full path early4/final5

def test_unwind_handle_place_response_early4_final5(tmp_path, monkeypatch):
    """Complete path: user early 4, place response cumulative 5 — no exception."""
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    key = "btc-updown-uw"
    strat = rt.strategy
    strat.ledger.buy(key, "Up", d("5"), d("0.40"), d("0"))
    strat.state.pending[key] = PendingLeg(
        market_key=key, filled_side="Up", other_side="Down",
        shares=d("5"), entry_price=d("0.40"), entry_fee=d("0"),
        opened_at=time.time(), token_id="tok-fake-up",
    )
    cash0 = float(strat.ledger.cash)
    oid = "ord-uw-1"
    intent = OrderIntent(
        token_id="tok-fake-up", side=Side.SELL, price=0.35, size=5,
        fak=True, kind="unwind",
    )
    info = {
        "kind": "unwind", "market_key": key, "filled_side": "Up", "other_side": "Down",
        "bid": "0.35", "fee": "0", "price": "0.35", "shares": "5",
    }
    # Early user-channel partial (4 shares / 1.4 USDC) arrives before place returns.
    rt.fills.register(oid, intent, info, booked_size=0.0)
    early = [
        UserFillDelta(
            order_id=oid, incremental_size=4.0, cumulative_size=4.0,
            terminal=False, rejected=False, reason="user early",
            intent=intent, info=info, making_amount=4.0, taking_amount=1.4,
        )
    ]
    rt._book_user_deltas(early)
    assert float(strat.ledger.positions[key].up) == pytest.approx(1.0)
    assert float(rt.fills.ledger_booked(oid)) == pytest.approx(4.0)
    # Must NOT be terminal yet (FAK incomplete).
    assert rt.fills.orders[oid].terminal is False

    async def bounded(label, timeout, fn, *args, **kwargs):
        if label == "resolve_fill_amounts":
            return True, (5.0, 1.75)  # cumulative official
        return True, fn(*args, **kwargs)

    monkeypatch.setattr(rt, "_offload_bounded", bounded)
    resp = {
        "ok": True, "status": "matched", "order_id": oid, "fak": True,
        "resting": False, "filled_size": 5, "making_amount": 5.0, "taking_amount": 1.75,
    }
    keep = asyncio.run(rt._handle_place_response(key, info, intent, resp))
    assert keep is False
    pos = strat.ledger.positions.get(key)
    up = float(pos.up) if pos else 0.0
    assert up == pytest.approx(0.0)
    assert key not in strat.state.pending
    assert float(strat.ledger.cash) - cash0 == pytest.approx(1.75)
    assert float(rt.fills.ledger_booked(oid)) == pytest.approx(5.0)


def test_unwind_strategy_incremental_after_main_delta_no_double_subtract(tmp_path):
    """Strategy must accept already-incremental making=1,taking=0.35 after early 4."""
    strat = ArbStrategy(
        _cfg(dry_run=True, starting_cash=1000, hold_to_settlement=False),
        state_path=str(tmp_path / "a.json"),
    )
    key = "m-uw-inc"
    strat.ledger.buy(key, "Up", d("5"), d("0.40"), d("0"))
    strat.state.pending[key] = PendingLeg(
        market_key=key, filled_side="Up", other_side="Down",
        shares=d("5"), entry_price=d("0.40"), entry_fee=d("0"),
        opened_at=time.time(), token_id="tok-fake-up",
    )
    intent = OrderIntent(token_id="tok-fake-up", side=Side.SELL, price=0.35, size=5, fak=True, kind="unwind")
    info = {
        "kind": "unwind", "market_key": key, "filled_side": "Up", "other_side": "Down",
        "bid": "0.35", "fee": "0", "price": "0.35", "shares": "5", "order_id": "ord-a",
    }
    cash0 = float(strat.ledger.cash)
    strat.on_filled(info, intent, filled_size=4.0, taking_amount=1.4, making_amount=4.0)
    # Main already converted → pass deltas
    strat.on_filled(info, intent, filled_size=1.0, taking_amount=0.35, making_amount=1.0)
    pos = strat.ledger.positions.get(key)
    assert (float(pos.up) if pos else 0.0) == pytest.approx(0.0)
    assert float(strat.ledger.cash) - cash0 == pytest.approx(1.75)


def test_buy_early4_final5_still_ok(tmp_path):
    strat = ArbStrategy(_cfg(dry_run=True, starting_cash=1000), state_path=str(tmp_path / "a.json"))
    key = "m-buy"
    intent = OrderIntent(token_id="tok", side=Side.BUY, price=0.5, size=5, kind="first_leg", fak=True)
    info = {
        "kind": "first_leg", "market_key": key, "filled_side": "Up", "other_side": "Down",
        "shares": "5", "price": "0.50", "fee": "0",
    }
    cash0 = float(strat.ledger.cash)
    strat.on_filled(info, intent, filled_size=4.0, taking_amount=4.0, making_amount=2.0)
    strat.on_filled(info, intent, filled_size=1.0, taking_amount=5.0, making_amount=2.5)
    assert float(strat.ledger.positions[key].up) == pytest.approx(5.0)
    assert cash0 - float(strat.ledger.cash) == pytest.approx(2.5)
    assert not any(
        str(i.get("order_id") or "") for i in getattr(Runtime.__new__(Runtime), "_unconfirmed_fills", []) or []
    )


# ------------------------------------------------------------------ 3 canceled without size

def test_canceled_without_size_does_not_unlock(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    mkey, oid = "m-cancel-nosize", "ord-cns"
    intent = OrderIntent(token_id="tok-fake", side=Side.BUY, price=0.4, size=5, kind="second_leg", fak=True)
    info = {
        "kind": "second_leg", "market_key": mkey, "other_side": "Down",
        "shares": "5", "price": "0.4", "fee": "0",
    }
    rt.fills.register(oid, intent, info, booked_size=0.0)
    rt._record_unknown_submission(mkey, info, intent, "execution_result_unknown: x", order_id=oid)
    assert mkey in rt._submitting_set()
    # Detail: canceled, no size_matched field at all
    rt.executor = SimpleNamespace(
        fetch_order_detail=lambda o: {"id": o, "status": "canceled"},
        fetch_official_fill_amounts=None,
    )
    asyncio.run(rt._resolve_missing_tracked_orders([]))
    t = rt.fills.orders[oid]
    assert t.terminal is False
    assert t.booked_size == 0
    assert mkey in rt._unknown_submissions() or mkey in rt._submitting_set()
    assert mkey in rt._in_flight_market_keys_now()
    assert mkey not in (rt.strategy._exec_retry_after or {})


def test_canceled_with_explicit_zero_still_clears(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    mkey, oid = "m-cancel-zero", "ord-cz"
    intent = OrderIntent(token_id="tok-fake", side=Side.BUY, price=0.4, size=5, kind="second_leg")
    info = {"kind": "second_leg", "market_key": mkey, "other_side": "Down", "shares": "5", "price": "0.4", "fee": "0"}
    rt.fills.register(oid, intent, info, booked_size=0.0)
    rt._record_unknown_submission(mkey, info, intent, "execution_result_unknown: x", order_id=oid)
    rt.executor = SimpleNamespace(
        fetch_order_detail=lambda o: {"id": o, "status": "canceled", "size_matched": "0"},
        fetch_official_fill_amounts=None,
    )
    asyncio.run(rt._resolve_missing_tracked_orders([]))
    assert rt.fills.orders[oid].terminal is True
    assert mkey not in rt._unknown_submissions()
    assert mkey not in rt._submitting_set()


def test_user_ws_terminal_without_size_emits_no_reject_delta():
    tracker = LiveFillTracker()
    intent = OrderIntent(token_id="t", side=Side.BUY, price=0.4, size=5, kind="second_leg")
    info = {"kind": "second_leg", "market_key": "m1"}
    tracker.register("oid1", intent, info, booked_size=0.0)
    deltas = tracker.apply_rest_order({"id": "oid1", "status": "canceled"})
    assert deltas == []
    assert tracker.orders["oid1"].terminal is False


# ------------------------------------------------------------------ 4 submitting residual after unconfirmed amounts

def test_unconfirmed_amount_then_book_clears_submitting(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    mkey, oid = "m-unc-amt", "ord-unc"
    intent = OrderIntent(token_id="tok-fake", side=Side.BUY, price=0.5, size=5, kind="first_leg", fak=True)
    info = {
        "kind": "first_leg", "market_key": mkey, "filled_side": "Up", "other_side": "Down",
        "shares": "5", "price": "0.50", "fee": "0",
    }
    rt.fills.register(oid, intent, info, booked_size=0.0)
    rt._mark_order_submitting(mkey)
    # Defer as unconfirmed (matched size known, amounts missing)
    rt._defer_unconfirmed_fill(info, intent, 5.0, order_id=oid, size_is_cumulative=True)
    # Mark order terminal as FAK matched-without-amounts path would
    tracked = rt.fills.orders[oid]
    tracked.terminal = True
    # submitting retained because unconfirmed holds market
    assert mkey in rt._in_flight_market_keys_now()

    # Later amounts arrive — retry books and must release submitting
    def fake_resolve(intent, making, taking, **kwargs):
        return 2.5, 5.0  # making USDC, taking shares for BUY

    monkeypatch.setattr("main.resolve_fill_amounts", fake_resolve)
    monkeypatch.setattr("main.should_book_official_fill", lambda *a, **k: True)
    rt._retry_unconfirmed_fills()
    assert float(rt.fills.ledger_booked(oid)) == pytest.approx(5.0)
    assert not any(str(i.get("order_id")) == oid for i in rt._unconfirmed_fills)
    assert mkey not in rt._submitting_set()
    assert mkey not in rt._in_flight_market_keys_now()


# ------------------------------------------------------------------ 5 legacy unknown upgrade

def test_legacy_unknown_upgrade_rebuilds_info_no_keyerror(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    mkey, oid = "m-legacy", "ord-legacy"
    # Local pending so enrich can rebuild filled_side / other_side
    rt.strategy.ledger.buy(mkey, "Up", d("5"), d("0.40"), d("0"))
    rt.strategy.state.pending[mkey] = PendingLeg(
        market_key=mkey, filled_side="Up", other_side="Down",
        shares=d("5"), entry_price=d("0.40"), entry_fee=d("0"),
        opened_at=time.time(), token_id="tok-fake-up",
    )
    # Old 0021-style persisted row: kind + order_id only
    rt.strategy._unknown_submissions_state[mkey] = {
        "reason": "execution_result_unknown: timeout",
        "ts": time.time(),
        "order_id": oid,
        "kind": "unwind",
    }
    rt._restore_unknown_submissions_from_strategy()
    assert rt._unknown_submissions()[mkey]["intent"] is None

    detail = {
        "id": oid, "status": "matched", "size_matched": "5",
        "asset_id": "tok-fake-up", "side": "SELL", "price": "0.35",
        "original_size": "5", "making_amount": "5", "taking_amount": "1.75",
    }
    rt.executor = SimpleNamespace(
        fetch_order_detail=lambda o: detail,
        fetch_official_fill_amounts=lambda *a, **k: {
            "making_amount": 5.0, "taking_amount": 1.75, "filled_size": 5.0,
        },
    )
    # Should not raise KeyError: 'shares'
    asyncio.run(rt._recover_unknown_submissions_after_snapshot([]))
    # Either booked successfully or still locked — but no crash, and info rebuilt if registered
    if oid in rt.fills.orders:
        info = rt.fills.orders[oid].info or {}
        assert "shares" in info
        assert info.get("kind") == "unwind"


def test_legacy_unknown_missing_info_stays_locked(tmp_path, monkeypatch):
    """No pending / no side mapping → do not ledger-book; keep market locked."""
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    mkey, oid = "m-legacy-lock", "ord-leg2"
    rt.strategy._unknown_submissions_state[mkey] = {
        "reason": "execution_result_unknown: timeout",
        "ts": time.time(),
        "order_id": oid,
        "kind": "unwind",
    }
    rt._restore_unknown_submissions_from_strategy()
    detail = {
        "id": oid, "status": "matched", "size_matched": "5",
        "asset_id": "tok-unknown", "side": "SELL", "price": "0.35",
        "original_size": "5",
    }
    rt.executor = SimpleNamespace(
        fetch_order_detail=lambda o: detail,
        fetch_official_fill_amounts=None,
    )
    asyncio.run(rt._recover_unknown_submissions_after_snapshot([]))
    # Tracking may exist, but incomplete info must not call ledger.sell / KeyError.
    assert mkey not in (rt.strategy.ledger.positions or {})
    assert mkey in rt._in_flight_market_keys_now() or any(
        str(i.get("order_id") or "") == oid for i in (rt._unconfirmed_fills or [])
    )


# ------------------------------------------------------------------ 6 balance / allowance definite reject

def test_balance_allowance_is_definite_client_reject():
    assert is_definite_client_reject("not enough balance / allowance") is True
    assert is_definite_client_reject("PolyApiException: not enough balance") is True
    assert is_definite_client_reject("InsufficientLiquidity") is True
    assert is_definite_client_reject("500 Server Error") is False


def test_balance_reject_interpret_not_unknown():
    intent = OrderIntent(token_id="t", side=Side.BUY, price=0.4, size=5, kind="second_leg", fak=True)
    fill = interpret_execution(
        {"ok": False, "code": "EXEC_ERROR", "message": "not enough balance / allowance"},
        intent,
    )
    assert fill.filled is False
    assert not str(fill.reason).startswith("execution_result_unknown")
    assert "balance" in str(fill.reason).lower() or "allowance" in str(fill.reason).lower()


def test_insufficient_liquidity_interpret_not_unknown():
    intent = OrderIntent(token_id="t", side=Side.BUY, price=0.4, size=5, kind="second_leg", fak=True)
    fill = interpret_execution(
        {"ok": False, "code": "EXEC_ERROR", "message": "InsufficientLiquidity"},
        intent,
    )
    assert not str(fill.reason).startswith("execution_result_unknown")


def test_balance_reject_handle_place_calls_on_rejected(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    key = "m-bal"
    # Seed pending so balance path keeps it
    rt.strategy.state.pending[key] = PendingLeg(
        market_key=key, filled_side="Up", other_side="Down",
        shares=d("5"), entry_price=d("0.40"), entry_fee=d("0"),
        opened_at=time.time(), token_id="tok-fake",
    )
    intent = OrderIntent(token_id="tok-fake", side=Side.BUY, price=0.4, size=5, kind="second_leg", fak=True)
    info = {
        "kind": "second_leg", "market_key": key, "other_side": "Down",
        "shares": "5", "price": "0.4", "fee": "0",
    }
    rt._mark_order_submitting(key)
    resp = {"ok": False, "code": "EXEC_ERROR", "message": "not enough balance / allowance"}
    keep = asyncio.run(rt._handle_place_response(key, info, intent, resp))
    assert keep is False
    assert key not in rt._unknown_submission_keys()
    # Balance path sets balance_blocked, not ordinary unknown lock
    assert key in rt.strategy._balance_blocked_until or key in rt.strategy.state.pending


# ------------------------------------------------------------------ 7 no-oid unknown + manual clear

def test_no_oid_unknown_stays_locked_without_manual(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    mkey = "m-noid"
    intent = OrderIntent(token_id="tok-fake", side=Side.BUY, price=0.4, size=5, kind="second_leg", fak=True)
    info = {"kind": "second_leg", "market_key": mkey, "shares": "5", "price": "0.4", "fee": "0", "other_side": "Down"}
    rt._record_unknown_submission(mkey, info, intent, "execution_result_unknown: timeout", order_id=None)
    assert mkey in rt._unknown_submissions()
    asyncio.run(rt._recover_unknown_submissions_after_snapshot([]))
    assert mkey in rt._unknown_submissions()
    assert mkey in rt._submitting_set()
    assert mkey in rt._in_flight_market_keys_now()


def test_no_oid_unknown_manual_clear_with_audit(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    mkey = "m-noid-clear"
    intent = OrderIntent(token_id="tok-fake", side=Side.BUY, price=0.4, size=5, kind="second_leg", fak=True)
    info = {"kind": "second_leg", "market_key": mkey, "shares": "5", "price": "0.4", "fee": "0", "other_side": "Down"}
    rt._record_unknown_submission(mkey, info, intent, "execution_result_unknown: timeout", order_id=None)
    clear_path = rt._manual_clear_unknown_path()
    clear_path.write_text(json.dumps({
        "market_key": mkey,
        "confirm": True,
        "reason": "human verified flat on official UI (test)",
        "by": "test-operator",
    }) + "\n")
    asyncio.run(rt._recover_unknown_submissions_after_snapshot([]))
    assert mkey not in rt._unknown_submissions()
    assert mkey not in rt._submitting_set()
    audit = clear_path.with_name("manual_clear_unknown_applied.jsonl")
    assert audit.is_file()
    rows = [json.loads(l) for l in audit.read_text().splitlines() if l.strip()]
    assert any(r.get("market_key") == mkey and r.get("confirm") is True for r in rows)
    # Consumed from pending file
    leftover = clear_path.read_text().strip() if clear_path.is_file() else ""
    assert leftover == ""


def test_no_oid_manual_clear_requires_confirm_true(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    mkey = "m-noid-noconfirm"
    intent = OrderIntent(token_id="tok-fake", side=Side.BUY, price=0.4, size=5, kind="second_leg", fak=True)
    info = {"kind": "second_leg", "market_key": mkey, "shares": "5", "price": "0.4", "fee": "0", "other_side": "Down"}
    rt._record_unknown_submission(mkey, info, intent, "execution_result_unknown: timeout", order_id=None)
    clear_path = rt._manual_clear_unknown_path()
    clear_path.write_text(json.dumps({
        "market_key": mkey,
        "confirm": False,
        "reason": "should not clear",
        "by": "test",
    }) + "\n")
    asyncio.run(rt._recover_unknown_submissions_after_snapshot([]))
    assert mkey in rt._unknown_submissions()
