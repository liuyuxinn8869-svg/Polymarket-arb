"""Regression tests for Kimi review of the 0256 ready version (two groups), 2026-12-13.

Group 1: two different positive share fields must not silently diverge position
vs tracker; amount-lagged user fills must wait and keep the market lock.

Group 2: abnormal responses (canceled/unfilled/no-match with positive cash,
negative size, unparseable size) must be execution_result_unknown, not ordinary
definite-zero retry.
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

import config as config_mod
from execution import (
    LiveExecutor, OrderIntent, Side, interpret_execution, is_definite_zero_fill_reason,
)
from test_kimi_0103_followup_20261213_fixes import _rt_bare, _fake_client_response
from state_io import uninstall_async_print


@pytest.fixture(autouse=True)
def _restore_print():
    yield
    uninstall_async_print()


BUY = OrderIntent(
    token_id="tok-fake-up", side=Side.BUY, price=0.5, size=5,
    kind="second_leg", fak=True, max_price=0.5,
)
BUY_FIRST = OrderIntent(
    token_id="tok-fake-up", side=Side.BUY, price=0.5, size=5,
    kind="first_leg", fak=True,
)
SELL = OrderIntent(
    token_id="tok-fake-up", side=Side.SELL, price=0.35, size=5,
    kind="unwind", fak=True, min_price=0.35,
)


def _place(payload, intent):
    ex = LiveExecutor.__new__(LiveExecutor)
    ex.client = _fake_client_response(payload)
    ex._market_meta = lambda tid: None
    return LiveExecutor._place_fak(ex, intent, intent.price, intent.size)


def _pos_up(rt, key):
    p = rt.strategy.ledger.positions.get(key)
    return float(p.up) if p else 0.0


def _st(rt, key, oid=None):
    t = rt.fills.orders.get(oid) if oid else None
    return {
        "cash": round(float(rt.strategy.ledger.cash), 6),
        "position_up": _pos_up(rt, key),
        "ledger_booked": rt.fills.ledger_booked(oid) if oid else None,
        "terminal": getattr(t, "terminal", None),
        "final_done": getattr(t, "final_done", None),
        "unconfirmed": len(rt._unconfirmed_fills),
        "fills_in_flight": key in rt.fills.in_flight_market_keys(),
        "in_flight_now": key in rt._in_flight_market_keys_now(),
        "submitting": key in rt._submitting_set(),
        "unknown": key in rt._unknown_submission_keys(),
    }


# ------------------------------------------------------------------ Group 1


def test_buy_place_positive_share_disagreement_is_unknown(tmp_path, monkeypatch):
    """filled_size=5 vs taking_amount=4 must not book 4 and mark tracker 5 done."""
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    key, oid = "m-A", "ord-A"
    intent = BUY_FIRST
    info = {
        "kind": "first_leg", "market_key": key, "filled_side": "Up",
        "other_side": "Down", "shares": "5", "price": "0.50", "fee": "0",
    }
    resp = {
        "ok": True, "status": "matched", "order_id": oid,
        "filled_size": 5, "taking_amount": 4, "making_amount": 2, "fak": True,
    }
    fill = interpret_execution(resp, intent)
    assert fill.filled is False
    assert "execution_result_unknown" in fill.reason
    assert not is_definite_zero_fill_reason(fill.reason)

    rt._mark_order_submitting(key)
    keep = asyncio.run(rt._handle_place_response(key, info, intent, resp))
    assert keep is True
    st = _st(rt, key, oid)
    assert st["cash"] == 1000.0
    assert st["position_up"] == 0.0
    assert st["ledger_booked"] in (None, 0.0)
    assert st["terminal"] in (None, False)
    assert st["unconfirmed"] == 0
    assert st["unknown"] is True
    assert st["in_flight_now"] is True


def test_buy_place_consistent_positive_shares_still_books(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    key, oid = "m-A0", "ord-A0"
    intent = BUY_FIRST
    info = {
        "kind": "first_leg", "market_key": key, "filled_side": "Up",
        "other_side": "Down", "shares": "5", "price": "0.50", "fee": "0",
    }
    resp = {
        "ok": True, "status": "matched", "order_id": oid,
        "filled_size": 5, "taking_amount": 5, "making_amount": 2.5, "fak": True,
    }
    rt._mark_order_submitting(key)
    keep = asyncio.run(rt._handle_place_response(key, info, intent, resp))
    assert keep is False
    st = _st(rt, key, oid)
    assert st["position_up"] == 5.0
    assert st["ledger_booked"] == 5.0
    assert st["cash"] == 997.5
    assert st["terminal"] is True
    assert st["unconfirmed"] == 0
    assert st["unknown"] is False


def test_buy_user_amount_lag_does_not_diverge(tmp_path, monkeypatch):
    """User cumulative 8 with lookup only to 6 must wait; no silent 2-vs-4 book."""
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    key, oid = "m-B", "ord-B"
    intent = OrderIntent(
        token_id="tok-fake-up", side=Side.BUY, price=0.5, size=8,
        kind="first_leg", fak=True,
    )
    info = {
        "kind": "first_leg", "market_key": key, "filled_side": "Up",
        "other_side": "Down", "shares": "8", "price": "0.50", "fee": "0",
    }
    rt.strategy.on_filled(
        info, intent, filled_size=4.0, taking_amount=4.0, making_amount=2.0,
    )
    rt.fills.register(
        oid, intent, info,
        booked_size=4.0, booked_making=2.0, booked_taking=4.0,
        ledger_booked_size=4.0,
    )
    rt._mark_order_submitting(key)
    start = _st(rt, key, oid)
    assert start["position_up"] == 4.0
    assert start["ledger_booked"] == 4.0

    deltas = rt.fills.apply_message({
        "event_type": "order", "id": oid, "status": "matched", "size_matched": "8",
    })
    assert len(deltas) == 1 and deltas[0].incremental_size == 4.0
    rt.executor = SimpleNamespace(
        fetch_order_detail=None,
        fetch_official_fill_amounts=lambda o, i: {
            "making_amount": 3.0, "taking_amount": 6.0, "filled_size": 6.0,
        },
    )
    rt._book_user_deltas(deltas)
    st = _st(rt, key, oid)
    assert st["position_up"] == 4.0
    assert st["ledger_booked"] == 4.0
    assert st["cash"] == 998.0
    assert st["unconfirmed"] >= 1
    assert st["terminal"] is False
    assert st["in_flight_now"] is True
    for _ in range(2):
        rt._retry_unconfirmed_fills()
    st2 = _st(rt, key, oid)
    assert st2["position_up"] == 4.0
    assert st2["ledger_booked"] == 4.0
    assert st2["unconfirmed"] >= 1
    assert st2["in_flight_now"] is True

    # When amounts catch up, booking completes without divergence.
    rt.executor = SimpleNamespace(
        fetch_order_detail=None,
        fetch_official_fill_amounts=lambda o, i: {
            "making_amount": 4.0, "taking_amount": 8.0, "filled_size": 8.0,
        },
    )
    rt._retry_unconfirmed_fills()
    st3 = _st(rt, key, oid)
    assert st3["position_up"] == 8.0
    assert st3["ledger_booked"] == 8.0
    assert st3["cash"] == 996.0
    assert st3["unconfirmed"] == 0
    assert st3["terminal"] is True


def test_sell_user_amount_lag_does_not_diverge(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    key, oid = "m-sellB", "ord-sellB"
    fl = OrderIntent(
        token_id="tok-fake-up", side=Side.BUY, price=0.5, size=8,
        kind="first_leg", fak=True,
    )
    rt.strategy.on_filled(
        {
            "kind": "first_leg", "market_key": key, "filled_side": "Up",
            "other_side": "Down", "shares": "8", "price": "0.5", "fee": "0",
        },
        fl, filled_size=8.0, taking_amount=8.0, making_amount=4.0,
    )
    sell = OrderIntent(
        token_id="tok-fake-up", side=Side.SELL, price=0.5, size=8,
        kind="unwind", fak=True, min_price=0.5,
    )
    uinfo = {
        "kind": "unwind", "market_key": key, "filled_side": "Up",
        "other_side": "Down", "bid": "0.5", "fee": "0", "price": "0.5", "shares": "8",
    }
    rt.strategy.on_filled(
        uinfo, sell, filled_size=4.0, making_amount=4.0, taking_amount=2.0,
    )
    rt.fills.register(
        oid, sell, uinfo,
        booked_size=4.0, booked_making=4.0, booked_taking=2.0,
        ledger_booked_size=4.0,
    )
    assert _pos_up(rt, key) == 4.0
    assert rt.fills.ledger_booked(oid) == 4.0

    deltas = rt.fills.apply_message({
        "event_type": "order", "id": oid, "status": "matched", "size_matched": "8",
    })
    rt.executor = SimpleNamespace(
        fetch_order_detail=None,
        fetch_official_fill_amounts=lambda o, i: {
            "making_amount": 6.0, "taking_amount": 3.0, "filled_size": 6.0,
        },
    )
    rt._book_user_deltas(deltas)
    st = _st(rt, key, oid)
    assert st["position_up"] == 4.0
    assert st["ledger_booked"] == 4.0
    assert st["unconfirmed"] >= 1
    assert st["terminal"] is False
    assert st["in_flight_now"] is True
    rt._retry_unconfirmed_fills()
    st2 = _st(rt, key, oid)
    assert st2["position_up"] == 4.0
    assert st2["ledger_booked"] == 4.0
    assert st2["in_flight_now"] is True


def test_sell_place_share_disagreement_stays_locked(tmp_path, monkeypatch):
    """SELL filled_size=5 vs making_amount=4 must stay locked (unknown or unconfirmed)."""
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    key, oid = "m-AS", "ord-AS"
    fl = BUY_FIRST
    finfo = {
        "kind": "first_leg", "market_key": key, "filled_side": "Up",
        "other_side": "Down", "shares": "5", "price": "0.50", "fee": "0",
    }
    rt.strategy.on_filled(
        finfo, fl, filled_size=5.0, taking_amount=5.0, making_amount=2.5,
    )
    sell = SELL
    uinfo = {
        "kind": "unwind", "market_key": key, "filled_side": "Up",
        "other_side": "Down", "bid": "0.35", "fee": "0", "price": "0.35", "shares": "5",
    }
    resp = {
        "ok": True, "status": "matched", "order_id": oid,
        "filled_size": 5, "making_amount": 4, "taking_amount": 1.4, "fak": True,
    }
    fill = interpret_execution(resp, sell)
    assert fill.filled is False
    assert "execution_result_unknown" in fill.reason
    rt._mark_order_submitting(key)
    keep = asyncio.run(rt._handle_place_response(key, uinfo, sell, resp))
    st = _st(rt, key, oid)
    assert st["position_up"] == 5.0
    assert st["cash"] == 997.5
    assert st["in_flight_now"] is True
    assert keep is True or st["unconfirmed"] >= 1 or st["unknown"] is True


# ------------------------------------------------------------------ Group 2


GROUP2_UNKNOWN = [
    ("canceled_cash_buy", BUY, {
        "ok": True, "status": "canceled", "filled_size": 0,
        "taking_amount": 0, "making_amount": 2.5,
    }),
    ("unfilled_cash_buy", BUY, {
        "ok": True, "status": "unfilled", "filled_size": 0,
        "taking_amount": 0, "making_amount": 2.5,
    }),
    ("nomatch_cash_buy", BUY, {
        "ok": False, "error": "no orders found to match",
        "taking_amount": 0, "making_amount": 2.5,
    }),
    ("canceled_cash_sell", SELL, {
        "ok": True, "status": "canceled", "filled_size": 0,
        "making_amount": 0, "taking_amount": 1.75,
    }),
    ("negative_size", BUY, {
        "ok": True, "filled_size": -1, "taking_amount": 0, "making_amount": 0,
    }),
    ("bad_with_zeros", BUY, {
        "ok": True, "filled_size": "bad", "taking_amount": 0, "making_amount": 0,
    }),
    ("bad_canceled", BUY, {
        "ok": True, "status": "canceled", "filled_size": "bad",
    }),
    ("nan_size", BUY, {
        "ok": True, "filled_size": "nan", "taking_amount": 0, "making_amount": 0,
    }),
    ("inf_size", BUY, {
        "ok": True, "filled_size": "inf", "taking_amount": 0, "making_amount": 0,
    }),
]


@pytest.mark.parametrize("tag,intent,payload", GROUP2_UNKNOWN)
def test_group2_abnormal_is_unknown(tag, intent, payload):
    data = _place(payload, intent)
    fill = interpret_execution(data, intent)
    assert fill.filled is False, tag
    assert "execution_result_unknown" in (fill.reason or ""), tag
    assert is_definite_zero_fill_reason(fill.reason) is False, tag


GROUP2_DEFINITE = [
    ("exact_zero", BUY, {
        "ok": True, "filled_size": 0, "taking_amount": 0, "making_amount": 0,
    }),
    ("canceled_clean", BUY, {
        "ok": True, "status": "canceled", "filled_size": 0,
    }),
    ("unfilled_clean", BUY, {
        "ok": True, "status": "unfilled", "filled_size": 0,
    }),
    ("nomatch_clean", BUY, {
        "ok": False, "error": "no orders found to match",
    }),
]


@pytest.mark.parametrize("tag,intent,payload", GROUP2_DEFINITE)
def test_group2_clean_zero_still_ordinary(tag, intent, payload):
    fill = interpret_execution(_place(payload, intent), intent)
    assert fill.filled is False, tag
    assert is_definite_zero_fill_reason(fill.reason) is True, tag


async def _handle(tmp_path, intent, info, payload, tag):
    (tmp_path / tag).mkdir(exist_ok=True)
    rt = _rt_bare(tmp_path / tag, dry_run=False)
    key = f"m-{tag}"
    info = dict(info, market_key=key)
    if intent.side == Side.SELL:
        fl = BUY_FIRST
        rt.strategy.on_filled(
            dict(info, kind="first_leg", price="0.5"),
            fl, filled_size=5.0, taking_amount=5.0, making_amount=2.5,
        )
    rt._mark_order_submitting(key)
    keep = await rt._handle_place_response(key, info, intent, _place(payload, intent))
    retry_after = getattr(rt.strategy, "_exec_retry_after", {}) or {}
    return {
        "keep_locked": keep,
        "unknown": key in rt._unknown_submission_keys(),
        "ordinary_retry": key in retry_after,
        "unconfirmed": len(rt._unconfirmed_fills),
        "in_flight_now": key in rt._in_flight_market_keys_now(),
    }


def test_group2_handle_place_keeps_lock_no_ordinary_retry(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    sinfo = {
        "kind": "second_leg", "other_side": "Down",
        "shares": "5", "price": "0.5", "fee": "0",
    }
    uinfo = {
        "kind": "unwind", "filled_side": "Up", "other_side": "Down",
        "bid": "0.35", "fee": "0", "price": "0.35", "shares": "5",
    }
    cases = [
        (BUY, sinfo, {
            "ok": True, "status": "canceled", "filled_size": 0,
            "taking_amount": 0, "making_amount": 2.5,
        }, "g2-canceled-cash"),
        (BUY, sinfo, {
            "ok": False, "error": "no orders found to match",
            "taking_amount": 0, "making_amount": 2.5,
        }, "g2-nomatch-cash"),
        (SELL, uinfo, {
            "ok": True, "status": "canceled", "filled_size": 0,
            "making_amount": 0, "taking_amount": 1.75,
        }, "g2-sell-canceled-cash"),
        (BUY, sinfo, {
            "ok": True, "filled_size": -1, "taking_amount": 0, "making_amount": 0,
        }, "g2-negative"),
        (BUY, sinfo, {
            "ok": True, "filled_size": "bad", "taking_amount": 0, "making_amount": 0,
        }, "g2-bad"),
    ]
    for intent, info, payload, tag in cases:
        out = asyncio.run(_handle(tmp_path, intent, info, payload, tag))
        assert out["ordinary_retry"] is False, tag
        assert out["keep_locked"] is True or out["unknown"] is True, tag
        assert out["in_flight_now"] is True, tag


def test_group2_clean_zero_still_ordinary_retry(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    sinfo = {
        "kind": "second_leg", "other_side": "Down",
        "shares": "5", "price": "0.5", "fee": "0",
    }
    out = asyncio.run(_handle(
        tmp_path, BUY, sinfo,
        {"ok": True, "filled_size": 0, "taking_amount": 0, "making_amount": 0},
        "g2-control-zero",
    ))
    assert out["ordinary_retry"] is True
    assert out["unknown"] is False
    assert out["keep_locked"] is False


def test_share_side_conflict_helper_detects_positive_disagreement():
    from execution import _share_side_conflict
    reason = _share_side_conflict(
        {"filled_size": 5, "taking_amount": 4, "making_amount": 2},
        BUY_FIRST, 4.0, 2.0,
    )
    assert reason
    assert "5" in reason and "4" in reason
