"""Regression tests for Kimi review of the 0326 ready version, 2026-12-13.

User WebSocket order events, REST open-order snapshot rows and official order
details must validate numeric size / amount fields (present but unparseable,
negative, NaN, Inf) BEFORE booked_size, observed amounts or terminal change.
Invalid values never reject, never become a definite zero fill, never
terminalise, and keep the order / market locks (result unknown).

Also: REST unmatched/rejected/unfilled/failed/invalid without any matched size
must not terminalise (previously only canceled/cancelled/expired were guarded).

Explicit size_matched=0 + cancel still terminates normally, and the 0326
place-response guards still hold.
"""
from __future__ import annotations

import asyncio
import math
from types import SimpleNamespace

import pytest

import config as config_mod
from execution import OrderIntent, Side, interpret_execution
from user_ws import adopt_open_entry_orders, invalid_order_numeric_fields
from test_kimi_0103_followup_20261213_fixes import _rt_bare
from state_io import uninstall_async_print


BAD_VALUES = ["nan", "inf", "-inf", float("nan"), float("inf"), -1, "-1", "bad"]
TERMINAL_STATUSES = ["canceled", "expired", "unmatched", "rejected", "unfilled", "failed"]


@pytest.fixture(autouse=True)
def _restore_print():
    yield
    uninstall_async_print()


def _mk(side):
    if side == "BUY":
        intent = OrderIntent(token_id="tok-fake-up", side=Side.BUY, price=0.5, size=5,
                             kind="second_leg", fak=True, max_price=0.5)
        info = {"kind": "second_leg", "market_key": "m", "filled_side": "Up",
                "other_side": "Down", "shares": "5", "price": "0.50", "fee": "0"}
    else:
        intent = OrderIntent(token_id="tok-fake-up", side=Side.SELL, price=0.35, size=5,
                             kind="unwind", fak=True, min_price=0.35)
        info = {"kind": "unwind", "market_key": "m", "filled_side": "Up",
                "other_side": "Down", "shares": "5", "price": "0.35", "fee": "0"}
    return intent, info


def _setup(tmp_path, monkeypatch, side):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    intent, info = _mk(side)
    rt.fills.register("o", intent, info, booked_size=0.0)
    rt._record_unknown_submission("m", info, intent, "execution_result_unknown: x", order_id="o")
    calls = []
    orig = rt.strategy.on_rejected

    def spy(*a, **k):
        calls.append(k.get("reason", a[2] if len(a) > 2 else None))
        return orig(*a, **k)

    rt.strategy.on_rejected = spy
    return rt, calls


def _assert_locked_unknown(rt, calls):
    t = rt.fills.orders["o"]
    assert t.terminal is False
    assert t.final_done is False
    assert t.booked_size == 0.0
    assert t.observed_making is None
    assert t.observed_taking is None
    assert calls == []
    assert rt._unconfirmed_fills == []
    assert "m" in rt._unknown_submission_keys()
    assert "m" in rt._submitting_set()
    assert "m" in rt._in_flight_market_keys_now()
    assert "m" not in (getattr(rt.strategy, "_exec_retry_after", None) or {})


def _ws(rt, msg):
    deltas = rt.fills.apply_message(msg)
    rt._book_user_deltas(deltas)
    return deltas


def _rest(rt, data):
    return asyncio.run(rt._apply_order_detail_resolution("o", data, mkey="m"))


# ------------------------------------------------------------------ helper


def test_invalid_numeric_helper():
    assert invalid_order_numeric_fields({"size_matched": "nan"})
    assert invalid_order_numeric_fields({"size_matched": "inf"})
    assert invalid_order_numeric_fields({"filled_size": -1})
    assert invalid_order_numeric_fields({"sizeMatched": "bad"})
    assert invalid_order_numeric_fields({"making_amount": "nan"})
    assert invalid_order_numeric_fields({"takingAmount": "-inf"})
    assert invalid_order_numeric_fields({"size_matched": "5", "taking_amount": -0.5})
    assert invalid_order_numeric_fields({"size_matched": "0"}) == ""
    assert invalid_order_numeric_fields({"size_matched": "5", "making_amount": "2.5"}) == ""
    assert invalid_order_numeric_fields({"status": "canceled"}) == ""
    assert invalid_order_numeric_fields({"size_matched": ""}) == ""
    assert invalid_order_numeric_fields({"size_matched": None}) == ""


# ------------------------------------------------------------------ user WS


@pytest.mark.parametrize("side", ["BUY", "SELL"])
@pytest.mark.parametrize("status", ["live", "matched"] + TERMINAL_STATUSES)
@pytest.mark.parametrize("bad", BAD_VALUES)
def test_user_ws_invalid_size_keeps_lock(tmp_path, monkeypatch, side, status, bad):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    deltas = _ws(rt, {"event_type": "order", "id": "o", "status": status, "size_matched": bad})
    assert deltas == []
    _assert_locked_unknown(rt, calls)


@pytest.mark.parametrize("side", ["BUY", "SELL"])
@pytest.mark.parametrize("field", ["making_amount", "taking_amount"])
@pytest.mark.parametrize("bad", BAD_VALUES)
def test_user_ws_invalid_amount_keeps_lock(tmp_path, monkeypatch, side, field, bad):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    deltas = _ws(rt, {"event_type": "order", "id": "o", "status": "matched",
                      "size_matched": "5", field: bad})
    assert deltas == []
    _assert_locked_unknown(rt, calls)


@pytest.mark.parametrize("side", ["BUY", "SELL"])
@pytest.mark.parametrize("field", ["making_amount", "taking_amount"])
def test_user_ws_cancel_zero_with_invalid_amount_is_not_rejection(tmp_path, monkeypatch, side, field):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    deltas = _ws(rt, {"event_type": "order", "id": "o", "status": "canceled",
                      "size_matched": "0", field: "nan"})
    assert deltas == []
    _assert_locked_unknown(rt, calls)


# ------------------------------------------------------------------ REST detail


@pytest.mark.parametrize("side", ["BUY", "SELL"])
@pytest.mark.parametrize("status", ["live", "matched"] + TERMINAL_STATUSES)
@pytest.mark.parametrize("bad", BAD_VALUES)
def test_rest_detail_invalid_size_keeps_lock(tmp_path, monkeypatch, side, status, bad):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    assert _rest(rt, {"id": "o", "status": status, "size_matched": bad}) is False
    _assert_locked_unknown(rt, calls)


@pytest.mark.parametrize("side", ["BUY", "SELL"])
@pytest.mark.parametrize("field", ["making_amount", "taking_amount"])
@pytest.mark.parametrize("bad", BAD_VALUES)
def test_rest_detail_invalid_amount_keeps_lock(tmp_path, monkeypatch, side, field, bad):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    assert _rest(rt, {"id": "o", "status": "matched", "size_matched": "5", field: bad}) is False
    _assert_locked_unknown(rt, calls)


@pytest.mark.parametrize("side", ["BUY", "SELL"])
@pytest.mark.parametrize("status", ["unmatched", "rejected", "unfilled", "failed", "invalid"])
def test_rest_detail_zero_fill_status_without_size_keeps_lock(tmp_path, monkeypatch, side, status):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    assert _rest(rt, {"id": "o", "status": status}) is False
    _assert_locked_unknown(rt, calls)


@pytest.mark.parametrize("side", ["BUY", "SELL"])
@pytest.mark.parametrize("bad", BAD_VALUES)
def test_missing_tracked_order_detail_invalid_keeps_lock(tmp_path, monkeypatch, side, bad):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    rt.executor = SimpleNamespace(
        fetch_order_detail=lambda o: {"id": o, "status": "canceled", "size_matched": bad},
        fetch_official_fill_amounts=None,
    )
    asyncio.run(rt._resolve_missing_tracked_orders([]))
    _assert_locked_unknown(rt, calls)


# ------------------------------------------------------------------ recovery


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_later_valid_event_after_invalid_is_booked(tmp_path, monkeypatch, side):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    _ws(rt, {"event_type": "order", "id": "o", "status": "canceled", "size_matched": "nan"})
    assert _rest(rt, {"id": "o", "status": "canceled", "size_matched": -1}) is False
    _assert_locked_unknown(rt, calls)
    if side == "BUY":
        _ws(rt, {"event_type": "order", "id": "o", "status": "matched", "size_matched": "5",
                 "making_amount": "2.5", "taking_amount": "5"})
        assert rt.fills.ledger_booked("o") == pytest.approx(5.0)
        assert float(rt.strategy.ledger.cash) == pytest.approx(997.5)
    else:
        # Valid official detail with explicit zero + canceled still resolves later.
        assert _rest(rt, {"id": "o", "status": "canceled", "size_matched": "0"}) is True
        assert rt.fills.orders["o"].terminal is True


# ------------------------------------------------------------------ REST snapshot


@pytest.mark.parametrize("side", ["BUY", "SELL"])
@pytest.mark.parametrize("bad", ["nan", "inf", -1, "bad"])
def test_rest_snapshot_row_invalid_does_not_pollute_tracker(tmp_path, monkeypatch, side, bad):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    row = {"id": "o", "status": "live", "size_matched": bad}
    assert rt.fills.apply_rest_order(dict(row)) == []
    out = adopt_open_entry_orders([dict(row)], strategy=rt.strategy, markets={}, tracker=rt.fills)
    assert len(out) == 1
    assert out[0]["deltas"] == []
    t = rt.fills.orders["o"]
    assert t.booked_size == 0.0
    assert t.terminal is False
    assert "m" in rt.fills.in_flight_market_keys()


# ------------------------------------------------------------------ regressions


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_user_ws_explicit_zero_cancel_still_rejects(tmp_path, monkeypatch, side):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    deltas = _ws(rt, {"event_type": "order", "id": "o", "status": "canceled", "size_matched": "0"})
    assert len(deltas) == 1 and deltas[0].rejected and deltas[0].terminal
    assert rt.fills.orders["o"].terminal is True
    assert len(calls) == 1


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_rest_explicit_zero_cancel_still_terminates(tmp_path, monkeypatch, side):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    assert _rest(rt, {"id": "o", "status": "canceled", "size_matched": "0"}) is True
    t = rt.fills.orders["o"]
    assert t.terminal is True and t.final_done is True
    assert "m" not in rt._unknown_submission_keys()
    assert "m" not in rt._submitting_set()


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_valid_matched_fill_still_books(tmp_path, monkeypatch, side):
    if side == "SELL":
        pytest.skip("SELL booking needs an existing position; covered by existing suite")
    rt, calls = _setup(tmp_path, monkeypatch, side)
    _ws(rt, {"event_type": "order", "id": "o", "status": "matched", "size_matched": "5",
             "making_amount": "2.5", "taking_amount": "5"})
    assert rt.fills.ledger_booked("o") == pytest.approx(5.0)


def test_place_response_guards_from_0326_still_hold():
    buy = OrderIntent(token_id="t", side=Side.BUY, price=0.5, size=5, kind="second_leg", fak=True, max_price=0.5)
    sell = OrderIntent(token_id="t", side=Side.SELL, price=0.35, size=5, kind="unwind", fak=True, min_price=0.35)
    unknown = [
        (buy, {"status": "matched", "filled_size": 5, "taking_amount": 4, "making_amount": 2, "fak": True}),
        (buy, {"status": "canceled", "filled_size": 0, "taking_amount": 0, "making_amount": 2.5}),
        (buy, {"status": "unfilled", "filled_size": 0, "taking_amount": 0, "making_amount": 2.5}),
        (buy, {"success": False, "errorMsg": "no orders found to match with FAK order", "making_amount": 2.5}),
        (sell, {"status": "canceled", "filled_size": 0, "taking_amount": 1.75, "making_amount": 0}),
        (buy, {"filled_size": -1, "taking_amount": 0, "making_amount": 0}),
        (buy, {"filled_size": "bad", "taking_amount": 0, "making_amount": 0}),
        (buy, {"filled_size": "nan", "taking_amount": 0, "making_amount": 0}),
        (buy, {"filled_size": "inf", "taking_amount": 0, "making_amount": 0}),
    ]
    for intent, payload in unknown:
        r = interpret_execution(dict(payload), intent)
        assert "execution_result_unknown" in str(r.reason), (payload, r)
    ok = interpret_execution({"status": "matched", "filled_size": 5, "taking_amount": 5,
                              "making_amount": 2.5, "fak": True}, buy)
    assert ok.filled is True and ok.filled_size == 5.0
    zero = interpret_execution({"filled_size": 0, "taking_amount": 0, "making_amount": 0}, buy)
    assert zero.filled is False and "execution_result_unknown" not in str(zero.reason)


# ------------------------------------------------------------------ last defense


@pytest.mark.parametrize("side", ["BUY", "SELL"])
@pytest.mark.parametrize("bad", [float("inf"), float("nan"), float("-inf"), -1, "bad"])
def test_unconfirmed_and_reserve_last_defense(tmp_path, monkeypatch, side, bad):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    intent, info = _mk(side)
    info = dict(info, market_key="m")
    assert rt._conservative_fill_reserve(info, intent, bad) is None
    rt._defer_unconfirmed_fill(info, intent, bad, order_id="o")
    rt._defer_unconfirmed_fill(info, intent, 1.0, order_id="o", cumulative_size=bad)
    assert rt._unconfirmed_fills == []
    assert "m" in rt._in_flight_market_keys_now()


def test_reserve_valid_buy_unchanged(tmp_path, monkeypatch):
    rt, calls = _setup(tmp_path, monkeypatch, "BUY")
    intent, info = _mk("BUY")
    assert float(rt._conservative_fill_reserve(dict(info, market_key="m"), intent, 5.0)) == pytest.approx(2.5)
    rt._defer_unconfirmed_fill(dict(info, market_key="m"), intent, 5.0, order_id="o")
    assert len(rt._unconfirmed_fills) == 1
    assert math.isclose(float(rt._unconfirmed_fills[0]["filled_size"]), 5.0)
