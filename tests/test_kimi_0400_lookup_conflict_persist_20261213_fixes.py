"""Regression tests for Kimi review of the 0400 ready version, 2026-12-13.

Group 1: a later official amount lookup returning Inf (or other invalid
amounts) must never reach the ledger; the valid filled size stays unconfirmed
and the market stays locked.
Group 2: user events, REST snapshot rows, REST details and missing-order
recovery must treat contradictory share/amount fields as unknown (no booking,
no rejection, no terminal, no unlock). Amount lag that the share/amount check
already defers to unconfirmed is preserved.
Group 3: invalid persisted unconfirmed quantities / tracker counters never
crash, are never converted to zero, never deleted and never booked; the record
and market lock are kept and marked for manual / official recovery.
"""
from __future__ import annotations

import asyncio
import json
from decimal import Decimal
from types import SimpleNamespace

import pytest

import config as config_mod
from execution import (
    OrderIntent, Side, contradictory_order_fields, interpret_execution,
    official_amounts_usable, resolve_fill_amounts,
)
from test_kimi_0103_followup_20261213_fixes import _rt_bare, _cfg
from state_io import uninstall_async_print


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
    if side == "SELL":
        rt.strategy.ledger.buy("m", "Up", Decimal("5"), Decimal("0.5"), Decimal("0"))
    calls = []
    orig = rt.strategy.on_rejected

    def spy(*a, **k):
        calls.append(k.get("reason", a[2] if len(a) > 2 else None))
        return orig(*a, **k)

    rt.strategy.on_rejected = spy
    rt.executor.fetch_official_fill_amounts = lambda oid, intent=None: None
    return rt, calls


def _good(side):
    return {"making_amount": "2.5", "taking_amount": "5"} if side == "BUY" else {"making_amount": "5", "taking_amount": "1.75"}


def _bad_lookup(side):
    # cash side Inf: BUY making=inf, SELL taking=inf
    return {"making_amount": "inf", "taking_amount": "5"} if side == "BUY" else {"making_amount": "5", "taking_amount": "inf"}


def _ws(rt, msg):
    msg = dict(msg)
    msg.setdefault("event_type", "order")
    deltas = rt.fills.apply_message(msg)
    rt._book_user_deltas(deltas)
    return deltas


def _rest(rt, data):
    return asyncio.run(rt._apply_order_detail_resolution("o", data, mkey="m"))


def _pos(rt):
    p = rt.strategy.ledger.positions.get("m")
    return (float(p.up), float(getattr(p, "down", 0) or 0)) if p else (0.0, 0.0)


def _locked(rt):
    return "m" in rt._in_flight_market_keys_now()


# =========================================================== Group 1 helpers


def test_official_amounts_usable_rejects_invalid_present_amounts():
    buy, _ = _mk("BUY")
    sell, _ = _mk("SELL")
    assert official_amounts_usable(buy, "2.5", "5")
    assert official_amounts_usable(sell, "5", "1.75")
    for bad in ("inf", float("inf"), "nan", "-inf", -1, "bad", True):
        assert not official_amounts_usable(buy, bad, "5")
        assert not official_amounts_usable(buy, "2.5", bad)
        assert not official_amounts_usable(sell, bad, "1.75")
        assert not official_amounts_usable(sell, "5", bad)


def test_resolve_fill_amounts_drops_invalid_lookup():
    buy, _ = _mk("BUY")
    m, t = resolve_fill_amounts(buy, None, None, lookup=lambda o, i: {"making_amount": "inf", "taking_amount": "5"},
                                order_id="o", lookup_attempts=1)
    assert m is None and t is None
    # increment after subtracting booked amounts: cumulative 2 < booked 3 -> negative
    m, t = resolve_fill_amounts(buy, None, None, lookup=lambda o, i: {"making_amount": "2", "taking_amount": "5"},
                                order_id="o", booked_making=3.0, lookup_attempts=1)
    assert not official_amounts_usable(buy, m, t)
    # valid lookup still resolves
    m, t = resolve_fill_amounts(buy, None, None, lookup=lambda o, i: _good("BUY"), order_id="o", lookup_attempts=1)
    assert float(m) == pytest.approx(2.5)


# =========================================================== Group 1


@pytest.mark.parametrize("side", ["BUY", "SELL"])
@pytest.mark.parametrize("entry", ["ws", "rest"])
def test_lookup_inf_keeps_unconfirmed_and_lock(tmp_path, monkeypatch, side, entry):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    rt.executor.fetch_official_fill_amounts = lambda oid, intent=None: _bad_lookup(side)
    msg = {"id": "o", "status": "matched", "size_matched": "5"}
    if entry == "ws":
        _ws(rt, msg)
    else:
        _rest(rt, msg)
    t = rt.fills.orders["o"]
    assert [x.get("filled_size") for x in rt._unconfirmed_fills] == [5.0]
    assert rt.fills.ledger_booked("o") == 0.0
    assert float(rt.strategy.ledger.cash) == pytest.approx(1000.0 if side == "BUY" else 997.5)
    assert _locked(rt)
    if entry == "ws":
        assert t.terminal is False
    # later good lookup books normally
    rt.executor.fetch_official_fill_amounts = lambda oid, intent=None: _good(side)
    rt._retry_unconfirmed_fills()
    assert rt.fills.ledger_booked("o") == pytest.approx(5.0)
    assert rt._unconfirmed_fills == []


@pytest.mark.parametrize("side", ["BUY", "SELL"])
@pytest.mark.parametrize("bad", [
    {"making_amount": "inf", "taking_amount": "inf"},
    ("inf", "5"), (5, "inf"),
    {"making_amount": "nan", "taking_amount": "5"},
    {"making_amount": "-1", "taking_amount": "5"},
    {"making_amount": "bad", "taking_amount": "5"},
])
def test_lookup_other_invalid_amounts_stay_unconfirmed(tmp_path, monkeypatch, side, bad):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    rt.executor.fetch_official_fill_amounts = lambda oid, intent=None: bad
    _ws(rt, {"id": "o", "status": "matched", "size_matched": "5"})
    assert rt.fills.ledger_booked("o") == 0.0
    assert len(rt._unconfirmed_fills) == 1
    assert _locked(rt)


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_unconfirmed_retry_lookup_inf_no_exception(tmp_path, monkeypatch, side):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    _ws(rt, {"id": "o", "status": "matched", "size_matched": "5"})
    assert len(rt._unconfirmed_fills) == 1
    rt.executor.fetch_official_fill_amounts = lambda oid, intent=None: _bad_lookup(side)
    rt._retry_unconfirmed_fills()
    asyncio.run(rt._retry_unconfirmed_fills_async())
    assert len(rt._unconfirmed_fills) == 1
    assert rt.fills.ledger_booked("o") == 0.0
    assert _locked(rt)
    rt.executor.fetch_official_fill_amounts = lambda oid, intent=None: _good(side)
    rt._retry_unconfirmed_fills()
    assert rt.fills.ledger_booked("o") == pytest.approx(5.0)


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_lookup_good_control_still_books(tmp_path, monkeypatch, side):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    rt.executor.fetch_official_fill_amounts = lambda oid, intent=None: _good(side)
    _ws(rt, {"id": "o", "status": "matched", "size_matched": "5"})
    assert rt.fills.ledger_booked("o") == pytest.approx(5.0)


# =========================================================== Group 2

BUY_A1 = {"status": "canceled", "size_matched": "0", "filled_size": "4", "making_amount": "2", "taking_amount": "4"}
BUY_A2 = {"status": "canceled", "size_matched": "0", "making_amount": "2.5", "taking_amount": "0"}
BUY_A3 = {"status": "canceled", "size_matched": "0", "taking_amount": "4"}
BUY_B1 = {"status": "matched", "size_matched": "5", "filled_size": "4", "making_amount": "2.5", "taking_amount": "5"}
SELL_A1 = {"status": "canceled", "size_matched": "0", "filled_size": "4", "making_amount": "4", "taking_amount": "1.4"}
SELL_A2 = {"status": "canceled", "size_matched": "0", "making_amount": "0", "taking_amount": "1.4"}
SELL_A3 = {"status": "canceled", "size_matched": "0", "making_amount": "4"}
SELL_B1 = {"status": "matched", "size_matched": "5", "filled_size": "4", "making_amount": "5", "taking_amount": "1.75"}


def _conflicts(side):
    return [BUY_A1, BUY_A2, BUY_A3, BUY_B1] if side == "BUY" else [SELL_A1, SELL_A2, SELL_A3, SELL_B1]


def test_contradiction_helper():
    buy, _ = _mk("BUY")
    sell, _ = _mk("SELL")
    for p in _conflicts("BUY"):
        assert contradictory_order_fields(p, buy), p
    for p in _conflicts("SELL"):
        assert contradictory_order_fields(p, sell), p
    assert not contradictory_order_fields({"status": "canceled", "size_matched": "0"}, buy)
    assert not contradictory_order_fields({"status": "canceled", "size_matched": "0", "making_amount": "0", "taking_amount": "0"}, buy)
    assert not contradictory_order_fields({"status": "matched", "size_matched": "5", "making_amount": "2.5", "taking_amount": "5"}, buy)
    # nuance: share-side amount disagrees with applied size -> left to unconfirmed deferral
    assert not contradictory_order_fields({"status": "matched", "size_matched": "5", "filled_size": "4", "making_amount": "2", "taking_amount": "4"}, buy)
    assert not contradictory_order_fields({"status": "matched", "size_matched": "5", "making_amount": "2", "taking_amount": "4"}, buy)


def _assert_unknown_untouched(rt, calls, side):
    t = rt.fills.orders["o"]
    assert t.terminal is False
    assert t.booked_size == 0.0
    assert t.observed_making is None and t.observed_taking is None
    assert calls == []
    assert rt.fills.ledger_booked("o") == 0.0
    assert "m" in rt._unknown_submission_keys()
    assert "m" in rt._submitting_set()
    assert _locked(rt)


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_user_ws_contradiction_is_unknown(tmp_path, monkeypatch, side):
    for payload in _conflicts(side):
        rt, calls = _setup(tmp_path, monkeypatch, side)
        assert _ws(rt, {"id": "o", **payload}) == []
        _assert_unknown_untouched(rt, calls, side)
        # later consistent valid event still books
        _ws(rt, {"id": "o", "status": "matched", "size_matched": "4",
                 **({"making_amount": "2", "taking_amount": "4"} if side == "BUY" else {"making_amount": "4", "taking_amount": "1.4"})})
        assert rt.fills.ledger_booked("o") == pytest.approx(4.0)


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_rest_detail_contradiction_is_unknown(tmp_path, monkeypatch, side):
    for payload in _conflicts(side):
        rt, calls = _setup(tmp_path, monkeypatch, side)
        assert _rest(rt, {"id": "o", **payload}) is False
        _assert_unknown_untouched(rt, calls, side)
        assert _rest(rt, {"id": "o", "status": "matched", "size_matched": "4",
                          **({"making_amount": "2", "taking_amount": "4"} if side == "BUY" else {"making_amount": "4", "taking_amount": "1.4"})}) is True
        assert rt.fills.ledger_booked("o") == pytest.approx(4.0)


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_rest_snapshot_contradiction_is_unknown(tmp_path, monkeypatch, side):
    for payload in _conflicts(side):
        rt, calls = _setup(tmp_path, monkeypatch, side)
        deltas = rt.fills.apply_rest_order({"id": "o", **payload})
        assert deltas == []
        rt._book_user_deltas(deltas)
        _assert_unknown_untouched(rt, calls, side)


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_missing_order_recovery_merged_amounts_contradiction(tmp_path, monkeypatch, side):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    lookup = {"making_amount": "2", "taking_amount": "4"} if side == "BUY" else {"making_amount": "4", "taking_amount": "1.4"}
    rt.executor = SimpleNamespace(
        fetch_order_detail=lambda o: {"id": o, "status": "canceled", "size_matched": "0"},
        fetch_official_fill_amounts=lambda o, i=None: dict(lookup),
    )
    asyncio.run(rt._resolve_missing_tracked_orders([]))
    _assert_unknown_untouched(rt, calls, side)


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_unknown_recovery_detail_merged_amounts_contradiction(tmp_path, monkeypatch, side):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    lookup = {"making_amount": "2", "taking_amount": "4"} if side == "BUY" else {"making_amount": "4", "taking_amount": "1.4"}
    rt.executor = SimpleNamespace(
        fetch_order_detail=lambda o: {"id": o, "status": "canceled", "size_matched": "0"},
        fetch_official_fill_amounts=lambda o, i=None: dict(lookup),
        fetch_open_orders=None,
    )
    asyncio.run(rt._recover_unknown_submissions_after_snapshot([]))
    _assert_unknown_untouched(rt, calls, side)


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_explicit_zero_cancel_still_terminates(tmp_path, monkeypatch, side):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    assert _rest(rt, {"id": "o", "status": "canceled", "size_matched": "0"}) is True
    assert rt.fills.orders["o"].terminal is True
    assert "m" not in rt._unknown_submission_keys()
    rt, calls = _setup(tmp_path, monkeypatch, side)
    rt.executor = SimpleNamespace(
        fetch_order_detail=lambda o: {"id": o, "status": "canceled", "size_matched": "0"},
        fetch_official_fill_amounts=lambda o, i=None: None,
    )
    asyncio.run(rt._resolve_missing_tracked_orders([]))
    assert rt.fills.orders["o"].terminal is True


@pytest.mark.parametrize("side", ["BUY", "SELL"])
@pytest.mark.parametrize("entry", ["ws", "rest"])
def test_nuance_size_alias_conflict_with_lagging_share_amount_defers(tmp_path, monkeypatch, side, entry):
    rt, calls = _setup(tmp_path, monkeypatch, side)
    payload = ({"status": "matched", "size_matched": "5", "filled_size": "4", "making_amount": "2", "taking_amount": "4"}
               if side == "BUY" else
               {"status": "matched", "size_matched": "5", "filled_size": "4", "making_amount": "4", "taking_amount": "1.4"})
    if entry == "ws":
        _ws(rt, {"id": "o", **payload})
    else:
        _rest(rt, {"id": "o", **payload})
    assert rt.fills.ledger_booked("o") == 0.0
    assert [x.get("filled_size") for x in rt._unconfirmed_fills] == [5.0]
    assert _locked(rt)


# =========================================================== Group 3

def _persist_and_restart(tmp_path, monkeypatch, side, mutate, lookup):
    from arb_strategy import ArbStrategy
    rt, calls = _setup(tmp_path, monkeypatch, side)
    _ws(rt, {"id": "o", "status": "matched", "size_matched": "5"})
    rt._sync_unconfirmed_tracker_snapshot()
    items = json.loads(json.dumps(rt.strategy._json_safe_unconfirmed(rt._unconfirmed_fills)))
    assert items
    mutate(items[0])
    state = tmp_path / "persisted.json"
    saved = json.loads(state.read_text()) if state.exists() else {}
    saved["unconfirmed_fills"] = items
    state.write_text(json.dumps(saved))
    strat = ArbStrategy.load(_cfg(dry_run=False, starting_cash=1000, hold_to_settlement=False), str(state))
    rt2 = _rt_bare(tmp_path, dry_run=False)
    rt2.strategy = strat
    if side == "SELL":
        rt2.strategy.ledger.buy("m", "Up", Decimal("5"), Decimal("0.5"), Decimal("0"))
    rt2.executor.fetch_official_fill_amounts = lambda oid, intent=None: lookup
    rt2._unconfirmed_fills = rt2._restore_unconfirmed_fills()
    rt2._coalesce_unconfirmed_fills()
    return rt2


BAD_SIZES = ["inf", "nan", "-inf", -1, "bad", None, 0, float("inf")]


@pytest.mark.parametrize("side", ["BUY", "SELL"])
@pytest.mark.parametrize("bad", BAD_SIZES)
@pytest.mark.parametrize("lookup_kind", ["none", "good", "cash"])
def test_persisted_invalid_unconfirmed_kept(tmp_path, monkeypatch, side, bad, lookup_kind):
    if lookup_kind == "none":
        lookup = None
    elif lookup_kind == "good":
        lookup = _good(side)
    else:
        lookup = {"making_amount": "2.5"} if side == "BUY" else {"taking_amount": "1.75"}

    def mut(item):
        item["filled_size"] = bad
        item["cumulative_target"] = bad
        item["order_done"] = True

    rt2 = _persist_and_restart(tmp_path, monkeypatch, side, mut, lookup)
    assert len(rt2._unconfirmed_fills) == 1
    rt2._retry_unconfirmed_fills()
    assert len(rt2._unconfirmed_fills) == 1
    assert rt2._unconfirmed_fills[0].get("filled_size") == bad or (
        isinstance(bad, float) and rt2._unconfirmed_fills[0].get("filled_size") != rt2._unconfirmed_fills[0].get("filled_size")
    )
    assert rt2._unconfirmed_fills[0].get("needs_recovery") is True
    assert rt2.fills.ledger_booked("o") == 0.0
    assert rt2.fills.orders["o"].terminal is False
    assert "m" in rt2._in_flight_market_keys_now()


@pytest.mark.parametrize("tr", [
    {"booked_size": "inf"}, {"booked_size": "bad"}, {"booked_size": -1},
    {"ledger_booked_size": "inf"}, {"ledger_booked_size": "bad"},
    {"observed_making": "inf", "observed_taking": "5"}, {"observed_making": "nan"},
    {"observed_making": "bad"}, {"booked_making": "inf"},
])
def test_persisted_invalid_tracker_fields_kept(tmp_path, monkeypatch, tr):
    def mut(item):
        item.setdefault("tracker", {}).update(tr)

    rt2 = _persist_and_restart(tmp_path, monkeypatch, "BUY", mut, _good("BUY"))
    t = rt2.fills.orders.get("o")
    for fld in ("booked_size", "ledger_booked_size", "booked_making", "booked_taking", "observed_making", "observed_taking"):
        v = getattr(t, fld, None)
        if v is not None:
            assert isinstance(v, float) and v == v and v >= 0 and v != float("inf")
    rt2._retry_unconfirmed_fills()
    assert len(rt2._unconfirmed_fills) == 1
    assert rt2._unconfirmed_fills[0].get("needs_recovery") is True
    assert rt2.fills.ledger_booked("o") == 0.0
    assert "m" in rt2._in_flight_market_keys_now()


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_restart_valid_unconfirmed_still_books(tmp_path, monkeypatch, side):
    rt2 = _persist_and_restart(tmp_path, monkeypatch, side, lambda item: None, _good(side))
    rt2._retry_unconfirmed_fills()
    assert rt2.fills.ledger_booked("o") == pytest.approx(5.0)
    assert rt2._unconfirmed_fills == []


def test_place_response_guards_unchanged():
    buy, _ = _mk("BUY")
    r = interpret_execution({"success": True, **BUY_B1}, buy)
    assert not r.filled and str(r.reason).startswith("execution_result_unknown")
