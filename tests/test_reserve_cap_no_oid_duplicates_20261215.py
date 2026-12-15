"""2026-12-15: unconfirmed buy reserve capped at the submitted FAK USDC amount,
checked matched place amounts saved on records without an order id, and
duplicate qualified matched records accepted only when amounts are identical.
"""
from __future__ import annotations

import asyncio
import json
from decimal import Decimal
from types import SimpleNamespace

import pytest

import config as config_mod
from arb_strategy import ArbStrategy
from execution import OrderIntent, Side
from test_kimi_0103_followup_20261213_fixes import _rt_bare
from state_io import uninstall_async_print


KEY = "eth-5m:reserve-cap"


class _Off:
    def __enter__(self):
        self.prev = config_mod.cfg.dry_run
        config_mod.cfg.dry_run = False
        return self

    def __exit__(self, *a):
        config_mod.cfg.dry_run = self.prev
        uninstall_async_print()


def _rt(tmp_path):
    rt = _rt_bare(tmp_path, dry_run=False)
    rt._lookup_official_fill_amounts = lambda oid, _intent: {
        "making_amount": None, "taking_amount": None,
    }
    return rt


def _first_leg(size=5.57, price=0.34, fee="0.01250", shares=None):
    info = {
        "kind": "first_leg", "market_key": KEY,
        "filled_side": "Up", "other_side": "Down",
        "shares": str(shares if shares is not None else size),
        "price": str(price), "fee": str(fee),
    }
    intent = OrderIntent(
        token_id="up-token", side=Side.BUY, price=price, size=size,
        kind="first_leg", fak=True, max_price=price, tick_size=0.01,
    )
    return info, intent


def _reserved(rt):
    return Decimal(str(rt.strategy._reserved_cash))


# ------------------------------------------------------------- 1 reserve cap


def test_overfilled_first_leg_reserve_is_capped_at_submitted_amount(tmp_path):
    with _Off():
        rt = _rt(tmp_path)
        # 5.57 x 0.34 = 1.8938 -> submitted 1.89; filled 189 shares.
        info, intent = _first_leg()
        rt._defer_unconfirmed_fill(info, intent, 189.0, order_id="o-over")
        assert len(rt._unconfirmed_fills) == 1
        assert _reserved(rt) == Decimal("1.89")


def test_four_known_overfills_reserve_equals_submitted_amounts(tmp_path):
    cases = [
        (5.75, 0.56, 40.25, "0.07084", "3.22"),
        (5.0, 0.26, 5.652174, "0.04810", "1.30"),
        (5.57, 0.34, 189.0, "0.01250", "1.89"),
        (5.57, 0.19, 10.5, "0.00857", "1.05"),
    ]
    with _Off():
        for i, (size, price, filled, fee, submitted) in enumerate(cases):
            rt = _rt(tmp_path / str(i)) if (tmp_path / str(i)).mkdir() is None else None
            info, intent = _first_leg(size=size, price=price, fee=fee)
            got = rt._conservative_fill_reserve(info, intent, filled)
            assert Decimal(str(got)) == Decimal(submitted), (i, got)


def test_second_leg_cap_uses_amount_price_basis(tmp_path):
    with _Off():
        rt = _rt(tmp_path)
        intent = OrderIntent(
            token_id="down-token", side=Side.BUY, price=0.59, size=10,
            kind="second_leg", fak=True, max_price=0.59, amount_price=0.51,
            tick_size=0.01,
        )
        info = {"kind": "second_leg", "market_key": KEY, "filled_side": "Down",
                "other_side": "Up", "shares": "10", "price": "0.59", "fee": "0.1"}
        # submitted = 10 x 0.51 = 5.10; conservative = 30 x 0.59 + fee > 5.10
        got = rt._conservative_fill_reserve(info, intent, 30.0)
        assert Decimal(str(got)) == Decimal("5.10")


def test_reserve_below_submitted_amount_is_unchanged(tmp_path):
    with _Off():
        rt = _rt(tmp_path)
        info, intent = _first_leg(size=10, price=0.5, fee="0")
        got = rt._conservative_fill_reserve(info, intent, 2.0)
        assert Decimal(str(got)) == Decimal("1.0")


def test_sell_unwind_still_reserves_nothing(tmp_path):
    with _Off():
        rt = _rt(tmp_path)
        intent = OrderIntent(token_id="up-token", side=Side.SELL, price=0.35, size=5,
                             kind="unwind", fak=True, min_price=0.35)
        info = {"kind": "unwind", "market_key": KEY, "shares": "5", "price": "0.35", "fee": "0"}
        assert rt._conservative_fill_reserve(info, intent, 50.0) is None


def test_uncalculable_submitted_amount_keeps_conservative_reserve(tmp_path):
    with _Off():
        rt = _rt(tmp_path)
        # Not a FAK buy: submitted USDC amount is not defined -> old formula.
        info, intent = _first_leg(size=5.57, price=0.34, fee="0")
        intent.fak = False
        got = rt._conservative_fill_reserve(info, intent, 189.0)
        assert Decimal(str(got)) == Decimal("189") * Decimal("0.34")
        # Invalid size on the intent: cannot compute -> old formula, not zero.
        info2, intent2 = _first_leg(size=5.57, price=0.34, fee="0")
        intent2.size = "bad"
        got2 = rt._conservative_fill_reserve(info2, intent2, 189.0)
        assert got2 is not None and Decimal(str(got2)) == Decimal("189") * Decimal("0.34")


# ------------------------------------------------ 2 no order id, saved amounts


def _place(rt, resp, info, intent):
    return asyncio.run(rt._handle_place_response(KEY, info, intent, resp))


def _fail_booking_once(rt, monkeypatch):
    """Make the first on_filled fail with a rolled-back ledger (defer path)."""
    orig = rt.strategy.on_filled

    def boom(*a, **k):
        err = RuntimeError("simulated booking failure")
        err.booking_rollback = "rolled_back"
        raise err

    monkeypatch.setattr(rt.strategy, "on_filled", boom)
    return orig


def test_no_order_id_matched_response_saved_and_booked_on_retry(tmp_path, monkeypatch):
    with _Off():
        rt = _rt(tmp_path)
        info, intent = _first_leg()
        cash_before = rt.strategy.ledger.cash
        orig = _fail_booking_once(rt, monkeypatch)
        resp = {"ok": True, "status": "matched", "making_amount": "1.89",
                "taking_amount": "189", "fak": True, "filled_size": 189.0}
        _place(rt, resp, info, intent)
        assert len(rt._unconfirmed_fills) == 1
        item = rt._unconfirmed_fills[0]
        assert not item.get("order_id")
        assert item.get("checked_place_amounts") == {"making": "1.89", "taking": "189"}
        assert _reserved(rt) == Decimal("1.89")
        # Persisted form keeps the checked amounts.
        saved = rt.strategy._json_safe_unconfirmed(rt._unconfirmed_fills)
        assert saved[0]["checked_place_amounts"] == {"making": "1.89", "taking": "189"}
        monkeypatch.setattr(rt.strategy, "on_filled", orig)
        rt._retry_unconfirmed_fills()
        assert rt._unconfirmed_fills == []
        assert rt.strategy.ledger.cash == cash_before - Decimal("1.89")
        assert rt.strategy.ledger.positions[KEY].up == Decimal("189")
        assert _reserved(rt) == 0


@pytest.mark.parametrize("resp", [
    # not matched
    {"ok": True, "status": "live", "making_amount": "1.89", "taking_amount": "189",
     "fak": True, "filled_size": 189.0},
    # amounts unusable
    {"ok": True, "status": "matched", "making_amount": None, "taking_amount": "189",
     "fak": True, "filled_size": 189.0},
    # share side disagrees with filled size
    {"ok": True, "status": "matched", "making_amount": "1.89", "taking_amount": "100",
     "fak": True, "filled_size": 189.0},
])
def test_no_order_id_unqualified_response_not_saved_and_not_booked(tmp_path, monkeypatch, resp):
    with _Off():
        rt = _rt(tmp_path)
        info, intent = _first_leg()
        cash_before = rt.strategy.ledger.cash

        async def fake_offload(name, timeout, fn, *a, **k):
            return True, (None, None)

        monkeypatch.setattr(rt, "_offload_bounded", fake_offload, raising=False)
        _place(rt, dict(resp), info, intent)
        for item in rt._unconfirmed_fills:
            assert "checked_place_amounts" not in item
        rt._retry_unconfirmed_fills()
        assert rt.strategy.ledger.cash == cash_before
        assert rt.strategy.ledger.positions.get(KEY) is None


def test_saved_amounts_rechecked_on_retry_share_mismatch_not_booked(tmp_path):
    with _Off():
        rt = _rt(tmp_path)
        info, intent = _first_leg()
        cash_before = rt.strategy.ledger.cash
        rt._defer_unconfirmed_fill(info, intent, 189.0, order_id=None)
        # Tampered / stale saved amounts whose share side is not the target.
        rt._unconfirmed_fills[0]["checked_place_amounts"] = {"making": "1.89", "taking": "100"}
        rt._retry_unconfirmed_fills()
        assert len(rt._unconfirmed_fills) == 1
        assert rt.strategy.ledger.cash == cash_before


def test_saved_amounts_do_not_book_when_market_or_side_unknown(tmp_path):
    with _Off():
        rt = _rt(tmp_path)
        info, intent = _first_leg()
        cash_before = rt.strategy.ledger.cash
        bad_info = {"kind": "first_leg", "market_key": "", "shares": "5.57",
                    "price": "0.34", "fee": "0.01250"}
        intent_unknown = OrderIntent(
            token_id="unmapped-token", side=Side.BUY, price=0.34, size=5.57,
            kind="first_leg", fak=True, max_price=0.34, tick_size=0.01,
        )
        resp = {"ok": True, "status": "matched", "making_amount": "1.89",
                "taking_amount": "189", "fak": True}
        rt._defer_unconfirmed_fill(bad_info, intent_unknown, 189.0, order_id=None,
                                   place_resp=resp)
        assert len(rt._unconfirmed_fills) == 1
        rt._retry_unconfirmed_fills()
        assert rt.strategy.ledger.cash == cash_before
        assert len(rt._unconfirmed_fills) == 1


# --------------------------------------------- 3 duplicate qualified records


def _write_orders(rt, rows):
    path = rt.strategy._orders_log_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps(r) + "\n")


def _row(oid, making, taking, status="matched"):
    return {"kind": "first_leg", "side": "BUY", "response": {
        "ok": True, "status": status, "order_id": oid,
        "making_amount": making, "taking_amount": taking, "filled_size": float(taking),
    }}


def _deferred_with_oid(rt, oid="o-dup"):
    info, intent = _first_leg()
    rt._defer_unconfirmed_fill(info, intent, 189.0, order_id=oid)
    return intent


def test_duplicate_identical_matched_records_book(tmp_path):
    with _Off():
        rt = _rt(tmp_path)
        cash_before = rt.strategy.ledger.cash
        _deferred_with_oid(rt)
        _write_orders(rt, [_row("o-dup", "1.89", "189"), _row("o-dup", "1.89", "189"),
                          _row("o-dup", 1.89, 189)])
        rt._retry_unconfirmed_fills()
        assert rt._unconfirmed_fills == []
        assert rt.strategy.ledger.cash == cash_before - Decimal("1.89")
        assert _reserved(rt) == 0


def test_duplicate_different_matched_records_do_not_book(tmp_path):
    with _Off():
        rt = _rt(tmp_path)
        cash_before = rt.strategy.ledger.cash
        _deferred_with_oid(rt)
        _write_orders(rt, [_row("o-dup", "1.89", "189"), _row("o-dup", "1.80", "189")])
        rt._retry_unconfirmed_fills()
        assert len(rt._unconfirmed_fills) == 1
        assert rt.strategy.ledger.cash == cash_before
        assert _reserved(rt) == Decimal("1.89")


def test_single_record_still_books_and_unqualified_duplicates_ignored(tmp_path):
    with _Off():
        rt = _rt(tmp_path)
        cash_before = rt.strategy.ledger.cash
        intent = _deferred_with_oid(rt)
        _write_orders(rt, [_row("o-dup", "1.89", "189"),
                          _row("o-dup", "1.00", "189", status="live"),
                          _row("o-dup", "1.00", "100")])
        assert rt._stored_matched_place_amounts("o-dup", intent, 189.0) == ("1.89", "189")
        rt._retry_unconfirmed_fills()
        assert rt._unconfirmed_fills == []
        assert rt.strategy.ledger.cash == cash_before - Decimal("1.89")
