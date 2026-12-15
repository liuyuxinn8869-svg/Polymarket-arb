"""Regression tests for the Kimi review of the 0730 ready version, 2026-12-13.

1. After on_filled succeeds, risk.record/reconcile I/O failure must not leave
   tracker behind the ledger (no double-booking on retry/restart/user replay).
2. Place-response path catches generic Exception like the user channel.
3. Special RuntimeError (defer/not incremental) with booking_rollback=partial
   must fail-closed, not create an auto-retryable unconfirmed.
4. Position cost is not prorated when current_size != total_size.
5. fail_closed after post-booking risk failure is persisted across restart.
"""
from __future__ import annotations

import asyncio
import json
from decimal import Decimal
from pathlib import Path

import pytest

import config as config_mod
from arb_strategy import ArbStrategy
from execution import OrderIntent, Side
from test_kimi_0103_followup_20261213_fixes import _rt_bare
from state_io import uninstall_async_print

pytest.importorskip("polymarket", reason="real polymarket-client required")


@pytest.fixture(autouse=True)
def _restore_print_and_cfg(monkeypatch):
    # Keep global cfg.dry_run from leaking into later collected tests.
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    yield
    uninstall_async_print()


EVENT = {
    "event_type": "order", "id": "o", "status": "matched",
    "size_matched": "5", "original_size": "5", "price": "0.40", "side": "BUY",
    "asset_id": "tok-fake-up", "making_amount": "2.00", "taking_amount": "5",
}


def _mk(tmp: Path):
    rt = _rt_bare(tmp, dry_run=False)
    rt.markets = {}
    rt._eval_lock = asyncio.Lock()
    rt._flush_persister = lambda force=False: asyncio.sleep(0)
    rt._offload_enabled = lambda: False
    intent = OrderIntent(
        token_id="tok-fake-up", side=Side.BUY, price=0.40, size=5,
        kind="first_leg", fak=True,
    )
    info = {
        "kind": "first_leg", "market_key": "m", "filled_side": "Up",
        "other_side": "Down", "shares": "5", "price": "0.40", "fee": "0",
    }
    rt.fills.register("o", intent, info, booked_size=0.0)
    rt.executor.fetch_official_fill_amounts = lambda oid, intent=None: None
    return rt, intent, info


def _st(rt):
    tr = rt.fills.orders.get("o")
    p = rt.strategy.ledger.positions.get("m")
    return {
        "pos_up": float(p.up) if p else 0.0,
        "cash": Decimal(str(rt.strategy.ledger.cash)),
        "booked_size": getattr(tr, "booked_size", None),
        "ledger_booked_size": getattr(tr, "ledger_booked_size", None),
        "terminal": getattr(tr, "terminal", None),
        "final_done": getattr(tr, "final_done", None),
        "unconfirmed": len(rt._unconfirmed_fills),
        "fail_closed": bool(rt.strategy.trading_fail_closed()),
        "block_second": bool(getattr(rt.strategy, "_block_new_second_legs", False)),
    }


def _boom_risk(rt, which: str):
    def boom(*a, **k):
        raise OSError(f"disk full in risk.{which}")
    setattr(rt.risk, which, boom)


@pytest.mark.parametrize("which", ["record", "reconcile"])
def test_user_channel_risk_io_after_booking_no_double(tmp_path, which):
    rt, intent, info = _mk(tmp_path)
    _boom_risk(rt, which)
    deltas = rt.fills.apply_message(dict(EVENT))
    rt._book_user_deltas(deltas)
    s = _st(rt)
    assert s["pos_up"] == 5.0
    assert s["cash"] == Decimal("998")
    assert float(s["ledger_booked_size"] or 0) == 5.0
    assert s["unconfirmed"] == 0
    assert s["fail_closed"] is True
    assert s["block_second"] is True
    d2 = rt.fills.apply_message(dict(EVENT))
    rt._book_user_deltas(d2)
    s2 = _st(rt)
    assert s2["pos_up"] == 5.0
    assert s2["cash"] == Decimal("998")
    assert float(s2["ledger_booked_size"] or 0) == 5.0


@pytest.mark.parametrize("which", ["record", "reconcile"])
def test_unconfirmed_retry_risk_io_no_double_after_restart(tmp_path, which):
    rt, intent, info = _mk(tmp_path / "live")
    state_path = tmp_path / "a.json"
    rt.strategy.state_path = str(state_path)
    ev = dict(EVENT)
    ev.pop("making_amount")
    ev.pop("taking_amount")
    rt._book_user_deltas(rt.fills.apply_message(ev))
    assert len(rt._unconfirmed_fills) == 1
    rt.executor.fetch_official_fill_amounts = (
        lambda oid, intent=None: {"making_amount": 2.0, "taking_amount": 5.0}
    )
    _boom_risk(rt, which)
    rt._retry_unconfirmed_fills()
    s = _st(rt)
    assert s["pos_up"] == 5.0
    assert s["cash"] == Decimal("998")
    assert float(s["ledger_booked_size"] or 0) == 5.0
    assert s["unconfirmed"] == 0
    assert s["fail_closed"] is True
    rt.risk.record = lambda *a, **k: None
    rt.risk.reconcile = lambda *a, **k: None
    rt._retry_unconfirmed_fills()
    assert _st(rt)["pos_up"] == 5.0
    assert _st(rt)["cash"] == Decimal("998")
    saved = json.loads(state_path.read_text(encoding="utf-8"))
    assert saved.get("fail_closed_reasons")
    assert len(saved.get("unconfirmed_fills") or []) == 0
    rt2 = _rt_bare(tmp_path / "restart", dry_run=False)
    rt2.strategy = ArbStrategy.load(rt2.strategy.cfg, str(state_path))
    rt2.markets = {}
    rt2._eval_lock = asyncio.Lock()
    rt2._flush_persister = lambda force=False: asyncio.sleep(0)
    rt2._offload_enabled = lambda: False
    rt2._unconfirmed_fills = rt2._restore_unconfirmed_fills()
    rt2.executor.fetch_official_fill_amounts = (
        lambda oid, intent=None: {"making_amount": 2.0, "taking_amount": 5.0}
    )
    assert rt2.strategy.trading_fail_closed() is True
    assert float(rt2.strategy.ledger.positions["m"].up) == 5.0
    assert Decimal(str(rt2.strategy.ledger.cash)) == Decimal("998")
    rt2._retry_unconfirmed_fills()
    assert float(rt2.strategy.ledger.positions["m"].up) == 5.0
    assert Decimal(str(rt2.strategy.ledger.cash)) == Decimal("998")


@pytest.mark.parametrize("which", ["record", "reconcile"])
def test_place_response_risk_io_caller_no_double(tmp_path, which):
    async def body():
        rt, intent, info = _mk(tmp_path)
        rt.fills.orders.pop("o", None)
        rt._mark_order_submitting("m")
        _boom_risk(rt, which)
        resp = {
            "ok": True, "order_id": "o", "status": "matched",
            "making_amount": "2.00", "taking_amount": "5",
            "filled_size": 5, "fak": True,
        }
        hold = True
        caught = None
        try:
            try:
                keep = await rt._handle_place_response("m", dict(info), intent, resp)
                if keep:
                    hold = False
            finally:
                if hold:
                    hold = False
                    if "m" not in rt._unknown_submission_keys():
                        rt._clear_order_submitting("m")
        except Exception as e:  # noqa: BLE001
            caught = e
            rt.strategy.on_rejected(info, intent, reason=str(e))
        assert caught is None
        s = _st(rt)
        assert s["pos_up"] == 5.0
        assert s["cash"] == Decimal("998")
        assert float(s["ledger_booked_size"] or 0) == 5.0
        assert s["unconfirmed"] == 0
        assert s["fail_closed"] is True
        rt.risk.record = lambda *a, **k: None
        rt.risk.reconcile = lambda *a, **k: None
        d = rt.fills.apply_message(dict(EVENT))
        rt._book_user_deltas(d)
        s2 = _st(rt)
        assert s2["pos_up"] == 5.0
        assert s2["cash"] == Decimal("998")

    asyncio.run(body())


def test_place_response_generic_oserror_to_unconfirmed(tmp_path):
    async def body():
        rt, intent, info = _mk(tmp_path)
        rt.fills.orders.pop("o", None)
        rt._mark_order_submitting("m")

        def boom_filled(*a, **k):
            err = OSError("disk full mid booking")
            err.booking_rollback = "rolled_back"
            raise err

        rt._call_on_filled_atomic = boom_filled
        resp = {
            "ok": True, "order_id": "o", "status": "matched",
            "making_amount": "2.00", "taking_amount": "5",
            "filled_size": 5, "fak": True,
        }
        keep = await rt._handle_place_response("m", dict(info), intent, resp)
        assert keep is False
        assert len(rt._unconfirmed_fills) == 1
        assert Decimal(str(rt.strategy.ledger.cash)) == Decimal("1000")
        assert rt.fills.ledger_booked("o") == 0.0

    asyncio.run(body())


def test_place_response_partial_generic_fail_closed(tmp_path):
    async def body():
        rt, intent, info = _mk(tmp_path)
        rt.fills.orders.pop("o", None)

        def boom_filled(*a, **k):
            rt.strategy.ledger.cash = Decimal("1")
            err = OSError("partial book")
            err.booking_rollback = "partial"
            raise err

        rt._call_on_filled_atomic = boom_filled
        resp = {
            "ok": True, "order_id": "o", "status": "matched",
            "making_amount": "2.00", "taking_amount": "5",
            "filled_size": 5, "fak": True,
        }
        await rt._handle_place_response("m", dict(info), intent, resp)
        assert rt.strategy.trading_fail_closed() is True
        assert len(rt._unconfirmed_fills) == 0 or any(
            x.get("needs_recovery") for x in rt._unconfirmed_fills
        )

    asyncio.run(body())


@pytest.mark.parametrize("path", ["user", "retry", "place"])
def test_defer_with_partial_does_not_auto_retry(tmp_path, path):
    async def body():
        rt, intent, info = _mk(tmp_path)

        def boom(*a, **k):
            rt.strategy.ledger.cash = Decimal("1")
            err = RuntimeError("defer unconfirmed: simulated")
            err.booking_rollback = "partial"
            raise err

        rt._call_on_filled_atomic = boom
        if path == "user":
            rt._book_user_deltas(rt.fills.apply_message(dict(EVENT)))
            assert rt.strategy.trading_fail_closed() is True
            assert len(rt._unconfirmed_fills) == 0
        elif path == "retry":
            rt2, intent2, info2 = _mk(tmp_path / "seed")
            ev = dict(EVENT)
            ev.pop("making_amount")
            ev.pop("taking_amount")
            rt2._book_user_deltas(rt2.fills.apply_message(ev))
            item = dict(rt2._unconfirmed_fills[0])
            rt._unconfirmed_fills = [item]
            rt.fills.register("o", intent, info, booked_size=0.0)
            rt.executor.fetch_official_fill_amounts = (
                lambda oid, intent=None: {"making_amount": 2.0, "taking_amount": 5.0}
            )
            rt._call_on_filled_atomic = boom
            rt._retry_unconfirmed_fills()
            assert rt.strategy.trading_fail_closed() is True
            assert len(rt._unconfirmed_fills) == 1
            assert rt._unconfirmed_fills[0].get("needs_recovery") is True
        else:
            rt.fills.orders.pop("o", None)
            resp = {
                "ok": True, "order_id": "o", "status": "matched",
                "making_amount": "2.00", "taking_amount": "5",
                "filled_size": 5, "fak": True,
            }
            await rt._handle_place_response("m", dict(info), intent, resp)
            assert rt.strategy.trading_fail_closed() is True
            assert len(rt._unconfirmed_fills) == 0

    asyncio.run(body())


def test_fail_closed_persisted_and_restored(tmp_path):
    rt, _, _ = _mk(tmp_path)
    path = tmp_path / "s.json"
    rt.strategy.state_path = str(path)
    rt.strategy.fail_closed("账本已入账但风险状态写盘失败（OSError: disk）")
    rt.strategy.block_new_second_legs("账本已入账但风险状态写盘失败（OSError: disk）")
    rt.strategy.save_state()
    data = json.loads(path.read_text(encoding="utf-8"))
    assert data.get("fail_closed_reasons")
    assert data.get("block_new_second_legs") is True
    loaded = ArbStrategy.load(rt.strategy.cfg, str(path))
    assert loaded.trading_fail_closed() is True
    assert loaded._block_new_second_legs is True
