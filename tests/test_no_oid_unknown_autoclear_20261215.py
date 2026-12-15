"""No-order-id unknown auto-clear after market end (2026-12-15).

Case A: exchange holding 0 and official activity has no trade for the submission.
Case B: exchange holding equals shares already booked in the ledger.
Failed query / mismatch / order-id unknown / market not ended keep the lock.
Manual confirmation path stays available.
"""
from __future__ import annotations

import asyncio
import json
import time
from types import SimpleNamespace

import pytest

import config as config_mod
from execution import LiveExecutor, OrderIntent, Side, collect_paginated_items
from polymarket_arb_paper.ledger import Position
from polymarket_arb_paper.fees import d
from test_kimi_0103_followup_20261213_fixes import _rt_bare

START = 1797265800  # 2026-12-15 00:30 Asia/Shanghai
KEY = f"sol-5m:{START}"  # ends START+300
UP, DOWN = "tok-up", "tok-down"


def _setup(tmp_path, monkeypatch, *, key=KEY, order_id=None, ledger=None,
           sizes=None, rows=None, activity_ok=True, pos_raises=False, act_raises=False):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    rt.strategy.state.token_map[key] = {"Up": UP, "Down": DOWN, "condition_id": "0xcond"}
    if ledger is not None:
        rt.strategy.ledger.positions[key] = Position(up=d(str(ledger[0])), down=d(str(ledger[1])))
    intent = OrderIntent(token_id=UP, side=Side.BUY, price=0.22, size=6.39, kind="first_leg", fak=True)
    info = {"kind": "first_leg", "market_key": key, "filled_side": "Up", "other_side": "Down",
            "shares": "6.39", "price": "0.22", "fee": "0"}
    rt._record_unknown_submission(key, info, intent, "execution_result_unknown: Server disconnected",
                                  order_id=order_id)
    rt._unknown_submissions()[key]["ts"] = START + 210
    calls = {"pos": 0, "act": 0}

    def pos():
        calls["pos"] += 1
        if pos_raises:
            raise RuntimeError("positions down")
        return sizes, None, {}

    def act(cid, toks):
        calls["act"] += 1
        if act_raises:
            raise RuntimeError("activity down")
        return rows, activity_ok

    rt.executor = SimpleNamespace(
        fetch_order_detail=None, fetch_official_fill_amounts=None,
        fetch_account_snapshot=pos, fetch_official_market_activity=act,
    )
    return rt, calls


def _locked(rt, key=KEY):
    return key in rt._unknown_submissions() and key in rt._submitting_set()


def _trade(ts, asset=UP):
    return {"type": "TRADE", "side": "BUY", "asset_id": asset, "shares": "6.39",
            "timestamp": ts}


def test_case_a_flat_and_no_trade_clears(tmp_path, monkeypatch):
    rt, calls = _setup(tmp_path, monkeypatch, sizes={}, rows=[{"type": "REDEEM"}])
    cash = rt.strategy.ledger.cash
    monkeypatch.setattr(time, "time", lambda: START + 3600)
    asyncio.run(rt._recover_unknown_submissions_after_snapshot([]))
    assert not _locked(rt)
    assert KEY not in rt._submitting_set()
    assert KEY not in rt.strategy._unknown_submissions_state
    assert rt.strategy.ledger.cash == cash
    assert KEY not in rt.strategy.ledger.positions
    assert rt._settlement_block_reason(KEY) is None
    assert calls["pos"] >= 1 and calls["act"] >= 1


def test_case_b_exchange_matches_ledger_clears_without_rebooking(tmp_path, monkeypatch):
    rt, _ = _setup(tmp_path, monkeypatch, ledger=(6.39, 0), sizes={UP: 6.39},
                   rows=[_trade(START + 211)])
    cash = rt.strategy.ledger.cash
    monkeypatch.setattr(time, "time", lambda: START + 400)
    asyncio.run(rt._auto_clear_no_oid_unknowns())
    assert not _locked(rt)
    pos = rt.strategy.ledger.positions[KEY]
    assert pos.up == d("6.39") and pos.down == d("0")
    assert rt.strategy.ledger.cash == cash


def test_case_b_both_zero_after_settlement_clears_even_if_trade_present(tmp_path, monkeypatch):
    # Existing SOL/BNB/BTC situation: loser written off, exchange flat, trade exists.
    rt, _ = _setup(tmp_path, monkeypatch, sizes={}, rows=[_trade(START + 211)])
    monkeypatch.setattr(time, "time", lambda: START + 3600)
    asyncio.run(rt._auto_clear_no_oid_unknowns())
    assert not _locked(rt)


def test_position_query_failure_keeps_lock(tmp_path, monkeypatch):
    for kw in ({"sizes": None}, {"pos_raises": True, "sizes": {}}):
        rt, _ = _setup(tmp_path, monkeypatch, rows=[], **kw)
        monkeypatch.setattr(time, "time", lambda: START + 3600)
        asyncio.run(rt._recover_unknown_submissions_after_snapshot([]))
        assert _locked(rt)


def test_activity_query_failure_keeps_lock(tmp_path, monkeypatch):
    for kw in ({"rows": None, "activity_ok": False}, {"rows": [], "act_raises": True}):
        rt, _ = _setup(tmp_path, monkeypatch, sizes={}, **kw)
        monkeypatch.setattr(time, "time", lambda: START + 3600)
        asyncio.run(rt._recover_unknown_submissions_after_snapshot([]))
        assert _locked(rt)
    # Case B evidence also needs a successful activity query.
    rt, _ = _setup(tmp_path, monkeypatch, ledger=(6.39, 0), sizes={UP: 6.39},
                   rows=None, activity_ok=False)
    asyncio.run(rt._recover_unknown_submissions_after_snapshot([]))
    assert _locked(rt)


def test_mismatch_keeps_lock(tmp_path, monkeypatch):
    # Exchange holds shares the ledger never booked.
    rt, _ = _setup(tmp_path, monkeypatch, sizes={UP: 6.39}, rows=[_trade(START + 211)])
    monkeypatch.setattr(time, "time", lambda: START + 3600)
    asyncio.run(rt._recover_unknown_submissions_after_snapshot([]))
    assert _locked(rt)
    # Exchange flat, ledger still booked, official trade present: disagree -> keep.
    rt, _ = _setup(tmp_path, monkeypatch, ledger=(6.39, 0), sizes={}, rows=[_trade(START + 211)])
    asyncio.run(rt._recover_unknown_submissions_after_snapshot([]))
    assert _locked(rt)


def test_order_id_unknown_unchanged(tmp_path, monkeypatch):
    rt, calls = _setup(tmp_path, monkeypatch, order_id="0xabc", sizes={}, rows=[])
    monkeypatch.setattr(time, "time", lambda: START + 3600)
    asyncio.run(rt._auto_clear_no_oid_unknowns())
    assert _locked(rt)
    assert calls["pos"] == 0 and calls["act"] == 0
    asyncio.run(rt._recover_unknown_submissions_after_snapshot([]))
    assert _locked(rt)


def test_market_not_ended_keeps_lock(tmp_path, monkeypatch):
    rt, calls = _setup(tmp_path, monkeypatch, sizes={}, rows=[])
    monkeypatch.setattr(time, "time", lambda: START + 200)
    asyncio.run(rt._recover_unknown_submissions_after_snapshot([]))
    assert _locked(rt)
    assert calls["pos"] == 0


def test_manual_path_still_works_when_auto_cannot_clear(tmp_path, monkeypatch):
    rt, _ = _setup(tmp_path, monkeypatch, sizes={UP: 6.39}, rows=[_trade(START + 211)])
    monkeypatch.setattr(time, "time", lambda: START + 3600)
    path = rt._manual_clear_unknown_path()
    path.write_text(json.dumps({"market_key": KEY, "confirm": True, "reason": "checked", "by": "t"}) + "\n")
    asyncio.run(rt._recover_unknown_submissions_after_snapshot([]))
    assert not _locked(rt)


def test_executor_activity_incomplete_is_failure():
    class BadPag:
        def first_page(self):
            raise RuntimeError("boom")

    ex = LiveExecutor.__new__(LiveExecutor)
    ex.client = SimpleNamespace(list_activity=lambda **k: BadPag(),
                                list_account_trades=lambda **k: BadPag())
    rows, ok = ex.fetch_official_market_activity("0xcond", [UP])
    assert rows is None and ok is False
    ex.client = SimpleNamespace(list_activity=lambda **k: [])
    rows, ok = ex.fetch_official_market_activity("0xcond", [UP])
    assert rows == [] and ok is True
