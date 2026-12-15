"""Regression tests for the Kimi review of the 0701 ready version, 2026-12-13.

1. Leftover cancel success must not terminalise before the post-cancel official
   detail proves the final matched size and that size is booked / unconfirmed.
2. A generic booking exception (insufficient cash / cannot sell ...) must roll
   the ledger back and leave a retryable unconfirmed record; background task
   exceptions are retrieved, alarmed and fail closed.
3. Real SDK Position cost basis (fee-inclusive total_cost_usdc) restores
   unbooked inventory cost; unverifiable basis stays missing_cost.
4. Post-hoc fill amount lookup uses the real keyword-only SDK adapter and
   never books unproven amounts.
"""
from __future__ import annotations

import asyncio
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

import config as config_mod
from execution import LiveExecutor, OrderIntent, Side
from test_kimi_0103_followup_20261213_fixes import _rt_bare
from state_io import uninstall_async_print

polymarket = pytest.importorskip("polymarket", reason="real polymarket-client required")
from polymarket.models.data.activity import Trade  # noqa: E402
from polymarket.models.data.portfolio import Position  # noqa: E402
from polymarket.models.clob.account import OpenOrder, ClobTrade, MakerOrder  # noqa: E402
from datetime import datetime, timezone  # noqa: E402

SDK_VERSION = __import__("importlib.metadata", fromlist=["version"]).version("polymarket-client")

UP = "1" * 8
DOWN = "2" * 8
COND = "0x" + "ab" * 32
WALLET = "0x" + "11" * 20
TX = "0x" + "cd" * 32


@pytest.fixture(autouse=True)
def _restore_print():
    yield
    uninstall_async_print()


class Pag:
    def __init__(self, items):
        self.items = items

    def first_page(self):
        return SimpleNamespace(items=self.items, next_cursor=None)


def _pos(rt):
    p = rt.strategy.ledger.positions.get("m")
    return (float(p.up), float(p.down)) if p else (0.0, 0.0)


def _unc(rt, oid):
    return [x for x in rt._unconfirmed_fills if str(x.get("order_id") or "") == oid]


# =============================================================== Group 1
def _leftover_rt(tmp_path, side, detail, snap_amounts=True):
    config_mod.cfg.dry_run = False
    rt = _rt_bare(tmp_path, dry_run=False)
    rt.strategy.state.token_map["m"] = {"Up": UP, "Down": DOWN}
    rt._eval_lock = asyncio.Lock()
    rt.markets = {}
    calls = {"detail": 0}
    state = {"detail": detail}

    def detail_fn(oid):
        calls["detail"] += 1
        d = state["detail"]
        if isinstance(d, Exception):
            raise d
        return d

    rt.executor = SimpleNamespace(
        cancel_order=lambda oid: {"canceled": [oid], "not_canceled": {}},
        fetch_order_detail=detail_fn,
        fetch_official_fill_amounts=lambda oid, intent=None: None,
    )
    rt._flush_persister = lambda force=False: asyncio.sleep(0)
    return rt, calls, state


def _row(side, matched, status="live", amounts=None, tok=UP):
    r = {"id": "o1", "status": status, "size_matched": str(matched), "original_size": "10",
         "price": "0.40", "side": side, "asset_id": tok}
    if amounts:
        r.update(amounts)
    return r


def test_leftover_cancel_requeries_detail_and_keeps_final_fill_buy(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    final = _row("BUY", 5, "canceled", {"making_amount": "2.00", "taking_amount": "5"})
    rt, calls, _ = _leftover_rt(tmp_path, "BUY", final)
    snap = _row("BUY", 4, "live", {"making_amount": "1.60", "taking_amount": "4"})

    async def body():
        await rt._adopt_official_open_orders([snap], cancel_leftover=True)
        tr = rt.fills.orders["o1"]
        assert calls["detail"] == 1
        assert float(tr.booked_size) == 5.0
        assert float(tr.ledger_booked_size) == 5.0
        assert _pos(rt)[0] == 5.0
        late = dict(final, event_type="order", type="CANCELLATION")
        assert rt.fills.apply_message(late) == []
        assert _pos(rt)[0] == 5.0
    asyncio.run(body())


def test_leftover_cancel_detail_failure_keeps_open_then_late_event_books(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt, calls, state = _leftover_rt(tmp_path, "BUY", RuntimeError("net down"))
    snap = _row("BUY", 4, "live", {"making_amount": "1.60", "taking_amount": "4"})

    async def body():
        await rt._adopt_official_open_orders([snap], cancel_leftover=True)
        tr = rt.fills.orders["o1"]
        assert calls["detail"] == 1
        assert tr.terminal is False
        assert "m" in rt.fills.in_flight_market_keys()
        late = _row("BUY", 5, "canceled", {"making_amount": "2.00", "taking_amount": "5"})
        late.update(event_type="order", type="CANCELLATION")
        deltas = rt.fills.apply_message(late)
        rt._book_user_deltas(deltas)
        assert [(d.incremental_size, d.cumulative_size) for d in deltas] == [(1.0, 5.0)]
        assert _pos(rt)[0] == 5.0
    asyncio.run(body())


def test_leftover_cancel_detail_without_size_keeps_open(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    detail = {"id": "o1", "status": "canceled", "original_size": "10", "price": "0.40",
              "side": "BUY", "asset_id": UP}
    rt, calls, _ = _leftover_rt(tmp_path, "BUY", detail)
    snap = _row("BUY", 4, "live", {"making_amount": "1.60", "taking_amount": "4"})

    async def body():
        await rt._adopt_official_open_orders([snap], cancel_leftover=True)
        tr = rt.fills.orders["o1"]
        assert tr.terminal is False
        assert "m" in rt.fills.in_flight_market_keys()
    asyncio.run(body())


def test_leftover_cancel_real_openorder_detail_final_size_to_unconfirmed(tmp_path, monkeypatch):
    """Real OpenOrder detail (no amounts): final 5 goes to unconfirmed, lock kept."""
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    detail = OpenOrder.model_construct(
        id="o1", market=COND, condition_id=COND, asset_id=UP, owner="x", maker_address=WALLET,
        side="BUY", price=Decimal("0.40"), original_size=Decimal("10"), size_matched=Decimal("5"),
        outcome="Up", order_type="GTC", status="CANCELED", associate_trades=(),
        created_at=datetime(2026, 12, 13, tzinfo=timezone.utc))
    rt, calls, _ = _leftover_rt(tmp_path, "BUY", detail)
    snap = _row("BUY", 4, "live")

    async def body():
        await rt._adopt_official_open_orders([snap], cancel_leftover=True)
        tr = rt.fills.orders["o1"]
        assert calls["detail"] == 1
        assert float(tr.booked_size) == 5.0
        unc = _unc(rt, "o1")
        assert len(unc) == 1 and float(unc[0]["filled_size"]) == 5.0
        assert "m" in rt._in_flight_market_keys_now()
    asyncio.run(body())


def test_sell_order_post_cancel_detail_resolution_books_final(tmp_path, monkeypatch):
    """SELL is not cancelled by leftover adoption; the same post-cancel detail
    resolution path is exercised directly for a tracked SELL order."""
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    rt.strategy.state.token_map["m"] = {"Up": UP, "Down": DOWN}
    rt.strategy.ledger.buy("m", "Up", Decimal("10"), Decimal("0.5"), Decimal("0"))
    intent = OrderIntent(token_id=UP, side=Side.SELL, price=0.40, size=10, kind="unwind", fak=False)
    info = {"kind": "unwind", "market_key": "m", "filled_side": "Up", "other_side": "Down",
            "shares": "10", "bid": "0.40", "price": "0.40", "fee": "0", "order_id": "o1"}
    rt.fills.register("o1", intent, info, booked_size=4.0, ledger_booked_size=4.0)
    rt.strategy.ledger.sell("m", "Up", Decimal("4"), Decimal("0.40"), Decimal("0"))
    detail = {"id": "o1", "status": "canceled", "size_matched": "5", "original_size": "10",
              "price": "0.40", "side": "SELL", "asset_id": UP,
              "making_amount": "5", "taking_amount": "2.00"}

    async def body():
        await rt._resolve_canceled_leftover_order("o1", "m")
    rt.executor.fetch_order_detail = lambda oid: detail
    rt.executor.fetch_official_fill_amounts = lambda oid, intent=None: None
    asyncio.run(body())
    tr = rt.fills.orders["o1"]
    assert float(tr.booked_size) == 5.0
    assert float(tr.ledger_booked_size) == 5.0
    assert _pos(rt)[0] == 5.0


# =============================================================== Group 2
def _fill_rt(tmp_path, kind="first_leg"):
    config_mod.cfg.dry_run = False
    rt = _rt_bare(tmp_path, dry_run=False)
    rt.markets = {}
    rt._eval_lock = asyncio.Lock()
    if kind == "first_leg":
        intent = OrderIntent(token_id=UP, side=Side.BUY, price=0.40, size=5, kind="first_leg", fak=False)
        info = {"kind": "first_leg", "market_key": "m", "filled_side": "Up", "other_side": "Down",
                "shares": "5", "price": "0.40", "fee": "0"}
    else:
        intent = OrderIntent(token_id=UP, side=Side.SELL, price=0.40, size=5, kind="unwind", fak=False)
        info = {"kind": "unwind", "market_key": "m", "filled_side": "Up", "other_side": "Down",
                "shares": "5", "bid": "0.40", "price": "0.40", "fee": "0"}
    rt.fills.register("o", intent, info, booked_size=0.0)
    rt.executor.fetch_official_fill_amounts = lambda oid, intent=None: None
    return rt


def _event(side="BUY", amounts=None):
    e = {"event_type": "order", "id": "o", "status": "matched", "size_matched": "5", "original_size": "5",
         "price": "0.40", "side": side, "asset_id": UP}
    e.update(amounts or ({"making_amount": "2.00", "taking_amount": "5"} if side == "BUY"
                         else {"making_amount": "5", "taking_amount": "2.00"}))
    return e


@pytest.mark.parametrize("msg", ["shadow: insufficient cash 1 for cost 2", "shadow: cannot sell 5 Up of m, have 0"])
def test_generic_runtime_error_rolls_back_and_defers(tmp_path, monkeypatch, msg):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _fill_rt(tmp_path)
    cash0 = rt.strategy.ledger.cash
    orig = rt.strategy.on_filled

    def boom(info, intent, **k):
        # partial mutation before raising
        rt.strategy.ledger.cash = Decimal("1")
        rt.strategy._recent_fill_ts["zz"] = 1.0
        raise RuntimeError(msg)

    rt.strategy.on_filled = boom
    deltas = rt.fills.apply_message(_event())
    rt._book_user_deltas(deltas)
    tr = rt.fills.orders["o"]
    assert rt.strategy.ledger.cash == cash0
    assert "zz" not in rt.strategy._recent_fill_ts
    assert len(_unc(rt, "o")) == 1
    assert tr.terminal is False
    rt.strategy.on_filled = orig
    rt._book_user_deltas(rt.fills.apply_message(_event()))
    assert _pos(rt)[0] == 5.0
    assert float(tr.ledger_booked_size) == 5.0
    assert _unc(rt, "o") == []


def test_partial_mutation_not_double_booked_on_retry(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _fill_rt(tmp_path)
    orig = rt.strategy.on_filled
    fired = {"n": 0}

    def boom(info, intent, **k):
        fired["n"] += 1
        orig(info, intent, **k)  # books fully
        raise RuntimeError("after booking")

    rt.strategy.on_filled = boom
    rt._book_user_deltas(rt.fills.apply_message(_event()))
    assert _pos(rt)[0] == 0.0  # rolled back
    rt.strategy.on_filled = orig
    rt._retry_unconfirmed_fills()
    assert _pos(rt)[0] == 5.0
    rt._retry_unconfirmed_fills()
    assert _pos(rt)[0] == 5.0


def test_bg_task_exception_retrieved_and_fail_closed(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _fill_rt(tmp_path)
    rt._flush_persister = lambda force=False: asyncio.sleep(0)

    async def body():
        loop = asyncio.get_running_loop()
        seen = []
        loop.set_exception_handler(lambda l, ctx: seen.append(ctx.get("message")))

        async def bad():
            raise RuntimeError("boom bg")

        t = rt._spawn_bg(bad())
        await asyncio.sleep(0.02)
        import gc
        del t
        gc.collect()
        await asyncio.sleep(0)
        assert seen == []
        assert rt.strategy._fail_closed_reasons
    asyncio.run(body())


def test_defer_paths_unchanged(tmp_path, monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    for exc in (RuntimeError("defer unconfirmed"), ValueError("bad")):
        rt = _fill_rt(tmp_path)
        rt.strategy.on_filled = lambda *a, _e=exc, **k: (_ for _ in ()).throw(_e)
        rt._book_user_deltas(rt.fills.apply_message(_event()))
        assert len(_unc(rt, "o")) == 1
        assert rt.fills.orders["o"].terminal is False


# =============================================================== Group 3
def _position(tok=UP, size="5", entry="2.00", fees="0.05", total=None, total_size=None):
    total = Decimal(entry) + Decimal(fees) if total is None else Decimal(total)
    return Position.model_construct(
        wallet=WALLET, asset_id=tok, condition_id=COND, current_size=Decimal(size),
        avg_price=Decimal("0.40"), entry_cost_usdc=Decimal(entry), entry_fees_usdc=Decimal(fees),
        total_cost_usdc=total, current_price=Decimal("0.45"), current_value=Decimal("2.25"),
        total_size=Decimal(total_size or size), realized_pnl=Decimal("0"), unrealized_pnl=Decimal("0"),
        total_pnl=Decimal("0"), percent_pnl=Decimal("0"), percent_realized_pnl=Decimal("0"),
        status="OPEN", redeemable=False, mergeable=False, negative_risk=False, archived=False, verified=False)


def _trade():
    return Trade.model_construct(wallet=WALLET, asset_id=UP, condition_id=COND, side="BUY",
                                 size=Decimal("5"), price=Decimal("0.40"),
                                 timestamp=datetime(2026, 12, 13, tzinfo=timezone.utc), transaction_hash=TX)


def _exec(positions, trades=()):
    exe = LiveExecutor.__new__(LiveExecutor)
    exe.client = SimpleNamespace(
        list_positions=lambda: Pag(list(positions)),
        get_balance_allowance=lambda asset_type=None: SimpleNamespace(balance=100_000_000),
        list_trades=lambda **kw: Pag(list(trades)),
    )
    return exe


def test_real_trade_alone_gives_no_cost():
    from execution import inventory_costs_from_official_trades
    assert inventory_costs_from_official_trades([_trade()], official_sizes={UP: 5.0}) == {}


def test_real_position_fee_inclusive_cost_recovered():
    exe = _exec([_position()], [_trade()])
    sizes, cash, marks = exe.fetch_account_snapshot()
    costs = exe.fetch_official_inventory_costs(sizes)
    assert costs[UP] == Decimal("2.05")


def test_position_identity_mismatch_stays_missing():
    exe = _exec([_position(total="2.50")], [_trade()])
    sizes, _, _ = exe.fetch_account_snapshot()
    assert exe.fetch_official_inventory_costs(sizes) in ({}, None)


def test_position_partially_sold_does_not_prorate():
    """current_size != total_size: do not trust a current/total proration.

    Public samples suggest entry/total_cost already reflect remaining inventory;
    multiplying again would understate cost. Keep missing_cost until a
    user-account read-only sample confirms the field lifecycle.
    """
    exe = _exec([_position(size="3", entry="2.00", fees="0.05", total_size="5")], [])
    sizes, _, _ = exe.fetch_account_snapshot()
    costs = exe.fetch_official_inventory_costs(sizes)
    assert costs in ({}, None) or UP not in (costs or {})


def test_recover_end_to_end_partial_booked(tmp_path, monkeypatch):
    from main import apply_exchange_snapshot
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt = _rt_bare(tmp_path, dry_run=False)
    st = rt.strategy
    st.state.token_map["m"] = {"Up": UP, "Down": DOWN}
    st.ledger.buy("m", "Up", Decimal("4"), Decimal("0.40"), Decimal("0"))
    exe = _exec([_position()], [_trade()])
    sizes, cash, marks = exe.fetch_account_snapshot()
    costs = exe.fetch_official_inventory_costs(sizes)
    apply_exchange_snapshot(st, sizes, cash, official_costs=costs,
                            token_prices={t: r.get("price") for t, r in marks.items()},
                            token_values={t: r.get("value") for t, r in marks.items()},
                            in_flight_keys=set(), markets={})
    assert float(st.ledger.positions["m"].up) == 5.0
    # 4 booked at 1.60, unbooked 1 share gets 2.05/5 = 0.41
    assert abs(st.ledger.cash - (Decimal("1000") - Decimal("1.60") - Decimal("0.41"))) < Decimal("0.000001")


# =============================================================== Group 4
def _open_order(matched="5"):
    return OpenOrder.model_construct(
        id="o1", market=COND, condition_id=COND, asset_id=UP, owner="x", maker_address=WALLET,
        side="BUY", price=Decimal("0.40"), original_size=Decimal("10"), size_matched=Decimal(matched),
        outcome="Up", order_type="GTC", status="MATCHED", associate_trades=(),
        created_at=datetime(2026, 12, 13, tzinfo=timezone.utc))


def _maker(oid, amt="3", price="0.40"):
    return MakerOrder.model_construct(order_id=oid, asset_id=UP, maker_address=WALLET, owner="x",
                                      side="BUY", price=Decimal(price), matched_amount=Decimal(amt),
                                      outcome="Up", fee_rate_bps=Decimal("0"))


def _clob_trade(tid, taker, size, makers=(), side="BUY", status="CONFIRMED"):
    return ClobTrade.model_construct(
        id=tid, market=COND, condition_id=COND, asset_id=UP, owner="x", maker_address=WALLET,
        taker_order_id=taker, side=side, trader_side="TAKER", price=Decimal("0.40"), size=Decimal(size),
        outcome="Up", status=status, fee_rate_bps=Decimal("0"), bucket_index=0, transaction_hash=TX,
        maker_orders=tuple(makers), matched_at=datetime(2026, 12, 13, tzinfo=timezone.utc),
        updated_at=datetime(2026, 12, 13, tzinfo=timezone.utc))


def _lookup_exec(order, trades, log):
    def get_order(*, order_id):
        log.append(("get_order", order_id))
        return order

    def list_account_trades(*, asset_id=None, token_id=None, id=None, market=None,
                            maker_address=None, after=None, before=None):
        log.append(("list_account_trades", asset_id))
        return Pag(trades)

    def list_trades(**kw):
        log.append(("list_trades", kw))
        return Pag([])

    exe = LiveExecutor.__new__(LiveExecutor)
    exe.client = SimpleNamespace(get_order=get_order, list_account_trades=list_account_trades,
                                 list_trades=list_trades)
    return exe


def test_lookup_real_models_unproven_amount_returns_none(capsys):
    log = []
    trades = [_clob_trade("t1", "o1", "5"), _clob_trade("t2", "other", "7")]
    exe = _lookup_exec(_open_order(), trades, log)
    buy = OrderIntent(token_id=UP, side=Side.BUY, price=0.40, size=10, kind="first_leg")
    assert exe.fetch_official_fill_amounts("o1", buy) is None
    assert ("get_order", "o1") in log
    assert ("list_account_trades", UP) in log
    assert not any(c[0] == "list_trades" for c in log)
    assert "无法由官方记录证明" in capsys.readouterr().out


def test_trade_attribution_taker_and_maker():
    from execution import _account_trade_share_for_order
    assert _account_trade_share_for_order(_clob_trade("t1", "o1", "5"), "o1") == 5.0
    assert _account_trade_share_for_order(_clob_trade("t2", "zz", "5", [_maker("o1", "3"), _maker("qq", "2")]), "o1") == 3.0
    assert _account_trade_share_for_order(_clob_trade("t3", "zz", "5", [_maker("qq", "2")]), "o1") is None
    assert _account_trade_share_for_order(_clob_trade("t4", "o1", "5", status="FAILED"), "o1") is None


def test_lookup_dict_payload_with_official_amounts_still_used():
    exe = LiveExecutor.__new__(LiveExecutor)
    exe.client = SimpleNamespace(get_order=lambda *, order_id: {"making_amount": "2.0", "taking_amount": "5"})
    buy = OrderIntent(token_id=UP, side=Side.BUY, price=0.40, size=10, kind="first_leg")
    got = exe.fetch_official_fill_amounts("o1", buy)
    assert got and float(got["making_amount"]) == 2.0
