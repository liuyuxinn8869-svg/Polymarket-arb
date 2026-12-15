"""Regression tests for the 2026-12-12 Kimi review fixes.

1. Failed redeem that wrote off the loser must not mark the market settled
   while the winner is still held; the second redeem books the winner once.
2. Several unconfirmed segments of one order are one aggregate record.
3. A failed pre-submit chain-state write must not send the network tx.
4. Balance rejects release the first-leg lock; a successful reconcile that
   shows the balance recovered lifts the same-size halt, allowance does not.
5. Shutdown stops feeds and background eval/user tasks before closing the persister.
"""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import config as config_mod
from polymarket_arb_paper.fees import d

from arb_strategy import ArbStrategy
from execution import OrderIntent, Side
from main import Runtime
from order_guard import RejectGuard, classify_hard_reject

import test_live_ledger_fixes as L
import test_unconfirmed_fill_handoff as H
import test_kimi_review_fixes as K


def _live():
    prev = config_mod.cfg.dry_run
    config_mod.cfg.dry_run = False
    return prev


# ---------------------------------------------------------------- issue 1

class _RedeemOps:
    def __init__(self):
        self.ok = False
        self.calls = 0

    def redeem_positions(self, *, condition_id, metadata=None):
        self.calls += 1
        if not self.ok:
            return {"ok": False, "error": "redeem denied"}
        return {"ok": True, "shares": None, "error": None}


def _settle_rt(strat, market):
    rt = Runtime.__new__(Runtime)
    rt.strategy = strat
    rt.markets = {market.slug: market}
    rt.settled_keys = strat.settled_keys
    rt.risk = SimpleNamespace(reconcile=lambda *a, **k: None)
    rt.fills = SimpleNamespace(in_flight_market_keys=lambda: set())
    rt._unconfirmed_market_keys = lambda: set()
    rt._submitting_set = lambda: set()
    rt.store = SimpleNamespace(get=lambda t: None)
    rt._offload_blocking = False
    return rt


def test_failed_redeem_with_loser_writeoff_retries_and_books_winner_once():
    strat = ArbStrategy(L._cfg(dry_run=False))
    m = L._market()
    key = m.key()
    strat.state.token_map[key] = {"Up": m.up_token, "Down": m.down_token, "condition_id": m.condition_id}
    strat._have_exchange_snapshot = True
    strat._exchange_sizes = {str(m.up_token): d("6"), str(m.down_token): d("6")}
    strat.ledger.buy(key, "Up", d("6"), d("0.40"), d("0"))
    strat.ledger.buy(key, "Down", d("6"), d("0.50"), d("0"))
    ops = _RedeemOps()
    strat.bind_position_ops(ops)
    m.outcome_prices = ["1", "0"]
    rt = _settle_rt(strat, m)
    now = m.end_unix + 1000

    asyncio.run(rt._evaluate_markets_and_settlement(now))
    pos = strat.ledger.positions.get(key)
    assert ops.calls == 1
    assert pos is not None and pos.up == d("6") and pos.down == 0
    assert key not in rt.settled_keys

    asyncio.run(rt._evaluate_markets_and_settlement(now))
    assert ops.calls == 2, "failed redeem must be retried"
    assert key not in rt.settled_keys
    assert strat.ledger.n_redeems == 0

    ops.ok = True
    cash_before = strat.ledger.cash
    asyncio.run(rt._evaluate_markets_and_settlement(now))
    assert ops.calls == 3
    assert strat.ledger.positions.get(key) is None
    assert strat.ledger.cash == cash_before + d("6")
    assert strat.ledger.n_redeems == 1
    assert key in rt.settled_keys

    asyncio.run(rt._evaluate_markets_and_settlement(now))
    assert ops.calls == 3
    assert strat.ledger.n_redeems == 1
    assert strat.ledger.cash == cash_before + d("6")


def test_winner_only_failed_redeem_still_retries():
    strat = ArbStrategy(L._cfg(dry_run=False))
    m = L._market()
    key = m.key()
    strat.state.token_map[key] = {"Up": m.up_token, "Down": m.down_token, "condition_id": m.condition_id}
    strat._have_exchange_snapshot = True
    strat._exchange_sizes = {str(m.up_token): d("6"), str(m.down_token): d("0")}
    strat.ledger.buy(key, "Up", d("6"), d("0.40"), d("0"))
    ops = _RedeemOps()
    strat.bind_position_ops(ops)
    m.outcome_prices = ["1", "0"]
    rt = _settle_rt(strat, m)
    now = m.end_unix + 1000
    asyncio.run(rt._evaluate_markets_and_settlement(now))
    asyncio.run(rt._evaluate_markets_and_settlement(now))
    assert ops.calls == 2
    assert key not in rt.settled_keys
    ops.ok = True
    asyncio.run(rt._evaluate_markets_and_settlement(now))
    assert strat.ledger.n_redeems == 1
    assert key in rt.settled_keys


# ---------------------------------------------------------------- issue 2

def _multi(key):
    strat = ArbStrategy(H._cfg(starting_cash="100", dry_run=False))
    info, intent = H._first_leg(key, size=10, price=0.40, fee="0.02")
    official = {"making_amount": None, "taking_amount": None}
    rt = H._runtime(strat, official)
    return strat, info, intent, official, rt


def test_two_unconfirmed_partials_aggregate_reserve_and_book_once():
    prev = _live()
    try:
        key = "eth-5m:agg-a"
        strat, info, intent, official, rt = _multi(key)
        rt._defer_unconfirmed_fill(info, intent, 4.0, order_id="ord-multi", size_is_cumulative=False)
        rt._defer_unconfirmed_fill(info, intent, 6.0, order_id="ord-multi", size_is_cumulative=False)
        assert len(rt._unconfirmed_fills) == 1
        assert float(rt._unconfirmed_fills[0]["filled_size"]) == 10.0
        # 2026-12-15: buy reserve is capped at the submitted FAK amount 10 x 0.40 = 4.00.
        assert strat._reserved_cash == d("4.00")
        official.update(making_amount=4.10, taking_amount=10.0)
        rt._retry_unconfirmed_fills()
        assert rt._unconfirmed_fills == []
        assert strat._reserved_cash == 0
        assert strat.ledger.positions[key].up == d("10")
        assert strat.ledger.positions[key].up_cost == d("4.10")
        assert strat.ledger.cash == d("95.90")
        t = rt.fills.orders["ord-multi"]
        assert t.ledger_booked_size == 10.0
        assert t.terminal is True
        assert key not in rt._unconfirmed_market_keys()
        rt._retry_unconfirmed_fills()
        assert strat.ledger.positions[key].up == d("10")
        assert strat.ledger.cash == d("95.90")
    finally:
        config_mod.cfg.dry_run = prev


def test_user_channel_partials_then_official_amounts_book_cumulative_once():
    prev = _live()
    try:
        key = "eth-5m:agg-b"
        strat, info, intent, official, rt = _multi(key)
        rt.fills.register("ord-multi", intent, info, booked_size=0.0)
        rt._book_user_deltas(rt.fills.apply_message(
            {"event_type": "order", "id": "ord-multi", "status": "LIVE", "size_matched": "4"}))
        rt._book_user_deltas(rt.fills.apply_message(
            {"event_type": "order", "id": "ord-multi", "status": "MATCHED", "size_matched": "10"}))
        assert len(rt._unconfirmed_fills) == 1
        assert float(rt._unconfirmed_fills[0]["filled_size"]) == 10.0
        # 2026-12-15: buy reserve is capped at the submitted FAK amount 10 x 0.40 = 4.00.
        assert strat._reserved_cash == d("4.00")
        official.update(making_amount=4.10, taking_amount=10.0)
        rt._retry_unconfirmed_fills()
        assert rt._unconfirmed_fills == []
        assert strat.ledger.positions[key].up == d("10")
        assert strat.ledger.cash == d("95.90")
        assert rt.fills.orders["ord-multi"].ledger_booked_size == 10.0
    finally:
        config_mod.cfg.dry_run = prev


def test_user_channel_first_then_direct_cumulative_response_is_not_added():
    prev = _live()
    try:
        key = "eth-5m:agg-c"
        strat, info, intent, official, rt = _multi(key)
        rt.fills.register("ord-multi", intent, info, booked_size=0.0)
        rt._book_user_deltas(rt.fills.apply_message(
            {"event_type": "order", "id": "ord-multi", "status": "LIVE", "size_matched": "4"}))
        # Direct submit response: cumulative matched size of the order.
        rt._defer_unconfirmed_fill(info, intent, 10.0, order_id="ord-multi", size_is_cumulative=True)
        # Replayed again: still the same cumulative total.
        rt._defer_unconfirmed_fill(info, intent, 10.0, order_id="ord-multi", size_is_cumulative=True)
        assert len(rt._unconfirmed_fills) == 1
        assert float(rt._unconfirmed_fills[0]["filled_size"]) == 10.0
        # 2026-12-15: buy reserve is capped at the submitted FAK amount 10 x 0.40 = 4.00.
        assert strat._reserved_cash == d("4.00")
        official.update(making_amount=4.10, taking_amount=10.0)
        rt._retry_unconfirmed_fills()
        assert rt._unconfirmed_fills == []
        assert strat.ledger.positions[key].up == d("10")
        assert strat.ledger.positions[key].up_cost == d("4.10")
        assert strat.ledger.cash == d("95.90")
        t = rt.fills.orders["ord-multi"]
        assert t.ledger_booked_size == 10.0
        rt._retry_unconfirmed_fills()
        assert strat.ledger.cash == d("95.90")
    finally:
        config_mod.cfg.dry_run = prev


def test_partial_ledger_booking_keeps_remainder_locked():
    """Ledger booked 4 of an aggregate target 10: the record and a remainder reservation stay."""
    prev = _live()
    try:
        key = "eth-5m:agg-d"
        strat, info, intent, official, rt = _multi(key)
        rt._defer_unconfirmed_fill(info, intent, 4.0, order_id="ord-multi", size_is_cumulative=False)
        rt._defer_unconfirmed_fill(info, intent, 6.0, order_id="ord-multi", size_is_cumulative=False)
        rt.fills.mark_ledger_booked("ord-multi", 4.0, terminal=False)
        rt._drop_unconfirmed_for_order("ord-multi")
        assert len(rt._unconfirmed_fills) == 1
        assert key in rt._unconfirmed_market_keys()
        assert strat._reserved_cash > 0
    finally:
        config_mod.cfg.dry_run = prev


# ---------------------------------------------------------------- issue 3

def test_presubmit_persist_failure_sends_no_network_tx(tmp_path: Path):
    ops = K.SplitOps(wait_status="confirmed")
    strat, key = K._paired_live_strategy(ops)
    path = tmp_path / "arb_state.json"
    strat.state_path = str(path)

    def hook():
        raise OSError("simulated disk write failure")

    strat._persist_hook = hook
    cash_before = strat.ledger.cash
    assert strat.merge_paired_inventory(key) == []
    assert ops.submits == 0
    assert strat._chain_ops.get("merge:" + key) is None
    assert strat.ledger.cash == cash_before

    # Disk works again: the next attempt submits once and books once.
    strat._persist_hook = None
    events = strat.merge_paired_inventory(key)
    assert ops.submits == 1
    assert events and events[0]["kind"] == "live_merge"
    saved = json.loads(path.read_text())
    assert saved["chain_ops"]["merge:" + key]["status"] == "confirmed"


def test_presubmit_unreadable_state_sends_no_network_tx(tmp_path: Path):
    ops = K.SplitOps(wait_status="confirmed")
    strat, key = K._paired_live_strategy(ops)
    strat.state_path = str(tmp_path / "arb_state.json")
    strat._state_unreadable = True
    strat.merge_paired_inventory(key)
    assert ops.submits == 0
    assert strat._chain_ops.get("merge:" + key) is None


def test_presubmit_failure_restores_previous_failed_record(tmp_path: Path):
    ops = K.SplitOps(wait_status="confirmed")
    strat, key = K._paired_live_strategy(ops)
    strat.state_path = str(tmp_path / "arb_state.json")
    strat._chain_ops["merge:" + key] = {
        "op": "merge", "market_key": key, "status": "failed", "booked": False,
    }

    def hook():
        raise OSError("disk")

    strat._persist_hook = hook
    strat.merge_paired_inventory(key)
    assert ops.submits == 0
    assert strat._chain_ops["merge:" + key]["status"] == "failed"


def test_persist_failure_after_tx_id_becomes_unknown_and_does_not_book(tmp_path: Path):
    ops = K.SplitOps(wait_status="confirmed")
    strat, key = K._paired_live_strategy(ops)
    path = tmp_path / "arb_state.json"
    strat.state_path = str(path)
    calls = {"n": 0}

    def hook():
        calls["n"] += 1
        if calls["n"] >= 2:
            raise OSError("disk after submit")
        strat.save_state()

    strat._persist_hook = hook
    cash_before = strat.ledger.cash
    assert strat.merge_paired_inventory(key) == []
    assert ops.submits == 1
    rec = strat._chain_ops["merge:" + key]
    assert rec["status"] == "unknown"
    assert rec["transaction_id"] == "tid-1"
    assert strat.ledger.cash == cash_before
    # Still unresolved in memory: no resubmit.
    ops.query_status = "unknown"
    strat.merge_paired_inventory(key)
    assert ops.submits == 1


# ---------------------------------------------------------------- issue 4

BAL = "not enough balance / allowance"


def test_first_leg_balance_reject_clears_submission_lock():
    for mp in (1, 10):
        strat = ArbStrategy(L._cfg(dry_run=False, max_pending_legs=mp))
        key = "eth-5m:bal"
        intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=10, kind="first_leg", fak=True)
        info = {"kind": "first_leg", "market_key": key, "filled_side": "Up", "other_side": "Down",
                "shares": "10", "price": "0.40", "fee": "0"}
        strat.note_first_leg_submitted(key)
        strat.on_rejected(info, intent, reason=BAL)
        assert key not in strat._first_leg_submitted
        assert strat.has_open_first_leg_risk(key) is False


def test_balance_halt_released_after_reconcile_confirms_recovery():
    g = RejectGuard()
    buy = OrderIntent(token_id="down-token", side=Side.BUY, price=0.50, size=6, kind="second_leg", fak=True)
    # Fee recorded with the rejected buy: release must cover notional + fee.
    binfo = {"kind": "second_leg", "market_key": "m", "fee": "0.05"}
    sell = OrderIntent(token_id="up-token", side=Side.SELL, price=0.30, size=6, kind="unwind", fak=True)
    sinfo = {"kind": "unwind", "market_key": "m"}
    g.remember(binfo, buy, BAL)
    g.remember(sinfo, sell, BAL)
    assert g.allow(binfo, buy)[0] is False
    assert g.allow(sinfo, sell)[0] is False

    # Balance still short: stays halted.
    g.release_balance_halts_after_reconcile(cash=1.0, token_sizes={"up-token": 0})
    assert g.allow(binfo, buy)[0] is False
    assert g.allow(sinfo, sell)[0] is False

    # Cash unknown does not release the buy.
    g.release_balance_halts_after_reconcile(cash=None, token_sizes={"up-token": 6})
    assert g.allow(binfo, buy)[0] is False
    assert g.allow(sinfo, sell)[0] is True

    g.release_balance_halts_after_reconcile(cash=50.0, token_sizes={"up-token": 6})
    assert g.allow(binfo, buy)[0] is True


def test_allowance_reject_is_not_released_by_balance_recovery():
    assert classify_hard_reject("not enough allowance") == "insufficient_allowance"
    assert classify_hard_reject(BAL) == "insufficient_balance"
    g = RejectGuard()
    sell = OrderIntent(token_id="up-token", side=Side.SELL, price=0.30, size=6, kind="unwind", fak=True)
    info = {"kind": "unwind", "market_key": "m"}
    assert g.remember(info, sell, "not enough allowance") == "insufficient_allowance"
    g.release_balance_halts_after_reconcile(cash=100.0, token_sizes={"up-token": 100})
    assert g.allow(info, sell)[0] is False


# ---------------------------------------------------------------- issue 5

def test_shutdown_waits_for_background_tasks_before_persister_close():
    rt = Runtime.__new__(Runtime)
    order: list[str] = []

    async def scenario():
        async def bg():
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                order.append("bg-cancelled")
                raise

        async def feed():
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                order.append("feed-cancelled")
                raise

        bg_task = rt._spawn_bg(bg())
        ws = asyncio.create_task(feed())
        await asyncio.sleep(0)
        await rt._stop_background_tasks(ws, None, timeout=1.0)
        order.append("stopped")
        assert bg_task.done()
        assert ws.done()

    asyncio.run(scenario())
    assert order.index("feed-cancelled") < order.index("stopped")
    assert order.index("bg-cancelled") < order.index("stopped")


def test_shutdown_timeout_does_not_hang_on_stubborn_task():
    rt = Runtime.__new__(Runtime)

    async def scenario():
        cancels = {"n": 0}

        async def stubborn():
            while True:
                try:
                    await asyncio.sleep(10)
                except asyncio.CancelledError:
                    # Swallow cancellations for a while, then exit so the loop can close.
                    cancels["n"] += 1
                    if cancels["n"] >= 2:
                        return
                    continue

        t = rt._spawn_bg(stubborn())
        await asyncio.sleep(0)
        await asyncio.wait_for(rt._stop_background_tasks(None, None, timeout=0.2), 3)
        t.cancel()
        try:
            await t
        except BaseException:
            pass

    asyncio.run(scenario())
