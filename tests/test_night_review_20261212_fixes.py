"""Regression tests for the 2026-12-12 night review fixes.

1. Same market must not send a second leg / unwind again while an earlier
   order is waiting for official fill amounts / booking.
2. Settlement must not run while the market has in-flight orders, unconfirmed
   fills, submitting orders or unfinished chain ops; late fills after settle
   go to manual review.
3. FAK zero-fill response replays early user-channel MATCHED events.
4/5. Allowance halt is not lifted by size change; balance release covers fees.
6. Unwind retry price is still decided by the book walk and hard floor.
7. Chain submit/wait and snapshots are serial; order log lines are not
   duplicated or lost.
8. Shutdown with a slow network thread keeps order and restart recovery.
"""
from __future__ import annotations

import asyncio
import json
import tempfile
import threading
import time
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

import config as config_mod
import main as main_mod
from main import Runtime
from arb_strategy import ArbStrategy, PendingLeg
from execution import OrderIntent, Side
from order_guard import RejectGuard
from user_ws import LiveFillTracker
from polymarket_arb_paper.fees import d

from test_dry_run_realistic import _market as _dry_market, _book as _dry_book
from state_io import uninstall_async_print


async def _noop():
    return None
import test_live_ledger_fixes as L


@pytest.fixture(autouse=True)
def _restore_print():
    yield
    uninstall_async_print()


def _set_dry(value):
    prev = config_mod.cfg.dry_run
    config_mod.cfg.dry_run = value
    return prev


# ------------------------------------------------------------------ item 1

def _dup_runtime(monkeypatch, kind):
    monkeypatch.setattr(config_mod.cfg, "dry_run", True)
    rt = Runtime(run_root=Path(tempfile.mkdtemp()))
    m = _dry_market()
    key = m.key()
    rt.markets = {key: m}
    if kind == "second_leg":
        rt.store.books[m.up_token] = _dry_book(m.up_token, asks=[("0.50", "50")], bids=[("0.49", "50")])
        rt.store.books[m.down_token] = _dry_book(m.down_token, asks=[("0.40", "50")], bids=[("0.39", "50")])
        opened = time.time()
    else:
        rt.store.books[m.up_token] = _dry_book(m.up_token, asks=[("0.50", "50")], bids=[("0.49", "50")])
        rt.store.books[m.down_token] = _dry_book(m.down_token, asks=[("0.45", "50")], bids=[("0.44", "50")])
        opened = time.time() - 1000
    st = rt.strategy
    st.ledger.buy(key, "Up", d(10), d("0.50"), d(0))
    st.state.pending[key] = PendingLeg(
        market_key=key, filled_side="Up", other_side="Down", shares=d(10),
        entry_price=d("0.50"), entry_fee=d(0), opened_at=opened, token_id=m.up_token,
    )
    calls = []
    real_place = rt.executor.place_limit_order

    def place(intent):
        calls.append((intent.kind, float(intent.size)))
        return real_place(intent)

    rt.executor.place_limit_order = place
    real_resolve = main_mod.resolve_fill_amounts

    def slow(*a, **k):
        time.sleep(0.3)
        return real_resolve(*a, **k)

    monkeypatch.setattr(main_mod, "resolve_fill_amounts", slow)
    return rt, m, key, calls


def _change_book(rt, m):
    nb = _dry_book(m.up_token, asks=[("0.50", "49")], bids=[("0.49", "50")])
    nb.hash = "h2"
    rt.store.books[m.up_token] = nb


async def _overlap(rt, m, calls):
    t1 = asyncio.create_task(rt.evaluate())
    await asyncio.sleep(0.1)
    during = set(rt._submitting_set())
    _change_book(rt, m)
    t2 = asyncio.create_task(rt.evaluate())
    await asyncio.gather(t1, t2)
    return during


def test_second_leg_not_resent_while_fill_amount_lookup_waits(monkeypatch):
    rt, m, key, calls = _dup_runtime(monkeypatch, "second_leg")
    during = asyncio.run(_overlap(rt, m, calls))
    assert key in during, "market must stay submitting until the fill is booked"
    assert [c for c in calls if c[0] == "second_leg"] == [("second_leg", 10.0)]
    assert rt._submitting_set() == set()


def test_unwind_not_resent_while_fill_amount_lookup_waits(monkeypatch):
    rt, m, key, calls = _dup_runtime(monkeypatch, "unwind")
    asyncio.run(_overlap(rt, m, calls))
    assert [c for c in calls if c[0] == "unwind"] == [("unwind", 10.0)]
    assert rt._submitting_set() == set()


def test_followup_recheck_skips_when_pending_gone_and_shrinks_to_held(monkeypatch):
    rt, m, key, calls = _dup_runtime(monkeypatch, "second_leg")
    st = rt.strategy
    intent = OrderIntent(token_id=m.down_token, side=Side.BUY, price=0.40, size=10,
                         kind="second_leg", fak=True)
    info = {"kind": "second_leg", "market_key": key, "other_side": "Down", "shares": "10"}
    # Other side already bought by an earlier second leg: nothing left to buy.
    st.ledger.buy(key, "Down", d(10), d("0.40"), d(0))
    assert rt._recheck_followup_intent(key, info, intent) is None
    # Partially matched: shrink to the remainder.
    pos = st.ledger.positions[key]
    pos.down = d(4)
    out = rt._recheck_followup_intent(key, info, intent)
    assert out is not None and out[0].size == pytest.approx(6.0)
    st.state.pending.pop(key)
    assert rt._recheck_followup_intent(key, info, intent) is None
    # First legs are not touched by the follow-up recheck.
    fl = OrderIntent(token_id=m.up_token, side=Side.BUY, price=0.5, size=10, kind="first_leg", fak=True)
    assert rt._recheck_followup_intent(key, {"kind": "first_leg"}, fl)[0] is fl


def test_unwind_recheck_skips_when_nothing_held(monkeypatch):
    rt, m, key, calls = _dup_runtime(monkeypatch, "unwind")
    st = rt.strategy
    intent = OrderIntent(token_id=m.up_token, side=Side.SELL, price=0.49, size=10,
                         kind="unwind", fak=True)
    info = {"kind": "unwind", "market_key": key, "filled_side": "Up", "shares": "10"}
    st.ledger.positions[key].up = d("0.0012")
    assert rt._recheck_followup_intent(key, info, intent) is None


# ------------------------------------------------------------------ item 2

def _settle_setup(monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", True)
    strat = ArbStrategy(L._cfg(dry_run=True))
    m = L._market()
    m.outcome_prices = ["1", "0"]
    key = m.key()
    strat.ledger.buy(key, "Up", d("6"), d("0.40"), d("0"))
    rt = Runtime.__new__(Runtime)
    rt.strategy = strat
    rt.markets = {m.slug: m}
    rt.settled_keys = strat.settled_keys
    rt.risk = SimpleNamespace(reconcile=lambda *a, **k: None)
    rt.fills = LiveFillTracker()
    rt._unconfirmed_fills = []
    rt.store = SimpleNamespace(get=lambda t: None)
    rt._offload_blocking = False
    return rt, strat, m, key


def test_unconfirmed_second_leg_blocks_settlement(monkeypatch):
    rt, strat, m, key = _settle_setup(monkeypatch)
    rt._unconfirmed_fills = [{"order_id": "o2", "info": {"market_key": key, "kind": "second_leg"}}]
    asyncio.run(rt._evaluate_markets_and_settlement(m.end_unix + 1000))
    pos = strat.ledger.positions.get(key)
    assert pos is not None and pos.up == d("6")
    assert key not in rt.settled_keys
    rt._unconfirmed_fills = []
    asyncio.run(rt._evaluate_markets_and_settlement(m.end_unix + 1000))
    assert key in rt.settled_keys


def test_submitting_market_blocks_settlement(monkeypatch):
    rt, strat, m, key = _settle_setup(monkeypatch)
    rt._mark_order_submitting(key)
    asyncio.run(rt._evaluate_markets_and_settlement(m.end_unix + 1000))
    assert key not in rt.settled_keys
    assert strat.ledger.positions[key].up == d("6")


def test_tracker_in_flight_blocks_settlement(monkeypatch):
    rt, strat, m, key = _settle_setup(monkeypatch)
    intent = OrderIntent(token_id=m.down_token, side=Side.BUY, price=0.5, size=6, kind="second_leg")
    rt.fills.register("ord-live", intent, {"market_key": key, "kind": "second_leg"})
    asyncio.run(rt._evaluate_markets_and_settlement(m.end_unix + 1000))
    assert key not in rt.settled_keys
    assert strat.ledger.positions[key].up == d("6")


def test_unfinished_chain_op_blocks_settlement(monkeypatch):
    rt, strat, m, key = _settle_setup(monkeypatch)
    strat._chain_ops["redeem:" + key] = {"op": "redeem", "market_key": key, "status": "unknown"}
    asyncio.run(rt._evaluate_markets_and_settlement(m.end_unix + 1000))
    assert key not in rt.settled_keys


def test_late_fill_after_settle_goes_to_manual_review(monkeypatch):
    rt, strat, m, key = _settle_setup(monkeypatch)
    strat.settled_keys.add(key)
    cash_before = strat.ledger.cash
    info = {"kind": "second_leg", "market_key": key, "other_side": "Down",
            "shares": "6", "price": "0.5", "fee": "0"}
    intent = OrderIntent(token_id=m.down_token, side=Side.BUY, price=0.5, size=6, kind="second_leg", fak=True)
    strat.on_filled(info, intent, filled_size=6, taking_amount=6, making_amount=3)
    assert strat.ledger.cash == cash_before
    pos = strat.ledger.positions.get(key)
    assert pos is None or pos.down == 0
    assert key not in strat.state.pending
    assert len(strat._late_fill_recovery) == 1
    assert strat._late_fill_recovery[0]["status"] == "manual_review"
    data = strat.state_dict()
    assert data["late_fill_recovery"][0]["market_key"] == key


# ------------------------------------------------------------------ item 3

def _live_order_runtime(monkeypatch, resp):
    monkeypatch.setattr(config_mod.cfg, "dry_run", True)
    rt = Runtime(run_root=Path(tempfile.mkdtemp()))
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    m = _dry_market()
    key = m.key()
    rt.markets = {key: m}
    rt.store.books[m.up_token] = _dry_book(m.up_token, asks=[("0.50", "50")], bids=[("0.49", "50")])
    rt.store.books[m.down_token] = _dry_book(m.down_token, asks=[("0.45", "50")], bids=[("0.44", "50")])
    rt.user_feed = object()
    rt.executor = SimpleNamespace(place_limit_order=lambda intent: dict(resp))
    intent = OrderIntent(token_id=m.up_token, side=Side.BUY, price=0.50, size=5,
                         kind="first_leg", fak=True)
    info = {"kind": "first_leg", "market_key": key, "filled_side": "Up",
            "other_side": "Down", "shares": "5", "price": "0.50", "fee": "0"}
    rt.strategy.on_books = lambda *a, **k: [(intent, info)]
    rt.risk.check = lambda *a, **k: None
    return rt, m, key, intent, info


ZERO = {"ok": True, "status": "unfilled", "order_id": "ord-zero", "fak": True,
        "resting": False, "filled_size": 0}


def test_fak_zero_fill_replays_early_matched_event(monkeypatch):
    rt, m, key, intent, info = _live_order_runtime(monkeypatch, ZERO)
    # User channel delivered MATCHED 5 before the submit response returned.
    rt.fills.apply_message({"event_type": "order", "id": "ord-zero", "status": "MATCHED",
                            "size_matched": "5", "making_amount": "2.5", "taking_amount": "5"})
    assert "ord-zero" in rt.fills._unknown_order_events
    asyncio.run(rt._evaluate_markets_and_settlement(int(time.time())))
    assert "ord-zero" not in rt.fills._unknown_order_events
    pos = rt.strategy.ledger.positions.get(key)
    unconfirmed = [u for u in rt._unconfirmed_fills if u.get("order_id") == "ord-zero"]
    assert (pos is not None and pos.up > 0) or unconfirmed


def test_fak_zero_fill_replay_with_fill_does_not_reject_or_unlock(monkeypatch):
    rt, m, key, intent, info = _live_order_runtime(monkeypatch, ZERO)
    rt.fills.apply_message({"event_type": "order", "id": "ord-zero", "status": "MATCHED",
                            "size_matched": "5", "making_amount": "2.5", "taking_amount": "5"})
    rejected = []
    real_rej = rt.strategy.on_rejected

    def rej(i, it, reason=None, **k):
        rejected.append(reason)
        return real_rej(i, it, reason=reason, **k)

    rt.strategy.on_rejected = rej
    asyncio.run(rt._evaluate_markets_and_settlement(int(time.time())))
    assert rejected == []
    # Market stays blocked for a new first leg: inventory or pending exists.
    assert rt.strategy.has_open_first_leg_risk(key) or key in rt._unconfirmed_market_keys()


def test_fak_zero_fill_without_early_event_still_rejects(monkeypatch):
    rt, m, key, intent, info = _live_order_runtime(monkeypatch, ZERO)
    rejected = []
    real_rej = rt.strategy.on_rejected

    def rej(i, it, reason=None, **k):
        rejected.append(reason)
        return real_rej(i, it, reason=reason, **k)

    rt.strategy.on_rejected = rej
    asyncio.run(rt._evaluate_markets_and_settlement(int(time.time())))
    assert len(rejected) == 1
    assert key not in rt.fills.in_flight_market_keys()


# ------------------------------------------------------------------ items 4/5

BAL = "not enough balance"


def test_allowance_halt_not_lifted_by_size_change():
    g = RejectGuard()
    sell = OrderIntent(token_id="up-token", side=Side.SELL, price=0.30, size=6, kind="unwind", fak=True)
    info = {"kind": "unwind", "market_key": "m"}
    assert g.remember(info, sell, "not enough allowance") == "insufficient_allowance"
    smaller = OrderIntent(token_id="up-token", side=Side.SELL, price=0.30, size=5, kind="unwind", fak=True)
    assert g.allow(info, smaller)[0] is False
    bigger = OrderIntent(token_id="up-token", side=Side.SELL, price=0.30, size=9, kind="unwind", fak=True)
    assert g.allow(info, bigger)[0] is False
    # Only explicit evidence releases it.
    assert g.release_allowance_halts() == []
    assert g.allow(info, sell)[0] is False
    assert len(g.release_allowance_halts(evidence="allowance re-check ok")) == 1
    assert g.allow(info, sell)[0] is True


def test_balance_halt_still_released_by_size_change():
    g = RejectGuard()
    sell = OrderIntent(token_id="up-token", side=Side.SELL, price=0.30, size=6, kind="unwind", fak=True)
    info = {"kind": "unwind", "market_key": "m"}
    g.remember(info, sell, BAL)
    smaller = OrderIntent(token_id="up-token", side=Side.SELL, price=0.30, size=5, kind="unwind", fak=True)
    assert g.allow(info, smaller)[0] is True


def test_balance_release_for_buy_covers_fee():
    g = RejectGuard()
    buy = OrderIntent(token_id="down-token", side=Side.BUY, price=0.50, size=6, kind="second_leg", fak=True)
    info = {"kind": "second_leg", "market_key": "m", "fee": "0.05"}
    g.remember(info, buy, BAL)
    g.release_balance_halts_after_reconcile(cash=3.0)
    assert g.allow(info, buy)[0] is False, "cash equals notional but not fee"
    g.release_balance_halts_after_reconcile(cash=3.04)
    assert g.allow(info, buy)[0] is False
    g.release_balance_halts_after_reconcile(cash=3.05)
    assert g.allow(info, buy)[0] is True


def test_balance_release_for_buy_without_fee_basis_stays_halted():
    g = RejectGuard()
    buy = OrderIntent(token_id="down-token", side=Side.BUY, price=0.50, size=6, kind="second_leg", fak=True)
    info = {"kind": "second_leg", "market_key": "m"}
    g.remember(info, buy, BAL)
    g.release_balance_halts_after_reconcile(cash=50.0)
    assert g.allow(info, buy)[0] is False
    g.release_balance_halts_after_reconcile(cash=50.0, fee_estimator=lambda *a: d("0.05"))
    assert g.allow(info, buy)[0] is True


def test_balance_release_for_buy_accounts_for_reserved_cash():
    g = RejectGuard()
    buy = OrderIntent(token_id="down-token", side=Side.BUY, price=0.50, size=6, kind="second_leg", fak=True)
    info = {"kind": "second_leg", "market_key": "m", "fee": "0.05"}
    g.remember(info, buy, BAL)
    g.release_balance_halts_after_reconcile(cash=3.5, reserved_cash=1.0)
    assert g.allow(info, buy)[0] is False
    g.release_balance_halts_after_reconcile(cash=4.05, reserved_cash=1.0)
    assert g.allow(info, buy)[0] is True


# ------------------------------------------------------------------ item 6

def test_unwind_retry_price_after_reject_is_decided_by_book_walk():
    assert not hasattr(ArbStrategy, "_next_unwind_floor")
    assert not hasattr(ArbStrategy, "_unwind_steps")
    m = L._market()
    strat = ArbStrategy(L._cfg(dry_run=True, unwind_max_slip=0.12, hold_to_settlement=False))
    key = m.key()
    strat.ledger.buy(key, "Down", d("10"), d("0.80"), d("0.01"))
    p = PendingLeg(market_key=key, filled_side="Down", other_side="Up", shares=d("10"),
                   entry_price=d("0.80"), entry_fee=d("0.01"), opened_at=0.0, token_id=m.down_token)
    strat.state.pending[key] = p
    up = L._book(m.up_token, asks=[("0.90", "10")], bids=[("0.10", "10")], hash_="u")
    down = L._book(m.down_token, asks=[("0.80", "10")], bids=[("0.79", "4"), ("0.77", "10")], hash_="d")
    prices = []
    for i, ts in enumerate((100, 200, 300)):
        strat._exec_retry_after.clear()
        out = strat._complete_or_unwind(m, up, down, p, now_ts=ts)
        assert out and out[0][1]["kind"] == "unwind"
        prices.append(Decimal(str(out[0][0].min_price)))
        strat.on_rejected(out[0][1], out[0][0], reason="fak not filled", now_ts=ts)
    # Same book: retries keep the walked worst price, not a widening ladder.
    assert prices[0] == prices[1] == prices[2] == d("0.77")
    # Book changes: price follows the book.
    down2 = L._book(m.down_token, asks=[("0.80", "10")], bids=[("0.78", "20")], hash_="d2")
    strat._exec_retry_after.clear()
    out = strat._complete_or_unwind(m, up, down2, p, now_ts=400)
    assert Decimal(str(out[0][0].min_price)) == d("0.78")


# ------------------------------------------------------------------ item 7

class _ChainOps:
    def __init__(self, rt_ref):
        self.rt_ref = rt_ref
        self.threads = []
        self.submits = 0

    def submit_position_tx(self, op, *, condition_id, shares=None, metadata=None):
        self.submits += 1
        self.threads.append(threading.get_ident())
        time.sleep(0.05)
        return {"submitted": True, "handle": object(), "transaction_id": "t1",
                "transaction_hash": None, "shares": None, "error": None}

    def wait_position_tx(self, handle, *, shares_hint=None):
        self.threads.append(threading.get_ident())
        time.sleep(0.05)
        return {"ok": True, "status": "confirmed"}

    def query_position_tx(self, **kw):
        return {"status": "confirmed"}


def test_chain_worker_threads_never_touch_state_or_order_buffer(monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", True)
    rt = Runtime(run_root=Path(tempfile.mkdtemp()))
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt._offload_blocking = True
    ops = _ChainOps(rt)
    rt.strategy.bind_position_ops(ops)
    main_ident = threading.get_ident()
    persist_threads = []
    snapshot_threads = []
    real_flush = rt.persister.flush_sync

    def flush():
        persist_threads.append(threading.get_ident())
        return real_flush()

    rt.persister.flush_sync = flush
    real_state = rt.strategy.state_dict

    def sd():
        snapshot_threads.append(threading.get_ident())
        return real_state()

    rt.strategy.state_dict = sd
    job = {"op": "merge", "market_key": "mk", "condition_id": "0xabc", "shares": "5", "metadata": None}

    async def scenario():
        rt.persister.enqueue_order_line('{"a":1}')
        # Concurrent async flushes while the chain job runs.
        flusher = asyncio.create_task(rt.persister.flush(force=True))
        res = await rt._execute_chain_job_split(job)
        await flusher
        await rt.persister.flush(force=True)
        return res

    res = asyncio.run(scenario())
    assert res["status"] == "confirmed"
    assert ops.threads and all(t != main_ident for t in ops.threads)
    assert all(t == main_ident for t in persist_threads), "persistence must run on the event loop thread"
    assert all(t == main_ident for t in snapshot_threads), "snapshots must be taken on the event loop thread"
    lines = Path(rt.persister.order_path).read_text().splitlines()
    assert lines.count('{"a":1}') == 1
    rec = rt.strategy._chain_ops["merge:mk"]
    assert rec["status"] == "confirmed"


def test_take_orders_is_only_called_from_event_loop_during_chain_jobs(monkeypatch):
    """flush_sync from a worker was the duplicate-take source; workers no longer flush."""
    import inspect
    src = inspect.getsource(Runtime._execute_chain_job_split)
    assert "flush" not in src
    assert not hasattr(Runtime, "_chain_job_worker")


# ------------------------------------------------------------------ item 8

def test_shutdown_marks_slow_chain_worker_unknown_before_persister_close(monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", True)
    rt = Runtime(run_root=Path(tempfile.mkdtemp()))
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    rt._offload_blocking = True
    release = threading.Event()

    class Slow(_ChainOps):
        def submit_position_tx(self, op, **kw):
            self.submits += 1
            release.wait(5)
            return {"submitted": True, "handle": object(), "transaction_id": "t2",
                    "transaction_hash": None, "shares": None, "error": None}

    ops = Slow(rt)
    rt.strategy.bind_position_ops(ops)
    job = {"op": "redeem", "market_key": "mk2", "condition_id": "0xabc", "shares": None, "metadata": None}

    async def scenario():
        task = asyncio.create_task(rt._execute_chain_job_split(job))
        await asyncio.sleep(0.1)
        assert rt.strategy._chain_ops["redeem:mk2"]["status"] == "submitted"
        t0 = time.time()
        await rt._shutdown_chain_workers(timeout=0.2)
        assert time.time() - t0 < 2
        assert rt._chain_accepting() is False
        saved = json.loads(Path(rt.persister.arb_path).read_text())
        assert saved["chain_ops"]["redeem:mk2"]["status"] == "unknown"
        release.set()
        await task

    try:
        asyncio.run(scenario())
    finally:
        release.set()


def test_shutdown_refuses_new_chain_jobs(monkeypatch):
    monkeypatch.setattr(config_mod.cfg, "dry_run", True)
    rt = Runtime(run_root=Path(tempfile.mkdtemp()))
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    ops = _ChainOps(rt)
    rt.strategy.bind_position_ops(ops)
    rt.strategy._deferred_chain_jobs = [{"op": "merge", "market_key": "mk3", "condition_id": "0xabc",
                                        "shares": "5", "metadata": None}]

    async def scenario():
        await rt._shutdown_chain_workers(timeout=0.1)
        await rt._run_deferred_chain_jobs()

    asyncio.run(scenario())
    assert ops.submits == 0
