"""Dry-run realism: observed-book FAK fills, configurable order latency,
and dry-run loser write-off from the official 1/0 result only.
"""
from __future__ import annotations

import asyncio
import inspect
import time
from decimal import Decimal
from types import SimpleNamespace

import pytest

from polymarket_arb_paper.books import Book
from polymarket_arb_paper.fees import d
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.timeutil import fmt, from_unix

import config as config_mod
from arb_strategy import ArbStrategy
from execution import DryRunExecutor, LiveExecutor, OrderIntent, Side, interpret_execution
from market_store import BookStore
import main as main_mod
from state_io import uninstall_async_print


@pytest.fixture(autouse=True)
def _restore_print():
    # Runtime.__init__ routes print() through the async printer; undo it so
    # later capsys-based tests still see strategy logs.
    yield
    uninstall_async_print()


def _book(asset, asks=(), bids=()) -> Book:
    b = Book(asset_id=asset, hash="h", received_at=time.strftime("%Y-%m-%dT%H:%M:%S+08:00"))
    b.asks = {d(p): d(s) for p, s in asks}
    b.bids = {d(p): d(s) for p, s in bids}
    b.exchange_ts_ms = int(time.time() * 1000)
    return b


def _store(**books) -> BookStore:
    st = BookStore()
    for tok, bk in books.items():
        st.books[tok] = bk
    return st


def _buy(token="tok-up", price=0.50, size=10, **kw):
    base = dict(
        token_id=token, side=Side.BUY, price=price, size=size, kind="first_leg",
        fak=True, max_price=price, tick_size=0.01, lot_size=0.01, min_order_size=0.01,
    )
    base.update(kw)
    return OrderIntent(**base)


def _sell(token="tok-up", price=0.40, size=10, **kw):
    base = dict(
        token_id=token, side=Side.SELL, price=price, size=size, kind="unwind",
        fak=True, min_price=price, tick_size=0.01, lot_size=0.01, min_order_size=0.01,
    )
    base.update(kw)
    return OrderIntent(**base)


# ---------------- item 1: observed book FAK ----------------

def test_dry_run_buy_walks_observed_asks_within_limit(tmp_path):
    ex = DryRunExecutor(log_path=str(tmp_path / "o.jsonl"))
    ex.bind_book_source(_store(**{"tok-up": _book("tok-up", asks=[("0.48", "4"), ("0.50", "3"), ("0.52", "100")])}))
    intent = _buy(price=0.50, size=10)
    resp = ex.place_limit_order(intent)
    assert resp["filled_size"] == pytest.approx(7)
    assert resp["cancelled_size"] == pytest.approx(3)
    assert resp["status"] == "partial"
    assert resp["resting"] is False
    # 4 @ 0.48 + 3 @ 0.50 = 3.42 USDC
    assert resp["making_amount"] == pytest.approx(3.42)
    assert resp["taking_amount"] == pytest.approx(7)
    fill = interpret_execution(resp, intent)
    assert fill.filled is True and fill.filled_size == pytest.approx(7)


def test_dry_run_buy_full_fill_at_better_observed_price(tmp_path):
    ex = DryRunExecutor(log_path=str(tmp_path / "o.jsonl"))
    ex.bind_book_source(_store(**{"tok-up": _book("tok-up", asks=[("0.45", "50")])}))
    resp = ex.place_limit_order(_buy(price=0.50, size=10))
    # Amount-sized FAK buy: 10 x 0.50 = 5.00 USDC buys 5 / 0.45 = 11.111... shares.
    assert resp["buy_amount_usdc"] == pytest.approx(5.0)
    assert resp["filled_size"] == pytest.approx(5.0 / 0.45)
    assert resp["status"] == "matched"
    assert resp["making_amount"] == pytest.approx(5.0)


def test_dry_run_buy_no_liquidity_within_limit_is_killed(tmp_path):
    ex = DryRunExecutor(log_path=str(tmp_path / "o.jsonl"))
    ex.bind_book_source(_store(**{"tok-up": _book("tok-up", asks=[("0.55", "50")])}))
    intent = _buy(price=0.50, size=10)
    resp = ex.place_limit_order(intent)
    assert resp["filled_size"] == 0
    assert resp["cancelled_size"] == pytest.approx(10)
    assert interpret_execution(resp, intent).filled is False


def test_dry_run_sell_walks_observed_bids_above_floor(tmp_path):
    ex = DryRunExecutor(log_path=str(tmp_path / "o.jsonl"))
    ex.bind_book_source(_store(**{"tok-up": _book("tok-up", bids=[("0.42", "2"), ("0.40", "3"), ("0.30", "100")])}))
    resp = ex.place_limit_order(_sell(price=0.40, size=10))
    assert resp["filled_size"] == pytest.approx(5)
    assert resp["cancelled_size"] == pytest.approx(5)
    assert resp["taking_amount"] == pytest.approx(2 * 0.42 + 3 * 0.40)


def test_dry_run_missing_observed_book_does_not_assume_fill(tmp_path):
    ex = DryRunExecutor(log_path=str(tmp_path / "o.jsonl"))
    ex.bind_book_source(_store())
    intent = _buy(price=0.50, size=10)
    resp = ex.place_limit_order(intent)
    assert resp["filled_size"] == 0
    assert resp["book_source"] == "no_observed_book"
    assert interpret_execution(resp, intent).filled is False


def test_dry_run_reads_book_at_fill_time_not_decision_time(tmp_path):
    store = _store(**{"tok-up": _book("tok-up", asks=[("0.50", "50")])})
    ex = DryRunExecutor(log_path=str(tmp_path / "o.jsonl"))
    ex.bind_book_source(store)
    # Book thins before the (simulated) order arrives.
    store.books["tok-up"] = _book("tok-up", asks=[("0.50", "2")])
    resp = ex.place_limit_order(_buy(price=0.50, size=10))
    assert resp["filled_size"] == pytest.approx(2)


def test_explicit_test_levels_still_win_over_observed_book(tmp_path):
    ex = DryRunExecutor(log_path=str(tmp_path / "o.jsonl"))
    ex.bind_book_source(_store(**{"tok-up": _book("tok-up", asks=[("0.50", "50")])}))
    ex.fak_book_levels = [(0.50, 1)]
    resp = ex.place_limit_order(_buy(price=0.50, size=10))
    assert resp["filled_size"] == pytest.approx(1)


def test_runtime_binds_observed_book_only_in_dry_run(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    prev = config_mod.cfg.dry_run
    try:
        config_mod.cfg.dry_run = True
        rt = main_mod.Runtime(run_root=tmp_path)
        assert isinstance(rt.executor, DryRunExecutor)
        assert rt.executor.use_observed_book is True
        assert rt.executor._book_source is rt.store
    finally:
        config_mod.cfg.dry_run = prev


def test_live_executor_has_no_observed_book_binding():
    assert not hasattr(LiveExecutor, "bind_book_source")
    src = inspect.getsource(LiveExecutor.place_limit_order)
    assert "observed" not in src and "simulate_fak_fill" not in src
    fak_src = inspect.getsource(LiveExecutor._place_fak)
    assert "simulate_fak_fill" not in fak_src and "book_source" not in fak_src


# ---------------- item 2: latency ----------------

def test_latency_default_disabled_and_parsing(monkeypatch):
    monkeypatch.delenv("DRY_RUN_ORDER_LATENCY_SEC", raising=False)
    assert config_mod._env_nonneg_float("DRY_RUN_ORDER_LATENCY_SEC") == 0.0
    monkeypatch.setenv("DRY_RUN_ORDER_LATENCY_SEC", "abc")
    assert config_mod._env_nonneg_float("DRY_RUN_ORDER_LATENCY_SEC") == 0.0
    monkeypatch.setenv("DRY_RUN_ORDER_LATENCY_SEC", "-1")
    assert config_mod._env_nonneg_float("DRY_RUN_ORDER_LATENCY_SEC") == 0.0
    monkeypatch.setenv("DRY_RUN_ORDER_LATENCY_SEC", "0.25")
    assert config_mod._env_nonneg_float("DRY_RUN_ORDER_LATENCY_SEC") == pytest.approx(0.25)
    assert config_mod.cfg.dry_run_order_latency_sec == 0.0


def _market(asset="eth", end_unix=None) -> Market:
    if end_unix is None:
        end_unix = int(time.time()) + 600
    return Market(
        tf="5m", asset=asset, slug=f"{asset}-updown-5m-test",
        title=f"{asset} Up or Down test", condition_id="0xabc",
        event_id="1", market_id="1", start_unix=1, end_unix=end_unix,
        start_shanghai=fmt(from_unix(1)), end_shanghai=fmt(from_unix(end_unix)),
        up_token=f"{asset}-up-token", down_token=f"{asset}-down-token",
        fees_enabled=True, fee_type="crypto_fees", fee_rate=d("0.01"), fee_exponent=d("1"),
        taker_only=True, rebate_rate=None, taker_base_fee=None,
        maker_base_fee=None, clob_base_fee=None, min_order_size=d("5"),
        tick_size=d("0.01"), accepting_orders=True, active=True, closed=False,
    )


def _run_one_intent(tmp_path, monkeypatch, *, latency, change_during_wait, asks=None):
    monkeypatch.chdir(tmp_path)
    rt = main_mod.Runtime(run_root=tmp_path)
    market = _market()
    rt.markets = {market.key(): market}
    tok = market.up_token
    rt.store.books[tok] = _book(tok, asks=asks or [("0.50", "50")], bids=[("0.49", "50")])
    rt.store.books[market.down_token] = _book(market.down_token, asks=[("0.52", "50")], bids=[("0.51", "50")])
    intent = _buy(token=tok, price=0.50, size=10)
    info = {"kind": "first_leg", "market_key": market.key(), "filled_side": "Up",
            "other_side": "Down", "shares": "10", "price": "0.50", "fee": "0"}
    rt.strategy.on_books = lambda *a, **k: [(intent, info)]
    monkeypatch.setattr(config_mod.cfg, "dry_run_order_latency_sec", latency)
    waits = []

    async def body():
        real_sleep = asyncio.sleep

        async def fake_sleep(sec, *a, **k):
            waits.append(sec)
            if change_during_wait:
                # Book disappears within the limit while the order is in flight.
                rt.store.books[tok] = _book(tok, asks=[("0.50", "3")], bids=[("0.49", "50")])
            await real_sleep(0)

        monkeypatch.setattr(main_mod.asyncio, "sleep", fake_sleep)
        await rt._evaluate_markets_and_settlement(int(time.time()))

    asyncio.run(body())
    return rt, market, waits


def test_latency_disabled_fills_against_decision_book(tmp_path, monkeypatch):
    rt, market, waits = _run_one_intent(tmp_path, monkeypatch, latency=0.0, change_during_wait=True)
    assert waits == []
    pos = rt.strategy.ledger.positions.get(market.key())
    assert pos is not None and pos.up == d("10")


def test_latency_enabled_waits_then_reads_book_again(tmp_path, monkeypatch):
    rt, market, waits = _run_one_intent(tmp_path, monkeypatch, latency=0.3, change_during_wait=True)
    assert waits == [pytest.approx(0.3)]
    pos = rt.strategy.ledger.positions.get(market.key())
    # Only 3 shares remained at 0.50 after the wait: partial fill booked.
    assert pos is not None and pos.up == d("3")
    assert pos.up_cost == d("1.5")


def test_latency_ignored_when_not_dry_run(monkeypatch):
    rt = main_mod.Runtime.__new__(main_mod.Runtime)
    monkeypatch.setattr(config_mod.cfg, "dry_run", False)
    monkeypatch.setattr(config_mod.cfg, "dry_run_order_latency_sec", 5.0)
    assert rt._dry_run_latency_sec() == 0.0


# ---------------- item 3: dry-run loser write-off ----------------

def _scfg(**kw):
    base = dict(
        dry_run=True, starting_cash=162.31, size_fraction=0.03, entry_guard_sec=45,
        max_pending_legs=0, max_position_per_market=0, max_daily_exposure=0,
        min_price=0.01, max_price=0.99, max_orders_per_minute=0,
    )
    base.update(kw)
    return SimpleNamespace(**base)


def _loser_strategy(dry_run):
    strat = ArbStrategy(_scfg(dry_run=dry_run))
    m = _market("sol", end_unix=10_000)
    key = m.key()
    strat.ledger.buy(key, "Down", d("15"), d("0.51"), d("0"))
    return strat, m, key


def test_dry_run_loser_only_written_off_from_official_result():
    strat, m, key = _loser_strategy(True)
    cash_before = strat.ledger.cash
    realized_before = strat.ledger.realized_pnl
    m.outcome_prices = ["1", "0"]  # Up wins officially -> Down is the loser
    assert strat._have_exchange_snapshot is False
    events = strat.settle_market(m)
    assert [ev["action"] for ev in events] == ["expire_losing_zero"]
    assert strat.ledger.cash == cash_before
    assert strat.ledger.realized_pnl < realized_before
    pos = strat.ledger.positions.get(key)
    assert pos is None or pos.is_flat()


def test_dry_run_loser_only_waits_until_official_result_is_1_0():
    strat, m, key = _loser_strategy(True)
    m.outcome_prices = ["0.99", "0.01"]
    assert strat.settle_market(m) == []
    assert strat.ledger.positions[key].down == d("15")


def test_dry_run_winner_only_redeemed_at_official_result():
    strat, m, key = _loser_strategy(True)
    cash_before = strat.ledger.cash
    m.outcome_prices = ["0", "1"]  # Down wins
    events = strat.settle_market(m)
    assert [ev["action"] for ev in events] == ["redeem"]
    assert strat.ledger.cash == cash_before + d("15")


def test_live_loser_only_still_waits_for_exchange_reconcile():
    strat, m, key = _loser_strategy(False)
    m.outcome_prices = ["1", "0"]
    assert strat.settle_market(m) == []
    assert strat.ledger.positions[key].down == d("15")


# ---------------- item 2: amount-sized FAK buys ----------------

def test_amount_buy_overfill_when_asks_below_cap(tmp_path):
    ex = DryRunExecutor(log_path=str(tmp_path / "o.jsonl"))
    ex.bind_book_source(_store(**{"tok-up": _book("tok-up", asks=[("0.40", "100")])}))
    intent = _buy(price=0.50, size=10)
    resp = ex.place_limit_order(intent)
    # 10 x 0.50 = 5.00 USDC / 0.40 = 12.5 shares, more than the intended 10.
    assert resp["filled_size"] == pytest.approx(12.5)
    assert resp["making_amount"] == pytest.approx(5.0)
    assert resp["overfill_size"] == pytest.approx(2.5)
    assert resp["cancelled_size"] == 0
    fill = interpret_execution(resp, intent)
    assert fill.filled is True and fill.filled_size == pytest.approx(12.5)


def test_amount_buy_walks_levels_and_stops_above_cap(tmp_path):
    ex = DryRunExecutor(log_path=str(tmp_path / "o.jsonl"))
    ex.bind_book_source(_store(**{"tok-up": _book("tok-up", asks=[("0.40", "5"), ("0.50", "100"), ("0.51", "100")])}))
    resp = ex.place_limit_order(_buy(price=0.50, size=10))
    # 5.00 USDC: 5 @ 0.40 = 2.00, remaining 3.00 @ 0.50 = 6 shares; 0.51 not taken.
    assert resp["filled_size"] == pytest.approx(11)
    assert resp["making_amount"] == pytest.approx(5.0)
    assert resp["status"] == "matched"


def test_amount_buy_partial_when_liquidity_within_cap_runs_out(tmp_path):
    ex = DryRunExecutor(log_path=str(tmp_path / "o.jsonl"))
    ex.bind_book_source(_store(**{"tok-up": _book("tok-up", asks=[("0.50", "4"), ("0.60", "100")])}))
    resp = ex.place_limit_order(_buy(price=0.50, size=10))
    assert resp["filled_size"] == pytest.approx(4)
    assert resp["making_amount"] == pytest.approx(2.0)
    assert resp["buy_amount_unspent"] == pytest.approx(3.0)
    assert resp["status"] == "partial"


def test_amount_is_floored_to_cents_like_live(tmp_path):
    from execution import dry_run_fak_buy_amount
    amount, cap = dry_run_fak_buy_amount(_buy(price=0.33, size=6.41))
    assert str(amount) == "2.11"  # 6.41 x 0.33 = 2.1153 -> 2.11
    assert float(cap) == pytest.approx(0.33)


def test_sell_still_sized_by_shares(tmp_path):
    ex = DryRunExecutor(log_path=str(tmp_path / "o.jsonl"))
    ex.bind_book_source(_store(**{"tok-up": _book("tok-up", bids=[("0.60", "100")])}))
    resp = ex.place_limit_order(_sell(price=0.40, size=10))
    assert resp["filled_size"] == pytest.approx(10)
    assert resp["making_amount"] == pytest.approx(10)
    assert resp["taking_amount"] == pytest.approx(6.0)
    assert "buy_amount_usdc" not in resp


def test_overfill_is_booked_at_actual_shares(tmp_path, monkeypatch):
    rt, market, waits = _run_one_intent(
        tmp_path, monkeypatch, latency=0.0, change_during_wait=False,
        asks=[("0.25", "100")],
    )
    pos = rt.strategy.ledger.positions.get(market.key())
    # intent 10 @ 0.50 -> 5.00 USDC / 0.25 = 20 shares booked, cost 5.00.
    assert pos is not None and pos.up == d("20")
    assert pos.up_cost == d("5")


# ---------------- item 5: stale observed book ----------------

def _stale_book(asset, asks, bids=(), age=60, no_time=False):
    b = _book(asset, asks=asks, bids=bids)
    if no_time:
        b.exchange_ts_ms = None
        b.received_at = ""
    else:
        b.exchange_ts_ms = int((time.time() - age) * 1000)
    return b


def test_stale_threshold_matches_main():
    from execution import DRY_RUN_BOOK_STALE_SEC
    assert DRY_RUN_BOOK_STALE_SEC == main_mod.BOOK_STALE_SEC == 30


def test_stale_observed_book_buy_is_not_filled(tmp_path):
    ex = DryRunExecutor(log_path=str(tmp_path / "o.jsonl"))
    ex.bind_book_source(_store(**{"tok-up": _stale_book("tok-up", [("0.40", "100")], age=60)}))
    intent = _buy(price=0.50, size=10)
    resp = ex.place_limit_order(intent)
    assert resp["filled_size"] == 0
    assert resp["book_source"] == "observed_book_stale"
    assert interpret_execution(resp, intent).filled is False


def test_stale_observed_book_sell_is_not_filled(tmp_path):
    ex = DryRunExecutor(log_path=str(tmp_path / "o.jsonl"))
    ex.bind_book_source(_store(**{"tok-up": _stale_book("tok-up", [], bids=[("0.60", "100")], age=31)}))
    resp = ex.place_limit_order(_sell(price=0.40, size=10))
    assert resp["filled_size"] == 0
    assert resp["book_source"] == "observed_book_stale"


def test_observed_book_without_time_is_not_filled(tmp_path):
    ex = DryRunExecutor(log_path=str(tmp_path / "o.jsonl"))
    ex.bind_book_source(_store(**{"tok-up": _stale_book("tok-up", [("0.40", "100")], no_time=True)}))
    resp = ex.place_limit_order(_buy(price=0.50, size=10))
    assert resp["filled_size"] == 0
    assert resp["book_source"] == "observed_book_stale"


def test_observed_book_within_30s_still_fills(tmp_path):
    ex = DryRunExecutor(log_path=str(tmp_path / "o.jsonl"))
    ex.bind_book_source(_store(**{"tok-up": _stale_book("tok-up", [("0.50", "100")], age=20)}))
    resp = ex.place_limit_order(_buy(price=0.50, size=10))
    assert resp["filled_size"] == pytest.approx(10)


def test_missing_book_still_unfilled(tmp_path):
    ex = DryRunExecutor(log_path=str(tmp_path / "o.jsonl"))
    ex.bind_book_source(_store())
    resp = ex.place_limit_order(_buy(price=0.50, size=10))
    assert resp["filled_size"] == 0
    assert resp["book_source"] == "no_observed_book"
