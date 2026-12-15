"""Regression tests for the 16:29 follow-up tightenings.

1. Reconcile looks up official trade costs before granting unbooked live inventory.
2. Unconfirmed fills reserve cash; MAX_PENDING_LEGS code default is 1.
3. Incomplete position pagination fail-closes, like an incomplete open-order snapshot.
4. A damaged arb_state.json fail-closes and is not overwritten or loaded as a flat book.
5. Unwinds walk the bid book within entry - UNWIND_MAX_SLIP in one attempt.
6. Stability also requires second-leg depth across the observation window.
"""
from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace
from pathlib import Path

from polymarket_arb_paper.books import Book
from polymarket_arb_paper.fees import d
from polymarket_arb_paper.ledger import _q
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.timeutil import fmt, from_unix

from arb_strategy import ArbStrategy, PendingLeg
from execution import (
    LiveExecutor, OrderIntent, Side,
    collect_paginated_items, inventory_costs_from_official_trades,
)
from main import Runtime, apply_exchange_snapshot
from user_ws import LiveFillTracker


def _cfg(**kwargs):
    base = dict(
        dry_run=True,
        starting_cash=200,
        size_fraction=1.0,
        entry_guard_sec=120,
        max_pending_legs=0,
        max_position_per_market=0,
        max_daily_exposure=0,
        min_price=0.01,
        max_price=0.99,
        max_orders_per_minute=0,
        min_net_edge=0.04,
        pending_timeout_sec=8,
        unwind_max_slip=0.05,
        market_allowlist="btc,eth",
        daily_loss_limit=47,
    )
    base.update(kwargs)
    return SimpleNamespace(**base)


def _market(asset="eth", end_unix=10_000, tf="5m", **kwargs) -> Market:
    vals = dict(
        tf=tf, asset=asset, slug=f"{asset}-updown-{tf}-test",
        title=f"{asset} Up or Down test", condition_id="0xabc",
        event_id="1", market_id="1", start_unix=1, end_unix=end_unix,
        start_shanghai=fmt(from_unix(1)), end_shanghai=fmt(from_unix(end_unix)),
        up_token=f"{asset}-up-token", down_token=f"{asset}-down-token",
        fees_enabled=True,
        fee_type="crypto_fees", fee_rate=d("0.01"), fee_exponent=d("1"),
        taker_only=True, rebate_rate=None, taker_base_fee=None,
        maker_base_fee=None, clob_base_fee=None, min_order_size=d("5"),
        tick_size=d("0.01"), accepting_orders=True, active=True, closed=False,
    )
    vals.update(kwargs)
    return Market(**vals)


def _book(asset, asks, bids, hash_="h1") -> Book:
    b = Book(asset_id=asset, hash=hash_, received_at="t")
    b.asks = {d(p): d(s) for p, s in asks}
    b.bids = {d(p): d(s) for p, s in bids}
    return b


def _pair(up_ask="0.40", down_ask="0.45", *, up_sz="10000", down_sz="10000",
          up_bid=None, down_bid=None, up_bid_sz="10000", down_bid_sz="10000",
          hash_="p"):
    if up_bid is None:
        up_bid = str(d(up_ask) - d("0.01"))
    if down_bid is None:
        down_bid = str(d(down_ask) - d("0.01"))
    up = _book("eth-up-token", asks=[(up_ask, up_sz)], bids=[(up_bid, up_bid_sz)], hash_=hash_ + "-u")
    down = _book("eth-down-token", asks=[(down_ask, down_sz)], bids=[(down_bid, down_bid_sz)], hash_=hash_ + "-d")
    return up, down


def _assert_identity(ledger):
    inv = sum((p.up_cost + p.down_cost) for p in ledger.positions.values())
    assert ledger.cash + inv == ledger.starting_cash + ledger.realized_pnl


def _runtime(strat, official):
    rt = Runtime.__new__(Runtime)
    rt.strategy = strat
    rt.fills = LiveFillTracker()
    rt._unconfirmed_fills = []
    rt.risk = SimpleNamespace(record=lambda *a, **k: None, reconcile=lambda *a, **k: None)
    rt.persister = SimpleNamespace(mark_critical=lambda: None)
    rt._lookup_official_fill_amounts = lambda oid, _intent: dict(official)
    return rt


def _first_leg(key="eth-5m:reserve", size=7.473847, price=0.66, fee="0.128826"):
    info = {
        "kind": "first_leg", "market_key": key,
        "filled_side": "Up", "other_side": "Down",
        "shares": str(size), "price": str(price), "fee": str(fee),
    }
    intent = OrderIntent(
        token_id="up-token", side=Side.BUY, price=price, size=size,
        kind="first_leg", fak=True,
    )
    return info, intent


def _opportunity(m, tag="ok"):
    up = _book(m.up_token, asks=[("0.40", "10000")], bids=[("0.39", "10000")], hash_=tag + "-u")
    down = _book(m.down_token, asks=[("0.45", "10000")], bids=[("0.44", "10000")], hash_=tag + "-d")
    return up, down


# ---------- 1. official trade costs at reconcile ----------

def test_trade_costs_from_complete_history_grant_and_debit_once():
    """A complete official trade list supplies the cost; unbooked shares are granted once."""
    rows = [
        {"asset_id": "up-token", "side": "BUY", "taking_amount": 6, "making_amount": 2.40},
    ]
    costs = inventory_costs_from_official_trades(rows, official_sizes={"up-token": 6})
    assert costs is not None
    assert costs["up-token"] == d("2.40")

    strat = ArbStrategy(_cfg(starting_cash="100"))
    key = "eth-5m:trade-cost"
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token"}
    cash_before = strat.ledger.cash
    msgs = apply_exchange_snapshot(
        strat,
        {"up-token": 6, "down-token": 0},
        official_costs=costs,
        now_ts=10_000,
    )
    assert any("扣现金" in m for m in msgs)
    assert strat.ledger.positions[key].up == d("6")
    assert strat.ledger.positions[key].up_cost == d("2.40")
    assert strat.ledger.cash == cash_before - d("2.40")
    assert strat.trading_fail_closed() is False
    _assert_identity(strat.ledger)

    apply_exchange_snapshot(
        strat,
        {"up-token": 6, "down-token": 0},
        official_costs=costs,
        now_ts=20_000,
    )
    assert strat.ledger.cash == cash_before - d("2.40")
    _assert_identity(strat.ledger)


def test_trade_costs_prorate_so_booked_shares_are_not_debited_again():
    strat = ArbStrategy(_cfg(starting_cash="100"))
    key = "eth-5m:partial"
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token"}
    strat.ledger.buy(key, "Up", d("2"), d("0.40"), d("0"))
    cash_after_book = strat.ledger.cash
    # Official still holds 6; trades price the full remaining 6 at 2.40.
    costs = {"up-token": d("2.40")}
    apply_exchange_snapshot(
        strat, {"up-token": 6, "down-token": 0},
        official_costs=costs, now_ts=10_000,
    )
    # Only the 4 unbooked shares (2.40 * 4/6) are debited.
    assert strat.ledger.positions[key].up == d("6")
    assert strat.ledger.cash == cash_after_book - d("1.60")
    _assert_identity(strat.ledger)


def test_incomplete_trade_pages_do_not_invent_costs_and_fail_closed():
    class _Page:
        def __init__(self, items, next_cursor=None, limit_reached=False):
            self.items = items
            self.next_cursor = next_cursor
            self.limit_reached = limit_reached

    class _Paginator:
        def first_page(self):
            return _Page(
                [{"asset_id": "up-token", "side": "BUY", "taking_amount": 6, "making_amount": 2.40}],
                next_cursor="page-2", limit_reached=True,
            )

        def from_cursor(self, cursor):
            raise RuntimeError("cannot page")

    items, complete = collect_paginated_items(_Paginator())
    assert complete is False
    assert items is None

    ex = LiveExecutor.__new__(LiveExecutor)

    class _Client:
        def get_trades(self):
            return _Paginator()

    ex.client = _Client()
    assert LiveExecutor.fetch_official_inventory_costs(ex, official_sizes={"up-token": 6}) is None

    strat = ArbStrategy(_cfg(starting_cash="100"))
    key = "eth-5m:no-partial-cost"
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token"}
    cash_before = strat.ledger.cash
    msgs = apply_exchange_snapshot(
        strat, {"up-token": 6, "down-token": 0},
        official_costs=None, now_ts=10_000,
        token_prices={"up-token": 0.40}, token_values={"up-token": 2.40},
    )
    assert strat.ledger.positions.get(key) is None or strat.ledger.positions[key].is_flat()
    assert strat.ledger.cash == cash_before
    assert strat.trading_fail_closed() is True
    assert any("官方成本" in m or "不补进" in m for m in msgs)
    _assert_identity(strat.ledger)


def test_empty_complete_trade_list_is_success_but_unbooked_inventory_fail_closes():
    costs = inventory_costs_from_official_trades([], official_sizes={"up-token": 6})
    assert costs == {}
    strat = ArbStrategy(_cfg(starting_cash="100"))
    strat.state.token_map["eth-5m:empty-trades"] = {"Up": "up-token", "Down": "down-token"}
    cash_before = strat.ledger.cash
    apply_exchange_snapshot(
        strat, {"up-token": 6, "down-token": 0},
        official_costs=costs, now_ts=10_000,
    )
    assert strat.ledger.cash == cash_before
    assert strat.trading_fail_closed() is True
    _assert_identity(strat.ledger)


def test_buy_without_making_is_not_priced_from_quote():
    rows = [
        {"asset_id": "up-token", "side": "BUY", "taking_amount": 6, "price": 0.40},
    ]
    costs = inventory_costs_from_official_trades(rows, official_sizes={"up-token": 6})
    assert costs is not None
    assert "up-token" not in costs


def test_size_mismatch_between_trades_and_holdings_omits_cost():
    rows = [
        {"asset_id": "up-token", "side": "BUY", "taking_amount": 3, "making_amount": 1.20},
    ]
    costs = inventory_costs_from_official_trades(rows, official_sizes={"up-token": 6})
    assert costs is not None
    assert "up-token" not in costs


# ---------- 2. cash reservation + MAX_PENDING_LEGS default ----------

def test_unconfirmed_fill_reserves_cash_without_breaking_identity():
    import config as config_mod

    strat = ArbStrategy(_cfg(starting_cash="100"))
    cash_before = strat.ledger.cash
    info, intent = _first_leg()
    official = {"making_amount": None, "taking_amount": None}
    rt = _runtime(strat, official)
    # 2026-12-15: buy reserve is capped at the submitted FAK amount
    # (7.473847 x 0.66 floored to cents = 4.93) instead of quote + fee.
    quoted = _q(d("4.93"))

    prev = config_mod.cfg.dry_run
    config_mod.cfg.dry_run = False
    try:
        rt._defer_unconfirmed_fill(info, intent, 7.473847, order_id="ord-lock")
        assert strat.ledger.cash == cash_before
        assert strat.available_cash() == cash_before - quoted
        assert strat._reserved_cash == quoted
        _assert_identity(strat.ledger)

        official["making_amount"] = 4.805021
        official["taking_amount"] = 7.473847
        rt._retry_unconfirmed_fills()
        assert not rt._unconfirmed_fills
        assert strat._reserved_cash == 0
        assert strat.available_cash() == strat.ledger.cash
        assert strat.ledger.cash == cash_before - d("4.805021")
        _assert_identity(strat.ledger)
    finally:
        config_mod.cfg.dry_run = prev


def test_reserved_cash_blocks_another_market_from_opening():
    import config as config_mod

    # Only enough cash for one first-leg-sized buy once the reservation is on.
    strat = ArbStrategy(_cfg(starting_cash="5.2", size_fraction=1.0, min_net_edge=0.02))
    info, intent = _first_leg(key="eth-5m:locked", size=7.473847, price=0.66, fee="0.128826")
    official = {"making_amount": None, "taking_amount": None}
    rt = _runtime(strat, official)
    prev = config_mod.cfg.dry_run
    config_mod.cfg.dry_run = False
    try:
        rt._defer_unconfirmed_fill(info, intent, 7.473847, order_id="ord-block")
        assert strat.available_cash() < d("1")
        m = _market(asset="btc", slug="btc-updown-5m-other")
        up, down = _opportunity(m, "other")
        strat.seed_book_history(m, up, down, 100)
        assert strat.on_books(m, up, down, now_ts=100) == []
        assert strat.ledger.cash == d("5.2")
        _assert_identity(strat.ledger)
    finally:
        config_mod.cfg.dry_run = prev


def test_max_pending_legs_code_default_is_one():
    root = Path(__file__).resolve().parents[1]
    cfg_src = (root / "config.py").read_text(encoding="utf-8")
    example = (root / ".env.example").read_text(encoding="utf-8")
    assert 'os.getenv("MAX_PENDING_LEGS", "1")' in cfg_src
    assert "MAX_PENDING_LEGS=1" in example
    assert 'os.getenv("MAX_PENDING_LEGS", "0")' not in cfg_src


# ---------- 3. incomplete position pagination fail-closes ----------

def test_incomplete_position_snapshot_fail_closes_and_blocks_legs():
    strat = ArbStrategy(_cfg())
    msgs = apply_exchange_snapshot(strat, None, now_ts=10_000)
    assert strat.trading_fail_closed() is True
    assert any("持仓" in m and "分页" in m for m in msgs)
    m = _market()
    up, down = _opportunity(m, "halt")
    strat.seed_book_history(m, up, down, 100)
    assert strat.on_books(m, up, down, now_ts=100) == []

    # Already-booked first legs must not send a new second leg either.
    pkey = m.key()
    p = PendingLeg(
        market_key=pkey, filled_side="Up", other_side="Down",
        shares=d("10"), entry_price=d("0.40"), entry_fee=d("0.01"),
        opened_at=90.0, token_id=m.up_token,
    )
    strat.state.pending[pkey] = p
    strat.ledger.buy(pkey, "Up", p.shares, p.entry_price, p.entry_fee)
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=100)
    assert all(info["kind"] != "first_leg" for _, info in intents)
    assert all(info["kind"] != "second_leg" for _, info in intents)


def test_empty_complete_position_snapshot_is_not_failure():
    strat = ArbStrategy(_cfg(starting_cash="100"))
    msgs = apply_exchange_snapshot(strat, {}, now_ts=10_000)
    assert strat.trading_fail_closed() is False
    assert strat._have_exchange_snapshot is True
    assert not any("分页" in m for m in msgs)


def test_fetch_account_snapshot_discards_incomplete_pages():
    class _Page:
        def __init__(self, items, next_cursor=None, limit_reached=False):
            self.items = items
            self.next_cursor = next_cursor
            self.limit_reached = limit_reached

    class _Paginator:
        def first_page(self):
            return _Page(
                [{"asset_id": "up-token", "current_size": 6, "current_price": 0.4, "current_value": 2.4}],
                next_cursor="page-2", limit_reached=True,
            )

        def from_cursor(self, cursor):
            raise RuntimeError("cannot page")

    ex = LiveExecutor.__new__(LiveExecutor)

    class _Client:
        def list_positions(self):
            return _Paginator()

        def get_balance_allowance(self, asset_type="COLLATERAL"):
            return {"balance": 100_000_000}

    ex.client = _Client()
    sizes, cash, marks = LiveExecutor.fetch_account_snapshot(ex)
    assert sizes is None
    # Cash may still be fetched; positions must not be taken from page 1.
    assert marks == {} or sizes is None
    strat = ArbStrategy(_cfg())
    apply_exchange_snapshot(strat, sizes, cash)
    assert strat.trading_fail_closed() is True


def test_fetch_account_snapshot_empty_list_is_complete():
    ex = LiveExecutor.__new__(LiveExecutor)

    class _Client:
        def list_positions(self):
            return []

        def get_balance_allowance(self, asset_type="COLLATERAL"):
            return {"balance": 196_000_000}

    ex.client = _Client()
    sizes, cash, marks = LiveExecutor.fetch_account_snapshot(ex)
    assert sizes == {}
    assert marks == {}
    assert cash == 196.0
    strat = ArbStrategy(_cfg())
    apply_exchange_snapshot(strat, sizes, cash)
    assert strat.trading_fail_closed() is False


# ---------- 4. damaged arb_state.json ----------

def test_corrupt_state_file_fail_closes_and_is_not_overwritten(tmp_path: Path):
    path = tmp_path / "arb_state.json"
    damaged = "{not valid json"
    path.write_text(damaged, encoding="utf-8")
    strat = ArbStrategy.load(_cfg(starting_cash="100"), path=str(path))
    assert strat.trading_fail_closed() is True
    assert strat._state_unreadable is True
    assert strat.may_persist_state() is False
    assert path.read_text(encoding="utf-8") == damaged
    strat.ledger.cash = d("1")
    strat.save_state()
    assert path.read_text(encoding="utf-8") == damaged
    m = _market()
    up, down = _opportunity(m, "corrupt")
    strat.seed_book_history(m, up, down, 100)
    assert strat.on_books(m, up, down, now_ts=100) == []


def test_missing_state_file_still_starts_a_fresh_book(tmp_path: Path):
    path = tmp_path / "arb_state.json"
    assert not path.exists()
    strat = ArbStrategy.load(_cfg(starting_cash="100"), path=str(path))
    assert strat.trading_fail_closed() is False
    assert strat._state_unreadable is False
    assert strat.ledger.cash == d("100")
    strat.save_state()
    assert path.exists()


def test_non_object_state_json_is_treated_as_corrupt(tmp_path: Path):
    path = tmp_path / "arb_state.json"
    path.write_text("[]\n", encoding="utf-8")
    strat = ArbStrategy.load(_cfg(), path=str(path))
    assert strat.trading_fail_closed() is True
    assert path.read_text(encoding="utf-8") == "[]\n"


# ---------- 5. unwind walks bids within the cap ----------

def test_unwind_walks_deeper_bids_within_entry_slip_cap():
    m = _market()
    strat = ArbStrategy(_cfg(unwind_max_slip=0.05, pending_timeout_sec=1))
    p = PendingLeg(
        market_key=m.key(), filled_side="Up", other_side="Down",
        shares=d("6"), entry_price=d("0.72"), entry_fee=d("0.01"),
        opened_at=0.0, token_id=m.up_token,
    )
    strat.state.pending[p.market_key] = p
    strat.ledger.buy(p.market_key, "Up", p.shares, p.entry_price, p.entry_fee)
    price_only = strat._unwind_entry_floor(d("0.72"))
    assert price_only == d("0.67")
    hard = strat._unwind_entry_floor(
        d("0.72"), shares=p.shares, entry_fee=p.entry_fee, market=m,
    )
    # Round-trip taker fees raise the floor above entry-slip.
    assert hard is not None and hard > price_only
    # Best bid only has 2; deeper levels at/above the fee-aware floor are used.
    up = _book(
        m.up_token,
        asks=[("0.90", "20")],
        bids=[("0.70", "2"), ("0.68", "3"), ("0.67", "5"), ("0.60", "100")],
        hash_="walk-u",
    )
    down = _book(m.down_token, asks=[("0.90", "20")], bids=[("0.10", "20")], hash_="walk-d")
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=30)
    assert intents and intents[0][1]["kind"] == "unwind"
    intent = intents[0][0]
    filled, worst, levels = strat._walk_unwind_bids(up, d("6"), hard)
    assert filled == intent.size
    assert Decimal(str(intent.min_price)) == worst
    assert Decimal(str(intent.min_price)) >= hard
    # Levels below the fee-aware floor must not be included.
    assert all(px >= hard for px, _ in levels)
    assert d("0.60") not in {px for px, _ in levels}


def test_unwind_does_not_walk_through_the_slip_cap():
    m = _market()
    strat = ArbStrategy(_cfg(unwind_max_slip=0.05, pending_timeout_sec=1))
    p = PendingLeg(
        market_key=m.key(), filled_side="Up", other_side="Down",
        shares=d("6"), entry_price=d("0.72"), entry_fee=d("0.01"),
        opened_at=0.0, token_id=m.up_token,
    )
    strat.state.pending[p.market_key] = p
    strat.ledger.buy(p.market_key, "Up", p.shares, p.entry_price, p.entry_fee)
    up = _book(m.up_token, asks=[("0.90", "20")], bids=[("0.04", "100"), ("0.03", "100")], hash_="cap-u")
    down = _book(m.down_token, asks=[("0.90", "20")], bids=[("0.10", "20")], hash_="cap-d")
    assert strat._complete_or_unwind(m, up, down, p, now_ts=30) == []
    assert p.shares == d("6")


# ---------- 6. stability window also checks second-leg depth ----------

def test_thin_second_leg_depth_in_window_blocks_entry_even_if_current_book_is_deep():
    m = _market()
    strat = ArbStrategy(_cfg(min_net_edge=0.02))
    # Historical window: opposite depth is too thin for 1.5x the planned size.
    thin_up, thin_down = _pair("0.40", "0.45", up_sz="8", down_sz="8", hash_="thin")
    strat.seed_book_history(m, thin_up, thin_down, 100, span=5, step=1.0)
    # Current book looks deep enough, but the window had thin second-leg depth.
    deep_up, deep_down = _pair("0.40", "0.45", up_sz="80", down_sz="80", hash_="deep")
    assert strat.on_books(m, deep_up, deep_down, now_ts=100) == []


def test_stable_deep_second_leg_depth_still_allows_entry():
    m = _market()
    strat = ArbStrategy(_cfg(min_net_edge=0.02))
    up, down = _opportunity(m, "deepok")
    strat.seed_book_history(m, up, down, 100, span=5, step=1.0)
    intents = strat.on_books(m, up, down, now_ts=100)
    assert len(intents) == 1 and intents[0][1]["kind"] == "first_leg"
