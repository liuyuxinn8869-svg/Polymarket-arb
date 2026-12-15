"""Regression tests for the five leftover ready-version fixes.

1. Stability must also reject a first-leg ask move above the cap.
2. Second-leg FAK overfill leftover is unwound, never shrunk or dropped.
3. Live fills without official making are not booked at quote+fee.
4. Recovery of live unbooked inventory debits official cost or fail-closes.
5. Startup must get a complete open-order snapshot or fail closed.
"""
from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace

from polymarket_arb_paper.books import Book
from polymarket_arb_paper.fees import d
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.timeutil import fmt, from_unix

from arb_strategy import ArbStrategy, BookSample, PendingLeg
from execution import (
    LiveExecutor, OrderIntent, Side, official_amounts_usable,
    resolve_fill_amounts, should_book_official_fill,
    fetch_complete_open_orders, collect_paginated_items,
)
from user_ws import LiveFillTracker, UserFillDelta, adopt_open_entry_orders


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


def _pair(up_ask, down_ask, up_sz="10000", down_sz="10000",
          up_bid=None, down_bid=None, up_bid_sz="20000", down_bid_sz="20000",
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


def _sample(ts, *, up_mid, down_mid, up_ask, down_ask, edge_ok=True):
    return BookSample(
        ts=float(ts), pair_hash=f"h{ts}",
        up_mid=d(up_mid), down_mid=d(down_mid),
        up_ask=d(up_ask), down_ask=d(down_ask),
        edge_ok=edge_ok,
    )


# ---------- 1. ask stability ----------

def test_widening_spread_with_flat_mid_blocks_entry():
    """The original mid-only filter missed this: bid 0.39/ask 0.40 → bid 0.37/ask 0.42.

    Mid stays 0.395, but the first-leg ask moved 0.02 > 0.01.
    """
    strat = ArbStrategy(_cfg())
    m = _market()
    key = m.key()
    samples = []
    for t in range(95, 100):
        samples.append(_sample(t, up_mid="0.395", down_mid="0.445", up_ask="0.40", down_ask="0.45"))
    samples.append(_sample(100, up_mid="0.395", down_mid="0.445", up_ask="0.42", down_ask="0.45"))
    strat._book_samples[key] = samples
    assert strat._edge_has_persisted(key, 100) is True
    assert strat._mids_are_stable(key, 100) is True
    assert strat._asks_are_stable(key, 100) is False
    up, down = _pair("0.42", "0.45", up_bid="0.37", down_bid="0.44", hash_="widen")
    assert strat.on_books(m, up, down, now_ts=100) == []


def test_covering_eight_second_ask_jump_fails_stability():
    """Two continuous points 8s apart must include the covering ask in the move."""
    strat = ArbStrategy(_cfg())
    m = _market()
    key = m.key()
    strat._book_samples[key] = [
        _sample(92, up_mid="0.395", down_mid="0.445", up_ask="0.40", down_ask="0.45"),
        _sample(100, up_mid="0.395", down_mid="0.445", up_ask="0.42", down_ask="0.45"),
    ]
    assert strat._sample_gap_exceeded(100.0, 92.0) is False
    assert strat._edge_has_persisted(key, 100) is True
    assert strat._mids_are_stable(key, 100) is True
    assert strat._asks_are_stable(key, 100) is False
    up, down = _pair("0.42", "0.45", up_bid="0.37", down_bid="0.44", hash_="gap8-ask")
    assert strat.on_books(m, up, down, now_ts=100) == []


def test_tight_stable_mids_and_asks_still_pass():
    up, down = _pair("0.40", "0.45", hash_="tight-ask")
    strat = ArbStrategy(_cfg())
    m = _market()
    strat.seed_book_history(m, up, down, 100, span=5, step=1.0)
    assert strat._edge_has_persisted(m.key(), 100) is True
    assert strat._mids_are_stable(m.key(), 100) is True
    assert strat._asks_are_stable(m.key(), 100) is True
    intents = strat.on_books(m, up, down, now_ts=100)
    assert len(intents) == 1
    assert intents[0][1]["kind"] == "first_leg"


# ---------- 2. second-leg FAK overfill ----------

def _book_first_leg(strat, key, side="Up", shares="6", price="0.40", making=None):
    other = "Down" if side == "Up" else "Up"
    token = "up-token" if side == "Up" else "down-token"
    intent = OrderIntent(token_id=token, side=Side.BUY, price=float(price), size=float(shares),
                         kind="first_leg", fak=True)
    paid = d(making) if making is not None else d(price) * d(shares)
    strat.on_filled(
        {"kind": "first_leg", "market_key": key, "filled_side": side,
         "other_side": other, "shares": str(shares), "price": str(price), "fee": "0"},
        intent, filled_size=float(shares), taking_amount=float(shares), making_amount=float(paid),
    )
    return intent


def test_second_leg_overfill_remainder_is_tracked_and_unwound():
    """Second-leg FAK fills 8 against a first leg of 6: keep 8, merge 6, unwind 2."""
    strat = ArbStrategy(_cfg(starting_cash="100"))
    key = "eth-5m:second-overfill"
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token"}
    _book_first_leg(strat, key, "Up", "6", "0.40", making="2.40")
    assert strat.state.pending[key].shares == d("6")

    second = OrderIntent(token_id="down-token", side=Side.BUY, price=0.55, size=6,
                         kind="second_leg", fak=True)
    strat.on_filled(
        {"kind": "second_leg", "market_key": key, "other_side": "Down",
         "shares": "6", "price": "0.55", "fee": "0"},
        second, filled_size=8, taking_amount=8, making_amount=4.40,
    )
    # Matched 6 merged; leftover 2 Down stays on the book and as unwind-only pending.
    pos = strat.ledger.positions[key]
    assert pos.up == d("0") or pos.up == 0
    assert pos.down == d("2")
    pending = strat.state.pending[key]
    assert pending.unwind_only is True
    assert pending.filled_side == "Down"
    assert pending.shares == d("2")
    assert pending.entry_price == d("0.55")
    _assert_identity(strat.ledger)

    m = _market()
    # Force the same key the pending uses.
    class _M:
        def key(self):
            return key
        title = m.title
        accepting_orders = True
        fee_rate = m.fee_rate
        fee_exponent = m.fee_exponent
        up_token = "up-token"
        down_token = "down-token"
        tick_size = m.tick_size
        min_order_size = m.min_order_size
        outcome_prices = None

    # Bid inside the entry-0.05 cap: must offer an unwind of the leftover only.
    up = _book("up-token", asks=[("0.40", "20")], bids=[("0.39", "20")], hash_="ov-u")
    down = _book("down-token", asks=[("0.55", "20")], bids=[("0.54", "20")], hash_="ov-d")
    intents = strat.on_books(_M(), up, down, now_ts=10_100)
    assert intents and intents[0][1]["kind"] == "unwind"
    intent, info = intents[0]
    assert d(info["shares"]) == d("2")
    assert intent.size == 2.0
    assert intent.kind == "unwind"
    floor = d(info["min_price"])
    assert floor >= pending.entry_price - d("0.05") - d("0.0000001")
    assert d(str(intent.min_price)) >= pending.entry_price - d("0.05") - d("0.0000001")


def test_second_leg_overfill_below_slip_cap_stays_trackable():
    """If the bid is worse than entry-0.05, leftover stays in the ledger, not dropped."""
    strat = ArbStrategy(_cfg(starting_cash="100"))
    key = "eth-5m:second-overfill-hold"
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token"}
    _book_first_leg(strat, key, "Up", "6", "0.40", making="2.40")
    second = OrderIntent(token_id="down-token", side=Side.BUY, price=0.55, size=6,
                         kind="second_leg", fak=True)
    strat.on_filled(
        {"kind": "second_leg", "market_key": key, "other_side": "Down",
         "shares": "6", "price": "0.55", "fee": "0"},
        second, filled_size=8, taking_amount=8, making_amount=4.40,
    )
    leftover_before = strat.ledger.positions[key].down
    assert leftover_before == d("2")

    class _M:
        def key(self):
            return key
        title = "t"
        accepting_orders = True
        fee_rate = d("0.01")
        fee_exponent = d("1")
        up_token = "up-token"
        down_token = "down-token"
        tick_size = d("0.01")
        min_order_size = d("5")
        outcome_prices = None

    # Best bid 0.40 is worse than 0.55-0.05=0.50.
    up = _book("up-token", asks=[("0.40", "20")], bids=[("0.39", "20")], hash_="hold-u")
    down = _book("down-token", asks=[("0.55", "20")], bids=[("0.40", "20")], hash_="hold-d")
    intents = strat.on_books(_M(), up, down, now_ts=10_100)
    assert all(info["kind"] != "unwind" for _, info in intents)
    assert all(info["kind"] != "second_leg" for _, info in intents)
    pos = strat.ledger.positions[key]
    assert pos.down == d("2")
    pending = strat.state.pending[key]
    assert pending.unwind_only is True
    assert pending.shares == d("2")
    assert strat.has_unhedged_inventory(key) is True
    _assert_identity(strat.ledger)


def test_merge_fail_does_not_unwind_entire_hedge_leg():
    """Live merge failure must keep the paired hedge; do not sell the whole second leg."""
    strat = ArbStrategy(_cfg(starting_cash="100", dry_run=False))
    key = "eth-5m:merge-fail-no-overfill"
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token", "condition_id": "0xcond"}

    class _FailMerge:
        def merge_positions(self, **kwargs):
            return {"ok": False, "error": "No market found for condition", "shares": None}

    strat.bind_position_ops(_FailMerge())
    _book_first_leg(strat, key, "Up", "6", "0.40", making="2.40")
    second = OrderIntent(token_id="down-token", side=Side.BUY, price=0.55, size=6,
                         kind="second_leg", fak=True)
    strat.on_filled(
        {"kind": "second_leg", "market_key": key, "other_side": "Down",
         "shares": "6", "price": "0.55", "fee": "0"},
        second, filled_size=6, taking_amount=6, making_amount=3.30,
    )
    pos = strat.ledger.positions[key]
    assert pos.up == d("6")
    assert pos.down == d("6")
    # No unwind-only pending for a fully matched hedge.
    assert key not in strat.state.pending
    _assert_identity(strat.ledger)


def test_merge_fail_with_true_excess_only_marks_excess():
    """When merge fails and second leg over-fills, only excess is unwind-only."""
    strat = ArbStrategy(_cfg(starting_cash="100", dry_run=False))
    key = "eth-5m:merge-fail-excess"
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token", "condition_id": "0xcond"}

    class _FailMerge:
        def merge_positions(self, **kwargs):
            return {"ok": False, "error": "Builder API Key required", "shares": None}

    strat.bind_position_ops(_FailMerge())
    _book_first_leg(strat, key, "Up", "6", "0.40", making="2.40")
    second = OrderIntent(token_id="down-token", side=Side.BUY, price=0.55, size=6,
                         kind="second_leg", fak=True)
    strat.on_filled(
        {"kind": "second_leg", "market_key": key, "other_side": "Down",
         "shares": "6", "price": "0.55", "fee": "0"},
        second, filled_size=8, taking_amount=8, making_amount=4.40,
    )
    pos = strat.ledger.positions[key]
    assert pos.up == d("6")
    assert pos.down == d("8")
    pending = strat.state.pending[key]
    assert pending.unwind_only is True
    assert pending.filled_side == "Down"
    assert pending.shares == d("2")
    _assert_identity(strat.ledger)


# ---------- 3. no quote+fee booking without official making ----------

def test_live_should_not_book_fill_without_official_making():
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.66, size=5.9, kind="first_leg")
    assert official_amounts_usable(intent, None, 5.9) is False
    assert should_book_official_fill(intent, None, 5.9, dry_run=False) is False
    assert should_book_official_fill(intent, None, 5.9, dry_run=True) is True
    assert should_book_official_fill(intent, 3.90, 5.9, dry_run=False) is True


def test_resolve_fill_amounts_retries_official_lookup():
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.66, size=7.47, kind="first_leg")
    calls = {"n": 0}

    def lookup(oid, _intent):
        calls["n"] += 1
        if calls["n"] < 3:
            return {"making_amount": 0, "taking_amount": 0}
        return {"making_amount": 4.805021, "taking_amount": 7.473847}

    making, taking = resolve_fill_amounts(
        intent, None, None, lookup=lookup, order_id="ord-retry", lookup_attempts=3,
    )
    assert calls["n"] == 3
    assert making == 4.805021
    assert taking == 7.473847


def test_unconfirmed_live_fill_is_not_booked_at_quote_then_retries():
    """A size_matched fill without making must not debit quote+fee; later official making does."""
    from main import Runtime

    strat = ArbStrategy(_cfg(starting_cash="100"))
    cash_before = strat.ledger.cash
    info = {
        "kind": "first_leg", "market_key": "eth-5m:no-quote",
        "filled_side": "Up", "other_side": "Down",
        "shares": "7.473847", "price": "0.66", "fee": "0.128826",
    }
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.66, size=7.473847, kind="first_leg")

    rt = Runtime.__new__(Runtime)
    rt.strategy = strat
    rt.fills = LiveFillTracker()
    rt._unconfirmed_fills = []
    rt.risk = SimpleNamespace(record=lambda *a, **k: None, reconcile=lambda *a, **k: None)
    rt.persister = SimpleNamespace(mark_critical=lambda: None)
    official = {"making_amount": None, "taking_amount": None}

    def lookup(oid, _intent):
        return dict(official)

    rt._lookup_official_fill_amounts = lookup

    import config as config_mod
    prev = config_mod.cfg.dry_run
    config_mod.cfg.dry_run = False
    try:
        delta = UserFillDelta(
            order_id="ord-wait", incremental_size=7.473847, cumulative_size=7.473847,
            terminal=True, rejected=False, reason="size_matched",
            intent=intent, info=info, making_amount=None, taking_amount=7.473847,
        )
        rt.fills.register("ord-wait", intent, info)
        rt._book_user_deltas([delta])
        quoted = d("0.66") * d("7.473847") + d("0.128826")
        assert strat.ledger.cash == cash_before
        assert strat.ledger.positions.get("eth-5m:no-quote") is None
        assert strat.has_open_first_leg_risk("eth-5m:no-quote") is True
        assert rt._unconfirmed_fills

        official["making_amount"] = 4.805021
        official["taking_amount"] = 7.473847
        rt._retry_unconfirmed_fills()
        assert not rt._unconfirmed_fills
        assert strat.ledger.cash == cash_before - d("4.805021")
        assert strat.ledger.cash != cash_before - quoted
        assert strat.ledger.positions["eth-5m:no-quote"].up == d("7.473847")
        _assert_identity(strat.ledger)
    finally:
        config_mod.cfg.dry_run = prev


# ---------- 4. recovery cash / fail-closed ----------

def test_unbooked_live_inventory_without_official_cost_fail_closes():
    strat = ArbStrategy(_cfg(starting_cash="100"))
    key = "eth-5m:missing-cost"
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token"}
    cash_before = strat.ledger.cash
    msgs = strat.reconcile_with_exchange(
        token_sizes={"up-token": 6, "down-token": 0},
        now_ts=10_000,
        token_prices={"up-token": 0.40, "down-token": 0},
        token_values={"up-token": 2.40, "down-token": 0},
    )
    assert strat.ledger.positions.get(key) is None or strat.ledger.positions[key].is_flat()
    assert strat.ledger.cash == cash_before
    assert strat.trading_fail_closed() is True
    assert any("官方成本" in m or "不补进" in m for m in msgs)
    m = _market()
    up, down = _pair("0.40", "0.45", hash_="halt")
    strat.seed_book_history(m, up, down, 100)
    assert strat.on_books(m, up, down, now_ts=100) == []
    _assert_identity(strat.ledger)


def test_unbooked_live_inventory_debits_official_cost_once():
    strat = ArbStrategy(_cfg(starting_cash="100"))
    key = "eth-5m:known-cost"
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token"}
    cash_before = strat.ledger.cash
    msgs = strat.reconcile_with_exchange(
        token_sizes={"up-token": 6, "down-token": 0},
        now_ts=10_000,
        official_costs={"up-token": d("2.40")},
    )
    assert any("扣现金" in m for m in msgs)
    assert strat.ledger.positions[key].up == d("6")
    assert strat.ledger.positions[key].up_cost == d("2.40")
    assert strat.ledger.cash == cash_before - d("2.40")
    assert strat.trading_fail_closed() is False
    _assert_identity(strat.ledger)

    # A second snapshot must not debit again for the same shares.
    strat.reconcile_with_exchange(
        token_sizes={"up-token": 6, "down-token": 0},
        now_ts=20_000,
        official_costs={"up-token": d("2.40")},
    )
    assert strat.ledger.cash == cash_before - d("2.40")
    assert strat.ledger.positions[key].up == d("6")
    _assert_identity(strat.ledger)


def test_settled_winner_grant_still_zero_cash():
    strat = ArbStrategy(_cfg(starting_cash="197.76"))
    key = "btc-15m:winner-zero"
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token"}
    strat.ledger.buy(key, "Down", d("6"), d("0.26"), d("0"))
    cash_after_buy = strat.ledger.cash
    strat._recent_fill_ts[key] = 0
    strat.reconcile_with_exchange(
        token_sizes={"up-token": 6.4, "down-token": 0},
        now_ts=10_000,
        resolutions={key: ("1", "0")},
        token_prices={"up-token": 1, "down-token": 0},
        token_values={"up-token": 6.4, "down-token": 0},
    )
    assert strat.ledger.positions[key].up == d("6.4")
    assert strat.ledger.cash == cash_after_buy
    assert strat.trading_fail_closed() is False
    _assert_identity(strat.ledger)


# ---------- 5. complete open-order snapshot ----------

def test_fetch_open_orders_empty_complete_snapshot_is_not_failure():
    ex = LiveExecutor.__new__(LiveExecutor)

    class _Client:
        def list_open_orders(self):
            return []

    ex.client = _Client()
    assert LiveExecutor.fetch_open_orders(ex) == []


def test_fetch_complete_open_orders_retries_then_succeeds():
    calls = {"n": 0}

    def fetcher():
        calls["n"] += 1
        if calls["n"] < 3:
            return None
        return [{"id": "ord-3", "status": "LIVE"}]

    rows, err = fetch_complete_open_orders(fetcher, attempts=3, sleep_sec=0)
    assert err is None
    assert rows == [{"id": "ord-3", "status": "LIVE"}]
    assert calls["n"] == 3


def test_fetch_complete_open_orders_fail_closed_after_retries():
    rows, err = fetch_complete_open_orders(lambda: None, attempts=3, sleep_sec=0)
    assert rows is None
    assert err


def test_incomplete_open_order_pages_are_rejected():
    class _Page:
        def __init__(self, items, next_cursor=None, limit_reached=False):
            self.items = items
            self.next_cursor = next_cursor
            self.limit_reached = limit_reached

    class _Paginator:
        def first_page(self):
            return _Page([{"id": "only-page-1"}], next_cursor="page-2", limit_reached=True)

        def from_cursor(self, cursor):
            raise RuntimeError("cannot page")

    items, complete = collect_paginated_items(_Paginator())
    assert complete is False
    assert items is None

    ex = LiveExecutor.__new__(LiveExecutor)

    class _Client:
        def list_open_orders(self):
            return _Paginator()

    ex.client = _Client()
    assert LiveExecutor.fetch_open_orders(ex) is None


def test_startup_adopts_complete_snapshot_into_user_ws():
    m = _market()
    strat = ArbStrategy(_cfg())
    tracker = LiveFillTracker()
    rows, err = fetch_complete_open_orders(
        lambda: [{
            "id": "ord-startup-2",
            "asset_id": m.up_token,
            "side": "BUY",
            "price": "0.10",
            "original_size": "10",
            "size_matched": "0",
            "status": "LIVE",
        }],
        attempts=1, sleep_sec=0,
    )
    assert err is None
    adopted = adopt_open_entry_orders(rows, strategy=strat, markets={m.key(): m}, tracker=tracker)
    assert adopted and adopted[0]["order_id"] == "ord-startup-2"
    assert "ord-startup-2" in tracker.orders
    assert strat.has_open_first_leg_risk(m.key()) is True


def test_missing_open_order_snapshot_fail_closes_and_blocks_first_leg():
    strat = ArbStrategy(_cfg())
    rows, err = fetch_complete_open_orders(lambda: None, attempts=2, sleep_sec=0)
    assert rows is None
    strat.fail_closed(f"启动时无法取得完整未完成订单快照（{err}）")
    assert strat.trading_fail_closed() is True
    m = _market()
    up, down = _pair("0.40", "0.45", hash_="snap-halt")
    strat.seed_book_history(m, up, down, 100)
    assert strat.on_books(m, up, down, now_ts=100) == []
