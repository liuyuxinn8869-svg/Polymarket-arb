"""Pair-cost first-leg sizing, second-leg cash check, and inventory marks."""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from polymarket_arb_paper.books import Book
from polymarket_arb_paper.fees import d, residual_after_fees, taker_fee
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.simulator import max_tradeable_shares
from polymarket_arb_paper.timeutil import fmt, from_unix

from arb_strategy import ArbStrategy, PendingLeg
from execution import Side


def _cfg(**kwargs):
    base = dict(
        dry_run=True,
        starting_cash=20,
        size_fraction=1.0,
        entry_guard_sec=45,
        max_pending_legs=0,
        max_position_per_market=0,
        max_daily_exposure=0,
        min_price=0.01,
        max_price=0.99,
        max_orders_per_minute=0,
    )
    base.update(kwargs)
    return SimpleNamespace(**base)


def _market(fee_rate="0.01", end_unix=10_000, min_order="5") -> Market:
    return Market(
        tf="15m",
        asset="eth",
        slug="eth-updown-15m-test",
        title="Ethereum Up or Down test",
        condition_id="0xabc",
        event_id="1",
        market_id="1",
        start_unix=1,
        end_unix=end_unix,
        start_shanghai=fmt(from_unix(1)),
        end_shanghai=fmt(from_unix(end_unix)),
        up_token="up-token",
        down_token="down-token",
        fees_enabled=True,
        fee_type="crypto_fees",
        fee_rate=d(fee_rate),
        fee_exponent=d("1"),
        taker_only=True,
        rebate_rate=None,
        taker_base_fee=None,
        maker_base_fee=None,
        clob_base_fee=None,
        min_order_size=d(min_order),
        tick_size=d("0.01"),
        accepting_orders=True,
        active=True,
        closed=False,
    )


def _book(asset, asks, bids, hash_="h1") -> Book:
    b = Book(asset_id=asset, hash=hash_, received_at="t")
    b.asks = {d(p): d(s) for p, s in asks}
    b.bids = {d(p): d(s) for p, s in bids}
    return b


def test_first_leg_sized_by_pair_cost_not_first_leg_only():
    """Cheap, thick first leg must not be sized as if the second leg were free."""
    cfg = _cfg(starting_cash=20, size_fraction=1.0)
    strat = ArbStrategy(cfg)
    m = _market()
    # Tie on displayed size → first leg is Up (cheap 0.10). Down is expensive 0.80.
    up = _book("up-token", asks=[("0.10", "10000")], bids=[("0.09", "10000")], hash_="u1")
    down = _book("down-token", asks=[("0.80", "10000")], bids=[("0.79", "10000")], hash_="d1")

    first_only, _ = max_tradeable_shares(
        up, down, m, strat.ledger.cash, budget=strat._budget(), cost_mode="first_leg"
    )
    pair, _ = max_tradeable_shares(
        up, down, m, strat.ledger.cash, budget=strat._budget(), cost_mode="both_legs"
    )
    assert first_only > pair
    assert first_only >= d("100") or first_only > d("50")

    strat.seed_book_history(m, up, down, 100)
    intents = strat.on_books(m, up, down, now_ts=100)
    assert len(intents) == 1
    intent, info = intents[0]
    assert info["kind"] == "first_leg"
    assert intent.kind == "first_leg"
    sized = d(info["shares"])
    assert sized == pair
    assert sized < first_only
    assert sized >= m.min_order_size

    quote = residual_after_fees(sized, d("0.10"), d("0.80"), m.fee_rate, m.fee_exponent)
    assert quote["residual"] > 0
    assert quote["cost"] <= strat.ledger.cash

    # After the first fill, cash must still cover the same-size second leg.
    strat.on_filled(info, intent, filled_size=float(sized))
    second_fee = taker_fee(sized, d("0.80"), m.fee_rate, m.fee_exponent)
    second_cost = sized * d("0.80") + second_fee
    assert strat.ledger.cash >= second_cost


def test_second_leg_cash_shortfall_unwinds_instead_of_shrinking():
    cfg = _cfg(starting_cash=100, size_fraction=1.0)
    strat = ArbStrategy(cfg)
    m = _market()
    shares = d("10")
    entry_px = d("0.40")
    entry_fee = taker_fee(shares, entry_px, m.fee_rate, m.fee_exponent)
    # Spend most cash on the first leg, leave too little for a 0.50 second leg.
    strat.ledger.buy(m.key(), "Up", shares, entry_px, entry_fee)
    # Leave only 2 USDC — not enough for 10 * 0.50 + fees, but residual would be +ve
    # if we still had the original budget.
    # After buying 10 @ 0.40 + fee, cash is 100 - (4 + fee) ≈ 95.99. Drain it.
    strat.ledger.cash = d("2.00")
    p = PendingLeg(
        market_key=m.key(),
        filled_side="Up",
        other_side="Down",
        shares=shares,
        entry_price=entry_px,
        entry_fee=entry_fee,
        opened_at=0.0,
        token_id="up-token",
    )
    strat.state.pending[p.market_key] = p

    # Second ask would lock a positive residual, but costs ~5.01; cash is 2.
    # Bid stays inside entry 0.40 - 0.05 so the unwind itself is allowed.
    up = _book("up-token", asks=[("0.41", "20")], bids=[("0.38", "20")], hash_="u2")
    down = _book("down-token", asks=[("0.50", "20")], bids=[("0.49", "20")], hash_="d2")
    fee_other = taker_fee(shares, d("0.50"), m.fee_rate, m.fee_exponent)
    complete_residual = shares - (shares * entry_px + entry_fee + shares * d("0.50") + fee_other)
    assert complete_residual > 0
    assert shares * d("0.50") + fee_other > strat.ledger.cash

    intents = strat._complete_or_unwind(m, up, down, p)
    assert len(intents) == 1
    intent, info = intents[0]
    assert info["kind"] == "unwind"
    assert intent.kind == "unwind"
    assert intent.side == Side.SELL
    assert d(info["shares"]) == shares
    assert "现金不够补齐第二腿" in intent.reason
    # Must not emit a smaller second-leg buy.
    assert all(i.kind != "second_leg" for i, _ in [intents[0]])


def test_second_leg_cash_uses_walked_price_not_best_ask():
    """Cash that covers the best-ask cost but not the walked complete_px
    must not send the second leg. Fees and the cash check share that price."""
    cfg = _cfg(starting_cash=100, size_fraction=1.0)
    strat = ArbStrategy(cfg)
    m = _market()
    shares = d("10")
    entry_px = d("0.40")
    entry_fee = taker_fee(shares, entry_px, m.fee_rate, m.fee_exponent)
    strat.ledger.buy(m.key(), "Up", shares, entry_px, entry_fee)
    p = PendingLeg(
        market_key=m.key(),
        filled_side="Up",
        other_side="Down",
        shares=shares,
        entry_price=entry_px,
        entry_fee=entry_fee,
        opened_at=0.0,
        token_id="up-token",
    )
    strat.state.pending[p.market_key] = p

    # Best ask 0.50 is thin; cumulative 1.5x depth lives at 0.51, inside the buffer.
    up = _book("up-token", asks=[("0.41", "20")], bids=[("0.38", "20")], hash_="u-walk")
    down = _book(
        "down-token",
        asks=[("0.50", "4"), ("0.51", "20")],
        bids=[("0.49", "20")],
        hash_="d-walk",
    )
    best_px = d("0.50")
    walked_px = d("0.51")
    assert strat._second_leg_limit_px(down, shares) == walked_px
    fee_best = taker_fee(shares, best_px, m.fee_rate, m.fee_exponent)
    fee_walked = taker_fee(shares, walked_px, m.fee_rate, m.fee_exponent)
    best_cost = shares * best_px + fee_best
    walked_cost = shares * walked_px + fee_walked
    assert walked_cost > best_cost
    # Residual at the walked price must still be positive, so the only reason
    # to refuse the hedge is the cash check itself.
    complete_residual = shares - (shares * entry_px + entry_fee + walked_cost)
    assert complete_residual > 0
    # Enough for the best ask, not enough for the walked cost.
    mid_cash = (best_cost + walked_cost) / 2
    assert best_cost <= mid_cash < walked_cost
    strat.ledger.cash = mid_cash

    intents = strat._complete_or_unwind(m, up, down, p, now_ts=1)
    assert len(intents) == 1
    intent, info = intents[0]
    assert info["kind"] == "unwind"
    assert intent.kind == "unwind"
    assert "现金不够补齐第二腿" in intent.reason
    assert all(i.kind != "second_leg" for i, _ in intents)


def test_equity_and_budget_include_inventory_marks():
    cfg = _cfg(starting_cash=100, size_fraction=0.05)
    strat = ArbStrategy(cfg)
    m = _market()
    shares = d("10")
    px = d("0.40")
    fee = taker_fee(shares, px, m.fee_rate, m.fee_exponent)
    strat.ledger.buy(m.key(), "Up", shares, px, fee)

    cash_only = strat.equity({})
    assert cash_only == strat.ledger.cash

    up = _book("up-token", asks=[("0.51", "10")], bids=[("0.50", "10")], hash_="u3")
    down = _book("down-token", asks=[("0.50", "10")], bids=[("0.49", "10")], hash_="d3")
    strat.update_marks_for(m.key(), up, down)

    marked = strat.equity()
    assert marked == strat.ledger.cash + shares * d("0.50")
    assert marked > cash_only

    budget = strat._budget()
    # 5% of marked equity, never more than remaining cash.
    expected = min(strat.ledger.cash, d("0.05") * marked)
    assert budget == expected
    assert budget > min(strat.ledger.cash, d("0.05") * cash_only)
