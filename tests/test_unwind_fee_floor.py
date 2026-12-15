"""Unwind sell floor must include round-trip taker fees (2026-12-06)."""
from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace

from polymarket_arb_paper.books import Book
from polymarket_arb_paper.fees import d, fee_aware_unwind_sell_floor, taker_fee
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.timeutil import fmt, from_unix

from arb_strategy import ArbStrategy, PendingLeg
from execution import OrderIntent, Side, effective_unwind_sell_floor, unwind_sell_hard_floor


def _cfg(**kwargs):
    base = dict(
        dry_run=True,
        starting_cash=100,
        size_fraction=0.05,
        entry_guard_sec=45,
        max_pending_legs=0,
        max_position_per_market=0,
        max_daily_exposure=0,
        min_price=0.01,
        max_price=0.99,
        max_orders_per_minute=0,
        unwind_max_slip=0.08,
        hold_to_settlement=False,
        pending_timeout_sec=1,
        min_net_edge=0.03,
        daily_loss_limit=0,
        first_leg_max_price=0.75,
        second_leg_depth_mult=1.0,
        edge_persist_sec=0,
        edge_stability_sec=0,
        edge_sample_gap_sec=8,
        market_allowlist="",
    )
    base.update(kwargs)
    return SimpleNamespace(**base)


def _market(**kwargs) -> Market:
    vals = dict(
        tf="15m",
        asset="btc",
        slug="btc-updown-15m-test",
        title="BTC Up or Down test",
        condition_id="0xcond",
        event_id="1",
        market_id="1",
        start_unix=1,
        end_unix=10_000,
        start_shanghai=fmt(from_unix(1)),
        end_shanghai=fmt(from_unix(10_000)),
        up_token="up-token",
        down_token="down-token",
        fees_enabled=True,
        fee_type="crypto_fees",
        fee_rate=d("0.05"),
        fee_exponent=d("1"),
        taker_only=True,
        rebate_rate=None,
        taker_base_fee=None,
        maker_base_fee=None,
        clob_base_fee=None,
        min_order_size=d("5"),
        tick_size=d("0.01"),
        accepting_orders=True,
        active=True,
        closed=False,
        fee_schedule_missing=False,
    )
    vals.update(kwargs)
    return Market(**vals)


def _book(token, asks=None, bids=None, hash_="h"):
    b = Book(asset_id=token, hash=hash_, received_at="t")
    b.asks = {d(p): d(s) for p, s in (asks or [])}
    b.bids = {d(p): d(s) for p, s in (bids or [])}
    return b


def test_fee_aware_floor_raises_above_price_only_for_btc_15m():
    entry = d("0.60")
    slip = d("0.08")
    shares = d("10")
    entry_fee = taker_fee(shares, entry, d("0.05"), d("1"))
    price_only = entry - slip
    floor = fee_aware_unwind_sell_floor(
        entry, slip, shares, entry_fee, d("0.05"), d("1"), tick=d("0.01"),
    )
    assert floor is not None
    assert floor >= price_only
    assert floor > price_only  # buy+sell fees at 0.05 must lift the floor
    # Net at floor must clear the protected target.
    sell_fee = taker_fee(shares, floor, d("0.05"), d("1"))
    target = shares * price_only + entry_fee
    assert shares * floor - sell_fee >= target


def test_fee_aware_floor_fail_closed_when_schedule_missing():
    assert fee_aware_unwind_sell_floor(
        "0.60", "0.08", "10", "0.1", "0.05", fee_schedule_missing=True,
    ) is None


def test_unwind_sell_hard_floor_price_only_legacy():
    assert unwind_sell_hard_floor("0.60", "0.08") == d("0.52")


def test_effective_floor_fail_closed_on_missing_schedule():
    intent = OrderIntent(
        token_id="up-token", side=Side.SELL, price=0.55, size=10,
        kind="unwind", entry_price=0.60, unwind_max_slip=0.08,
        fee_schedule_missing=True, fee_rate=0.05, entry_fee=0.1,
    )
    assert effective_unwind_sell_floor(intent) is None


def test_strategy_refuses_unwind_without_fee_schedule():
    m = _market(fee_schedule_missing=True, fee_rate=d("0"))
    strat = ArbStrategy(_cfg())
    p = PendingLeg(
        market_key=m.key(), filled_side="Up", other_side="Down",
        shares=d("10"), entry_price=d("0.60"), entry_fee=d("0.12"),
        opened_at=0.0, token_id="up-token",
    )
    up = _book("up-token", asks=[("0.60", "10")], bids=[("0.59", "20")])
    down = _book("down-token", asks=[("0.90", "10")], bids=[("0.10", "10")])
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=100)
    assert intents == []


def test_strategy_unwind_floor_includes_fees():
    m = _market(fee_rate=d("0.05"))
    strat = ArbStrategy(_cfg(pending_timeout_sec=1))
    entry = d("0.60")
    shares = d("10")
    entry_fee = taker_fee(shares, entry, m.fee_rate, m.fee_exponent)
    p = PendingLeg(
        market_key=m.key(), filled_side="Up", other_side="Down",
        shares=shares, entry_price=entry, entry_fee=entry_fee,
        opened_at=0.0, token_id="up-token",
    )
    hard = strat._unwind_entry_floor(
        entry, shares=shares, entry_fee=entry_fee, market=m,
    )
    assert hard is not None
    assert hard > entry - d("0.08")
    # Bid just under fee-aware floor but above price-only: must not unwind.
    price_only = entry - d("0.08")
    mid = (price_only + hard) / 2
    # Align to tick below hard
    bid_px = (hard - d("0.01"))
    assert bid_px >= price_only
    up = _book("up-token", asks=[("0.60", "10")], bids=[(str(bid_px), "20")])
    down = _book("down-token", asks=[("0.90", "10")], bids=[("0.10", "10")])
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=100)
    assert intents == []
    # Bid at/above fee-aware floor: may unwind.
    up2 = _book("up-token", asks=[("0.60", "10")], bids=[(str(hard), "20")])
    intents2 = strat._complete_or_unwind(m, up2, down, p, now_ts=100)
    assert intents2 and intents2[0][1]["kind"] == "unwind"
    intent = intents2[0][0]
    assert intent.fee_rate == float(m.fee_rate)
    assert Decimal(str(intent.min_price)) >= hard
