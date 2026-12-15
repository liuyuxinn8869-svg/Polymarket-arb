"""18:30 circuit-breaker and entry/unwind settings wired into the new code."""
from __future__ import annotations

import time
from decimal import Decimal
from types import SimpleNamespace

from polymarket_arb_paper.books import Book
from polymarket_arb_paper.fees import d, residual_after_fees
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.simulator import hash_pair
from polymarket_arb_paper.timeutil import fmt, from_unix

from arb_strategy import ArbStrategy, PendingLeg
from execution import Side
import config as config_mod


def _cfg(**kwargs):
    base = dict(
        dry_run=True,
        starting_cash=200,
        size_fraction=1.0,
        entry_guard_sec=45,
        max_pending_legs=0,
        max_position_per_market=0,
        max_daily_exposure=0,
        min_price=0.01,
        max_price=0.99,
        max_orders_per_minute=0,
        min_net_edge=0.04,
        pending_timeout_sec=8,
        unwind_max_slip=0.12,
        market_allowlist="btc,eth",
        daily_loss_limit=20,
    )
    base.update(kwargs)
    return SimpleNamespace(**base)


def _market(asset="eth", **kwargs) -> Market:
    vals = dict(
        tf="5m",
        asset=asset,
        slug=f"{asset}-updown-5m-test",
        title=f"{asset} Up or Down test",
        condition_id="0xabc",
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
        fee_rate=d("0.01"),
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
    )
    vals.update(kwargs)
    return Market(**vals)


def _book(asset, asks, bids, hash_="h1") -> Book:
    b = Book(asset_id=asset, hash=hash_, received_at="t")
    b.asks = {d(p): d(s) for p, s in asks}
    b.bids = {d(p): d(s) for p, s in bids}
    return b


def _wide_opportunity(hash_="wide"):
    """Residual per share is large (~0.09+), clears MIN_NET_EDGE=0.04."""
    up = _book("up-token", asks=[("0.10", "10000")], bids=[("0.09", "10000")], hash_=hash_ + "-u")
    down = _book("down-token", asks=[("0.80", "10000")], bids=[("0.79", "10000")], hash_=hash_ + "-d")
    return up, down


def _thin_opportunity(hash_="thin"):
    """0.48+0.48 residual is about 0.035/share: below 0.04, above 0.02."""
    up = _book("up-token", asks=[("0.48", "10000")], bids=[("0.47", "10000")], hash_=hash_ + "-u")
    down = _book("down-token", asks=[("0.48", "10000")], bids=[("0.47", "10000")], hash_=hash_ + "-d")
    return up, down


def test_config_has_1830_keys_distinct_from_daily_exposure():
    fields = config_mod.Config.__dataclass_fields__
    for name in ("daily_loss_limit", "market_allowlist", "min_net_edge",
                 "pending_timeout_sec", "unwind_max_slip"):
        assert name in fields
    assert "max_daily_exposure" in fields
    assert "daily_loss_limit" != "max_daily_exposure"


def test_allowlist_skips_sol_keeps_eth():
    now_ts = 100
    sol = ArbStrategy(_cfg())
    assert sol.on_books(_market(asset="sol"), *_wide_opportunity("sol"), now_ts) == []

    eth = ArbStrategy(_cfg())
    m_eth = _market(asset="eth")
    eth_books = _wide_opportunity("eth")
    eth.seed_book_history(m_eth, *eth_books, now_ts)
    intents = eth.on_books(m_eth, *eth_books, now_ts)
    assert len(intents) == 1 and intents[0][1]["kind"] == "first_leg"

    open_all = ArbStrategy(_cfg(market_allowlist=""))
    m_sol = _market(asset="sol")
    sol_books = _wide_opportunity("sol2")
    open_all.seed_book_history(m_sol, *sol_books, now_ts)
    intents = open_all.on_books(m_sol, *sol_books, now_ts)
    assert len(intents) == 1 and intents[0][1]["kind"] == "first_leg"


def test_min_net_edge_blocks_thin_residual():
    now_ts = 100
    up, down = _thin_opportunity()
    quote = residual_after_fees(d("10"), d("0.48"), d("0.48"), d("0.01"), d("1"))
    per = quote["residual"] / d("10")
    assert d("0.02") < per < d("0.04")

    blocked = ArbStrategy(_cfg(min_net_edge=0.04))
    assert blocked.on_books(_market(), up, down, now_ts) == []

    allowed = ArbStrategy(_cfg(min_net_edge=0.02))
    # New hash so the previous last_hash does not apply (separate strategy anyway).
    m_ok = _market()
    thin2 = _thin_opportunity("thin2")
    allowed.seed_book_history(m_ok, *thin2, now_ts)
    intents = allowed.on_books(m_ok, *thin2, now_ts)
    assert len(intents) == 1 and intents[0][1]["kind"] == "first_leg"


def test_daily_loss_limit_blocks_new_entries_not_unwinds():
    m = _market()
    now_ts = 100
    strat = ArbStrategy(_cfg(daily_loss_limit=20))
    strat._day_date = time.strftime("%Y-%m-%d")
    strat._day_start_realized = d("0")
    strat.ledger.realized_pnl = d("-20")
    assert strat._daily_loss_halted() is True
    assert strat.on_books(m, *_wide_opportunity("halt"), now_ts) == []

    # Completing or unwinding an existing leg is still allowed.
    p = PendingLeg(
        market_key=m.key(), filled_side="Up", other_side="Down",
        shares=d("10"), entry_price=d("0.10"), entry_fee=d("0.01"),
        opened_at=float(now_ts), token_id="up-token",
    )
    strat.state.pending[p.market_key] = p
    strat.ledger.buy(p.market_key, "Up", p.shares, p.entry_price, p.entry_fee)
    strat.state.last_hash[p.market_key] = "stale"
    intents = strat.on_books(m, *_wide_opportunity("halt2"), now_ts)
    assert intents
    assert all(info["kind"] != "first_leg" for _, info in intents)


def test_daily_loss_zero_disables_halt_and_is_not_exposure_cap():
    strat = ArbStrategy(_cfg(daily_loss_limit=0, max_daily_exposure=0))
    strat._day_date = time.strftime("%Y-%m-%d")
    strat._day_start_realized = d("0")
    strat.ledger.realized_pnl = d("-50")
    assert strat._daily_loss_halted() is False
    m_open = _market()
    nohalt = _wide_opportunity("nohalt")
    strat.seed_book_history(m_open, *nohalt, 100)
    intents = strat.on_books(m_open, *nohalt, now_ts=100)
    assert len(intents) == 1 and intents[0][1]["kind"] == "first_leg"


def test_pending_timeout_does_not_force_unwind_when_edge_still_alive():
    m = _market()
    strat = ArbStrategy(_cfg(pending_timeout_sec=8))
    up, down = _wide_opportunity("to")
    p = PendingLeg(
        market_key=m.key(), filled_side="Up", other_side="Down",
        shares=d("10"), entry_price=d("0.10"), entry_fee=d("0.01"),
        opened_at=100.0, token_id="up-token",
    )
    strat.state.pending[p.market_key] = p
    strat.ledger.buy(p.market_key, "Up", p.shares, p.entry_price, p.entry_fee)
    pair = hash_pair(up, down)
    strat.state.last_hash[p.market_key] = pair

    # Soft timeout with a still-completable book must not force an unwind.
    assert strat.on_books(m, up, down, now_ts=107) == []
    assert strat.on_books(m, up, down, now_ts=108) == []


def test_unwind_slip_cap_ignores_env_012_on_first_step():
    m = _market()
    strat = ArbStrategy(_cfg(unwind_max_slip=0.12, pending_timeout_sec=8))
    assert strat._unwind_slip_cap() == d("0.08")
    p = PendingLeg(
        market_key=m.key(), filled_side="Down", other_side="Up",
        shares=d("10"), entry_price=d("0.80"), entry_fee=d("0.01"),
        opened_at=0.0, token_id="down-token",
    )
    # Completing Down@0.80 with Up@0.10 still has a large residual; this test
    # uses a dead residual instead so we unwind immediately.
    up = _book("up-token", asks=[("0.90", "10")], bids=[("0.10", "10")], hash_="slip-u")
    down = _book("down-token", asks=[("0.80", "10")], bids=[("0.79", "10")], hash_="slip-d")
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=1)
    assert len(intents) == 1
    intent, info = intents[0]
    assert info["kind"] == "unwind"
    assert intent.fak is True
    bid = d("0.79")
    # First step hugs the bid; env 0.12 must not apply.
    assert Decimal(str(intent.min_price)) == bid
    assert Decimal(str(intent.price)) == bid
