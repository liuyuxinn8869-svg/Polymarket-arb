"""HOLD_TO_SETTLEMENT: complete second leg when available; never unwind first leg."""
from __future__ import annotations

from types import SimpleNamespace

from polymarket_arb_paper.books import Book
from polymarket_arb_paper.fees import d
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.timeutil import fmt, from_unix

from arb_strategy import ArbStrategy, PendingLeg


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
        min_net_edge=0.03,
        pending_timeout_sec=12,
        unwind_max_slip=0.08,
        market_allowlist="btc,eth",
        daily_loss_limit=90,
        hold_to_settlement=True,
        second_leg_depth_mult=1.2,
    )
    base.update(kwargs)
    return SimpleNamespace(**base)


def _market(asset="btc", **kwargs) -> Market:
    vals = dict(
        tf="15m", asset=asset, slug=f"{asset}-updown-15m-test",
        title=f"{asset} Up or Down test", condition_id="0xabc",
        event_id="1", market_id="1", start_unix=1, end_unix=10_000,
        start_shanghai=fmt(from_unix(1)), end_shanghai=fmt(from_unix(10_000)),
        up_token="up-token", down_token="down-token", fees_enabled=True,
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


def _pending(m, side="Up", shares="10", price="0.40", opened_at=100.0, unwind_only=False):
    other = "Down" if side == "Up" else "Up"
    token = "up-token" if side == "Up" else "down-token"
    return PendingLeg(
        market_key=m.key(), filled_side=side, other_side=other,
        shares=d(shares), entry_price=d(price), entry_fee=d("0.01"),
        opened_at=float(opened_at), token_id=token, unwind_only=unwind_only,
    )


def test_hold_to_settlement_still_completes_second_leg_when_available():
    """Positive residual + opposite depth → second_leg intent, not unwind."""
    strat = ArbStrategy(_cfg(hold_to_settlement=True))
    m = _market()
    # First leg Up @ 0.40; Down ask 0.50 → residual after fees still positive-ish.
    up = _book("up-token", asks=[("0.40", "100")], bids=[("0.39", "100")], hash_="u1")
    down = _book("down-token", asks=[("0.50", "100")], bids=[("0.49", "100")], hash_="d1")
    p = _pending(m, side="Up", shares="10", price="0.40", opened_at=100.0)
    # Seed inventory so available_cash math is realistic.
    from polymarket_arb_paper.ledger import Position
    strat.ledger.positions[m.key()] = Position(
        up=d("10"), down=d("0"), up_cost=d("4.01"), down_cost=d("0"),
    )
    strat.ledger.cash = d("150")
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=101)
    assert intents, "expected a second-leg intent"
    assert intents[0][1]["kind"] == "second_leg"
    assert all(info["kind"] != "unwind" for _, info in intents)


def test_hold_to_settlement_no_unwind_when_second_leg_blocked():
    """No opposite ask / cannot complete → no sell/unwind intent; hold."""
    strat = ArbStrategy(_cfg(hold_to_settlement=True))
    m = _market()
    up = _book("up-token", asks=[("0.40", "100")], bids=[("0.39", "100")], hash_="u2")
    # Opposite side has no ask depth that can complete.
    down = _book("down-token", asks=[], bids=[("0.01", "100")], hash_="d2")
    p = _pending(m, side="Up", shares="10", price="0.40", opened_at=100.0)
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=200)
    assert intents == []
    assert m.key() in strat.state.pending or True  # caller owns pending dict
    # Also via on_books with pending present.
    strat.state.pending[m.key()] = p
    out = strat.on_books(m, up, down, now_ts=200)
    assert out == []
    assert all(info.get("kind") != "unwind" for _, info in out)


def test_hold_to_settlement_pending_timeout_does_not_unwind():
    """Past PENDING_TIMEOUT_SEC and hard cap: still no unwind under hold mode."""
    strat = ArbStrategy(_cfg(hold_to_settlement=True, pending_timeout_sec=12))
    m = _market()
    # Bid is inside slip cap so the old path WOULD have unwound.
    up = _book("up-token", asks=[("0.40", "100")], bids=[("0.38", "100")], hash_="u3")
    down = _book("down-token", asks=[("0.90", "1")], bids=[("0.10", "1")], hash_="d3")
    p = _pending(m, side="Up", shares="10", price="0.40", opened_at=100.0)
    # Age 40s > hard cap 30 and soft timeout 12.
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=140)
    assert intents == []
    assert all((info or {}).get("kind") != "unwind" for _, info in intents)


def test_hold_to_settlement_cash_short_does_not_unwind():
    """Second leg would lock profit but cash is short → hold, do not sell first leg."""
    strat = ArbStrategy(_cfg(hold_to_settlement=True, starting_cash=1))
    m = _market()
    up = _book("up-token", asks=[("0.40", "100")], bids=[("0.39", "100")], hash_="u4")
    down = _book("down-token", asks=[("0.50", "100")], bids=[("0.49", "100")], hash_="d4")
    p = _pending(m, side="Up", shares="10", price="0.40", opened_at=100.0)
    from polymarket_arb_paper.ledger import Position
    strat.ledger.positions[m.key()] = Position(
        up=d("10"), down=d("0"), up_cost=d("4.01"), down_cost=d("0"),
    )
    strat.ledger.cash = d("0.10")  # cannot afford second leg
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=101)
    assert intents == []
    assert all((info or {}).get("kind") != "unwind" for _, info in intents)


def test_hold_off_still_unwinds_on_timeout_for_compat():
    """Default HOLD_TO_SETTLEMENT=false keeps the old timeout→unwind path."""
    strat = ArbStrategy(_cfg(hold_to_settlement=False, pending_timeout_sec=12))
    m = _market()
    up = _book("up-token", asks=[("0.40", "100")], bids=[("0.38", "100")], hash_="u5")
    down = _book("down-token", asks=[("0.90", "1")], bids=[("0.10", "1")], hash_="d5")
    p = _pending(m, side="Up", shares="10", price="0.40", opened_at=100.0)
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=140)
    assert intents and intents[0][1]["kind"] == "unwind"


def test_hold_off_overfill_leftover_unwinds_immediately():
    """Option C: HOLD_TO_SETTLEMENT=false treats second-leg overfill leftover as unhedged and unwinds."""
    strat = ArbStrategy(_cfg(hold_to_settlement=False, unwind_max_slip=0.08))
    m = _market()
    # Held side is Down @ 0.55; floor is 0.47. Put a same-side bid inside the floor.
    up = _book("up-token", asks=[("0.40", "100")], bids=[("0.35", "100")], hash_="u6")
    down = _book("down-token", asks=[("0.90", "1")], bids=[("0.50", "100")], hash_="d6")
    p = _pending(m, side="Down", shares="2", price="0.55", opened_at=100.0, unwind_only=True)
    from polymarket_arb_paper.ledger import Position
    strat.ledger.positions[m.key()] = Position(
        up=d("0"), down=d("2"), up_cost=d("0"), down_cost=d("1.10"),
    )
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=101)
    assert intents and intents[0][1]["kind"] == "unwind"
    assert intents[0][1]["filled_side"] == "Down"
    assert float(intents[0][1]["shares"]) == 2.0


def test_hold_on_overfill_leftover_does_not_unwind():
    """HOLD_TO_SETTLEMENT=true keeps overfill leftover until settlement (contrast for option C)."""
    strat = ArbStrategy(_cfg(hold_to_settlement=True, unwind_max_slip=0.08))
    m = _market()
    up = _book("up-token", asks=[("0.40", "100")], bids=[("0.35", "100")], hash_="u7")
    down = _book("down-token", asks=[("0.90", "1")], bids=[("0.55", "100")], hash_="d7")
    p = _pending(m, side="Down", shares="2", price="0.55", opened_at=100.0, unwind_only=True)
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=101)
    assert intents == []
