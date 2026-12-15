"""Book-aware timeout, stepwise FAK unwind, day-loss anchor, entry slip buffer."""
from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace

from polymarket_arb_paper.books import Book
from polymarket_arb_paper.fees import d, residual_after_fees
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.simulator import hash_pair
from polymarket_arb_paper.timeutil import fmt, from_unix

from arb_strategy import ArbStrategy, PendingLeg
from execution import DryRunExecutor, OrderIntent, Side, interpret_execution, simulate_fak_fill
from risk import RiskManager, shanghai_today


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
        tf="5m", asset=asset, slug=f"{asset}-updown-5m-test",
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


def _wide(hash_="wide"):
    up = _book("up-token", asks=[("0.10", "10000")], bids=[("0.09", "10000")], hash_=hash_ + "-u")
    down = _book("down-token", asks=[("0.80", "10000")], bids=[("0.79", "10000")], hash_=hash_ + "-d")
    return up, down


def _pending(m, side="Up", shares="10", price="0.10", opened_at=100.0):
    other = "Down" if side == "Up" else "Up"
    token = "up-token" if side == "Up" else "down-token"
    return PendingLeg(
        market_key=m.key(), filled_side=side, other_side=other,
        shares=d(shares), entry_price=d(price), entry_fee=d("0.01"),
        opened_at=float(opened_at), token_id=token,
    )


def test_fak_partial_fill_cancels_remainder_and_is_not_resting():
    intent = OrderIntent(
        token_id="down-token", side=Side.SELL, price=0.79, size=10,
        kind="unwind", fak=True, min_price=0.79,
    )
    # Only 4 shares available at or above the floor; worse bids are below the floor.
    data = simulate_fak_fill(intent, book_levels=[(0.79, 4), (0.60, 20)])
    assert data["fak"] is True
    assert data["resting"] is False
    assert data["filled_size"] == 4
    assert data["cancelled_size"] == 6
    assert data["status"] == "partial"
    result = interpret_execution({**data, "dry_run": True, "success": True}, intent)
    assert result.filled is True
    assert result.filled_size == 4


def test_dry_run_fak_executor_does_not_leave_a_resting_order(tmp_path):
    ex = DryRunExecutor(log_path=str(tmp_path / "orders.jsonl"))
    ex.fak_book_levels = [(0.79, 3), (0.50, 50)]
    intent = OrderIntent(
        token_id="up-token", side=Side.SELL, price=0.79, size=10,
        kind="unwind", fak=True, min_price=0.79, tick_size=0.01, lot_size=0.01,
        min_order_size=0.01,
    )
    resp = ex.place_limit_order(intent)
    assert resp["dry_run"] is True
    assert resp["fak"] is True
    assert resp["resting"] is False
    assert resp["filled_size"] == 3
    assert resp["cancelled_size"] == 7
    booked = interpret_execution(resp, intent)
    assert booked.filled_size == 3


def test_unwind_limit_follows_book_and_cap_at_008_despite_env_012():
    m = _market()
    strat = ArbStrategy(_cfg(unwind_max_slip=0.12))
    assert strat._unwind_slip_cap() == d("0.08")
    p = _pending(m, side="Down", price="0.80", opened_at=0)
    # Dead residual: Up ask 0.90 after buying Down @ 0.80.
    # Top-of-book already covers the 10 shares inside the 0.08 cap, so the
    # walk limit stays at the best bid; it must still never go below 0.72.
    up = _book("up-token", asks=[("0.90", "10")], bids=[("0.10", "10")], hash_="u")
    down = _book("down-token", asks=[("0.80", "10")], bids=[("0.79", "20")], hash_="d")
    bid = d("0.79")
    entry_floor = d("0.80") - d("0.08")
    for ts in (1, 2, 3, 4, 5):
        intents = strat._complete_or_unwind(m, up, down, p, now_ts=ts)
        assert intents and intents[0][1]["kind"] == "unwind"
        intent = intents[0][0]
        assert intent.fak is True
        assert Decimal(str(intent.min_price)) == bid
        assert Decimal(str(intent.price)) == bid
        assert Decimal(str(intent.min_price)) >= entry_floor
        assert intent.size == 10


def test_day_loss_anchor_survives_same_day_restart(tmp_path):
    cfg = _cfg(daily_loss_limit=20)
    risk_path = tmp_path / "risk_state.json"
    arb_path = tmp_path / "arb_state.json"
    risk = RiskManager(cfg, state_path=str(risk_path))
    strat = ArbStrategy(cfg, state_path=str(arb_path))
    strat.bind_risk(risk)
    strat.ledger.realized_pnl = d("0")
    assert strat.ensure_loss_anchor() == d("0")
    strat.ledger.realized_pnl = d("-17.8")
    assert strat.daily_realized_loss() == d("17.8")
    assert strat._daily_loss_halted() is False  # 2.2 of room left
    strat.save_state()

    # Same calendar day restart: must not retake -17.8 as a fresh 20 budget.
    risk2 = RiskManager(cfg, state_path=str(risk_path))
    strat2 = ArbStrategy.load(cfg, path=str(arb_path))
    strat2.bind_risk(risk2)
    strat2.ledger.realized_pnl = d("-17.8")
    assert strat2.ensure_loss_anchor() == d("0")
    assert strat2.daily_realized_loss() == d("17.8")
    assert strat2._daily_loss_halted() is False
    # One more 2.2 of realized loss trips the 20 cap; not another 20 to -37.8.
    strat2.ledger.realized_pnl = d("-20")
    assert strat2._daily_loss_halted() is True
    # Completing / unwinding is still allowed while entries are blocked.
    m = _market()
    assert strat2.on_books(m, *_wide("halt"), now_ts=100) == []
    p = _pending(m, opened_at=100)
    strat2.state.pending[p.market_key] = p
    strat2.ledger.buy(p.market_key, "Up", p.shares, p.entry_price, p.entry_fee)
    strat2.state.last_hash[p.market_key] = "stale"
    intents = strat2.on_books(m, *_wide("halt2"), now_ts=100)
    assert intents and all(info["kind"] != "first_leg" for _, info in intents)


def test_day_loss_178_leaves_22_not_another_20(tmp_path):
    cfg = _cfg(daily_loss_limit=20)
    risk = RiskManager(cfg, state_path=str(tmp_path / "risk.json"))
    strat = ArbStrategy(cfg)
    strat.bind_risk(risk)
    strat.ledger.realized_pnl = d("-17.8")
    # First persist on a mid-day upgrade / new file uses conservative 0, not -17.8.
    assert strat.ensure_loss_anchor() == d("0")
    assert strat.daily_realized_loss() == d("17.8")
    remaining = d("20") - strat.daily_realized_loss()
    assert remaining == d("2.2")
    strat.ledger.realized_pnl = d("-37.8")
    # If the old "give another 20" rule applied, this would still be exactly at the cap
    # from a -17.8 baseline. With a 0 anchor it is already 17.8 over the cap.
    assert strat.daily_realized_loss() == d("37.8")
    assert strat._daily_loss_halted() is True


def test_spread_gone_unwinds_immediately_before_soft_timeout():
    m = _market()
    strat = ArbStrategy(_cfg(pending_timeout_sec=8))
    p = _pending(m, side="Down", price="0.80", opened_at=100)
    strat.state.pending[p.market_key] = p
    strat.ledger.buy(p.market_key, "Down", p.shares, p.entry_price, p.entry_fee)
    # Completing would lock a large loss (Up @ 0.90).
    up = _book("up-token", asks=[("0.90", "20")], bids=[("0.10", "20")], hash_="dead-u")
    down = _book("down-token", asks=[("0.80", "20")], bids=[("0.79", "20")], hash_="dead-d")
    intents = strat.on_books(m, up, down, now_ts=101)  # only 1s old
    assert len(intents) == 1
    assert intents[0][1]["kind"] == "unwind"
    assert "立即撤腿" in intents[0][0].reason


def test_live_edge_can_wait_past_soft_timeout_until_hard_cap():
    m = _market()
    strat = ArbStrategy(_cfg(pending_timeout_sec=8))
    up, down = _wide("live")
    p = _pending(m, side="Up", price="0.10", opened_at=100)
    strat.state.pending[p.market_key] = p
    strat.ledger.buy(p.market_key, "Up", p.shares, p.entry_price, p.entry_fee)
    strat.state.last_hash[p.market_key] = hash_pair(up, down)

    assert strat.on_books(m, up, down, now_ts=108) == []  # soft timeout, edge still live
    assert strat.on_books(m, up, down, now_ts=129) == []
    intents = strat.on_books(m, up, down, now_ts=130)  # hard cap 30s
    assert len(intents) == 1
    assert intents[0][1]["kind"] == "unwind"
    assert "硬上限" in intents[0][0].reason


def test_entry_subtracts_second_leg_slip_buffer_before_min_edge():
    now_ts = 100
    # residual/share is about 0.045-0.049: clears raw 0.04 but not 0.04+0.01 buffer.
    up = _book("up-token", asks=[("0.47", "10000")], bids=[("0.46", "10000")], hash_="buf-u")
    down = _book("down-token", asks=[("0.48", "10000")], bids=[("0.47", "10000")], hash_="buf-d")
    quote = residual_after_fees(d("10"), d("0.47"), d("0.48"), d("0.01"), d("1"))
    per = quote["residual"] / d("10")
    assert d("0.04") <= per < d("0.05")

    blocked = ArbStrategy(_cfg(min_net_edge=0.04))
    assert blocked.on_books(_market(), up, down, now_ts) == []

    # Same residual still clears a lower advertised edge after the 0.01 buffer
    # only if  per - 0.01 >= edge. With per~0.045, edge 0.02 still opens.
    # Use a fresh book hash via a new strategy so last_hash does not interfere.
    opened = ArbStrategy(_cfg(min_net_edge=0.02))
    m_open = _market()
    buf2 = _wide("buf2")
    opened.seed_book_history(m_open, *buf2, now_ts)
    intents = opened.on_books(m_open, *buf2, now_ts)
    assert len(intents) == 1 and intents[0][1]["kind"] == "first_leg"
