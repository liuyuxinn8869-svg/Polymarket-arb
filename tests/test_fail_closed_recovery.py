"""Reason-specific recovery for recoverable fail_closed causes.

Each recoverable reason is cleared only when that specific problem is gone.
Unreadable/corrupt state, and a fill with no order id and no official
amount, stay latched until process end. Open-order snapshot success does
not blanket-clear other reasons.
"""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

from polymarket_arb_paper.books import Book
from polymarket_arb_paper.fees import d
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.timeutil import fmt, from_unix

from arb_strategy import (
    ArbStrategy,
    UNATTRIBUTABLE_LIVE_INVENTORY_REASON,
    UNREADABLE_STATE_LOAD_REASON,
    UNREADABLE_STATE_RECOVER_REASON,
    missing_official_cost_reason,
    cost_exceeds_cash_reason,
)
from main import (
    INCOMPLETE_POSITION_SNAPSHOT_REASON,
    OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK,
    apply_exchange_snapshot,
)


NO_ORDER_ID_COST_REASON = "成交已发生但没有订单号也没有官方金额，无法确认成本，停止开第一腿"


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


def _viable_books(market, hash_="entry"):
    up = _book(market.up_token, [("0.40", "10000")], [("0.39", "10000")], hash_ + "-u")
    down = _book(market.down_token, [("0.45", "10000")], [("0.44", "10000")], hash_ + "-d")
    return up, down


def _has_first_leg(intents) -> bool:
    return any((info or {}).get("kind") == "first_leg" for _, info in intents)


def _first_leg_intents(strat, market, now_ts=10_000):
    market = market if market.end_unix > now_ts + 600 else _market(
        asset=market.asset, end_unix=now_ts + 600, tf=market.tf,
        up_token=market.up_token, down_token=market.down_token,
        slug=market.slug,
    )
    strat.cfg.size_fraction = 1.0
    up, down = _viable_books(market)
    strat.seed_book_history(market, up, down, now_ts)
    return strat.on_books(market, up, down, now_ts=now_ts), market


def _assert_identity(ledger):
    inv = sum((p.up_cost + p.down_cost) for p in ledger.positions.values())
    assert ledger.cash + inv == ledger.starting_cash + ledger.realized_pnl


def test_incomplete_position_snapshot_blocks_until_complete_dict():
    strat = ArbStrategy(_cfg())
    m = _market()
    msgs = apply_exchange_snapshot(strat, None)
    assert any("持仓列表无法完整分页" in msg for msg in msgs)
    assert strat.trading_fail_closed() is True
    assert INCOMPLETE_POSITION_SNAPSHOT_REASON in strat._fail_closed_reasons
    assert strat._block_new_second_legs is True
    assert INCOMPLETE_POSITION_SNAPSHOT_REASON in strat._block_new_second_legs_reasons
    intents, m = _first_leg_intents(strat, m)
    assert intents == []
    assert _has_first_leg(intents) is False

    apply_exchange_snapshot(strat, {})
    assert INCOMPLETE_POSITION_SNAPSHOT_REASON not in strat._fail_closed_reasons
    assert INCOMPLETE_POSITION_SNAPSHOT_REASON not in strat._block_new_second_legs_reasons
    assert strat.trading_fail_closed() is False
    assert strat._block_new_second_legs is False
    intents, m = _first_leg_intents(strat, m)
    assert _has_first_leg(intents) is True


def test_incomplete_position_snapshot_does_not_clear_other_reasons():
    strat = ArbStrategy(_cfg())
    m = _market()
    other = NO_ORDER_ID_COST_REASON
    strat.fail_closed(other)
    apply_exchange_snapshot(strat, None)
    assert strat.trading_fail_closed() is True
    assert INCOMPLETE_POSITION_SNAPSHOT_REASON in strat._fail_closed_reasons
    assert other in strat._fail_closed_reasons
    assert _first_leg_intents(strat, m)[0] == []

    apply_exchange_snapshot(strat, {})
    assert INCOMPLETE_POSITION_SNAPSHOT_REASON not in strat._fail_closed_reasons
    assert other in strat._fail_closed_reasons
    assert strat.trading_fail_closed() is True
    intents, _ = _first_leg_intents(strat, m)
    assert intents == []


def test_missing_official_cost_clears_only_when_costs_applied():
    m = _market()
    strat = ArbStrategy(_cfg(starting_cash="100"))
    msgs = strat.reconcile_with_exchange(
        token_sizes={m.up_token: 6, m.down_token: 0},
        now_ts=10_000,
        official_costs=None,
        markets={m.key(): m},
    )
    reason = missing_official_cost_reason(m.key(), "Up", d("6"))
    assert any("没有可靠官方成本" in msg for msg in msgs)
    assert strat.trading_fail_closed() is True
    assert reason in strat._fail_closed_reasons
    assert strat._block_new_second_legs is True
    assert reason in strat._block_new_second_legs_reasons
    assert strat.ledger.positions.get(m.key()) is None or strat.ledger.positions[m.key()].is_flat()
    intents, m2 = _first_leg_intents(strat, m)
    assert intents == []

    # Still missing costs: keep this reason.
    strat.reconcile_with_exchange(
        token_sizes={m.up_token: 6, m.down_token: 0},
        now_ts=20_000,
        official_costs=None,
        markets={m.key(): m},
    )
    assert reason in strat._fail_closed_reasons
    assert strat.trading_fail_closed() is True
    assert _first_leg_intents(strat, m2)[0] == []

    # Official costs later fetched and applied.
    strat.reconcile_with_exchange(
        token_sizes={m.up_token: 6, m.down_token: 0},
        now_ts=30_000,
        official_costs={m.up_token: d("2.40")},
        markets={m.key(): m},
    )
    assert reason not in strat._fail_closed_reasons
    assert reason not in strat._block_new_second_legs_reasons
    assert strat.trading_fail_closed() is False
    assert strat._block_new_second_legs is False
    assert strat.ledger.positions[m.key()].up == d("6")
    assert strat.ledger.positions[m.key()].up_cost == d("2.40")
    _assert_identity(strat.ledger)
    intents, _ = _first_leg_intents(strat, m2)
    # Inventory is now booked on this market, so a new first leg on the
    # same key may be blocked by existing position rules. The halt itself
    # is gone; use a flat sister market for the first-leg gate.
    other = _market(asset="btc", end_unix=m2.end_unix)
    intents, _ = _first_leg_intents(strat, other)
    assert _has_first_leg(intents) is True


def test_missing_official_cost_clears_when_inventory_no_longer_present():
    m = _market()
    strat = ArbStrategy(_cfg(starting_cash="100"))
    strat.reconcile_with_exchange(
        token_sizes={m.up_token: 6, m.down_token: 0},
        now_ts=10_000,
        official_costs=None,
        markets={m.key(): m},
    )
    reason = missing_official_cost_reason(m.key(), "Up", d("6"))
    assert reason in strat._fail_closed_reasons
    assert strat.trading_fail_closed() is True

    apply_exchange_snapshot(
        strat, {}, official_costs=None, now_ts=20_000, markets={m.key(): m},
    )
    assert reason not in strat._fail_closed_reasons
    assert reason not in strat._block_new_second_legs_reasons
    assert strat.trading_fail_closed() is False
    assert strat._block_new_second_legs is False
    intents, _ = _first_leg_intents(strat, m)
    assert _has_first_leg(intents) is True


def test_missing_official_cost_does_not_clear_other_reasons():
    m = _market()
    strat = ArbStrategy(_cfg(starting_cash="100"))
    other = NO_ORDER_ID_COST_REASON
    strat.fail_closed(other)
    strat.reconcile_with_exchange(
        token_sizes={m.up_token: 6, m.down_token: 0},
        now_ts=10_000,
        official_costs=None,
        markets={m.key(): m},
    )
    cost_reason = missing_official_cost_reason(m.key(), "Up", d("6"))
    assert cost_reason in strat._fail_closed_reasons
    assert other in strat._fail_closed_reasons

    strat.reconcile_with_exchange(
        token_sizes={m.up_token: 6, m.down_token: 0},
        now_ts=20_000,
        official_costs={m.up_token: d("2.40")},
        markets={m.key(): m},
    )
    assert cost_reason not in strat._fail_closed_reasons
    assert other in strat._fail_closed_reasons
    assert strat.trading_fail_closed() is True
    intents, m2 = _first_leg_intents(strat, m)
    # Same market now has booked inventory; the leftover halt still blocks
    # a first leg on any market.
    other_m = _market(asset="btc", end_unix=m2.end_unix)
    assert _first_leg_intents(strat, other_m)[0] == []


def test_missing_official_cost_stays_when_grant_skipped_for_grace_inflight_or_settled():
    """A known official cost must not lift missing_cost while grant is skipped."""

    def _latch(asset):
        m = _market(asset=asset)
        strat = ArbStrategy(_cfg(starting_cash="100"))
        strat.reconcile_with_exchange(
            token_sizes={m.up_token: 6, m.down_token: 0},
            now_ts=10_000,
            official_costs=None,
            markets={m.key(): m},
        )
        reason = missing_official_cost_reason(m.key(), "Up", d("6"))
        assert reason in strat._fail_closed_reasons
        assert reason in strat._block_new_second_legs_reasons
        assert strat.trading_fail_closed() is True
        return strat, m, reason

    def _assert_still_latched(strat, m, reason, now_ts):
        assert reason in strat._fail_closed_reasons
        assert reason in strat._block_new_second_legs_reasons
        assert strat.trading_fail_closed() is True
        assert strat._block_new_second_legs is True
        pos = strat.ledger.positions.get(m.key())
        assert pos is None or pos.is_flat()
        _assert_identity(strat.ledger)
        other = _market(asset="btc", end_unix=now_ts + 600)
        assert _first_leg_intents(strat, other, now_ts=now_ts)[0] == []

    # Recent fill: grant is skipped for RECONCILE_GRACE_SEC.
    strat, m, reason = _latch("eth")
    strat._recent_fill_ts[m.key()] = 10_030
    strat.reconcile_with_exchange(
        token_sizes={m.up_token: 6, m.down_token: 0},
        now_ts=10_050,
        official_costs={m.up_token: d("2.40")},
        markets={m.key(): m},
    )
    _assert_still_latched(strat, m, reason, 10_050)

    # After the grace window, the same costs can be granted and the reason lifts.
    strat.reconcile_with_exchange(
        token_sizes={m.up_token: 6, m.down_token: 0},
        now_ts=10_100,
        official_costs={m.up_token: d("2.40")},
        markets={m.key(): m},
    )
    assert reason not in strat._fail_closed_reasons
    assert reason not in strat._block_new_second_legs_reasons
    assert strat.trading_fail_closed() is False
    assert strat.ledger.positions[m.key()].up == d("6")
    assert strat.ledger.positions[m.key()].up_cost == d("2.40")
    _assert_identity(strat.ledger)

    # In-flight keys skip the whole market, even when costs are known.
    strat, m, reason = _latch("eth")
    strat.reconcile_with_exchange(
        token_sizes={m.up_token: 6, m.down_token: 0},
        now_ts=20_000,
        official_costs={m.up_token: d("2.40")},
        markets={m.key(): m},
        in_flight_keys={m.key()},
    )
    _assert_still_latched(strat, m, reason, 20_000)

    # settled_keys also skip the grant while official inventory is still live.
    strat, m, reason = _latch("eth")
    strat.settled_keys.add(m.key())
    strat.reconcile_with_exchange(
        token_sizes={m.up_token: 6, m.down_token: 0},
        now_ts=20_000,
        official_costs={m.up_token: d("2.40")},
        markets={m.key(): m},
    )
    _assert_still_latched(strat, m, reason, 20_000)


def test_missing_official_cost_clears_when_reclassified_as_cash_short():
    """Known cost that cannot be granted for cash short lifts missing_cost."""
    m = _market()
    strat = ArbStrategy(_cfg(starting_cash="2"))
    strat.reconcile_with_exchange(
        token_sizes={m.up_token: 6, m.down_token: 0},
        now_ts=10_000,
        official_costs=None,
        markets={m.key(): m},
    )
    missing = missing_official_cost_reason(m.key(), "Up", d("6"))
    assert missing in strat._fail_closed_reasons
    assert missing in strat._block_new_second_legs_reasons

    strat.reconcile_with_exchange(
        token_sizes={m.up_token: 6, m.down_token: 0},
        now_ts=20_000,
        official_costs={m.up_token: d("2.40")},
        markets={m.key(): m},
    )
    cash_short = cost_exceeds_cash_reason(m.key(), "Up", d("6"), d("2.40"))
    assert missing not in strat._fail_closed_reasons
    assert missing not in strat._block_new_second_legs_reasons
    assert cash_short in strat._fail_closed_reasons
    assert cash_short in strat._block_new_second_legs_reasons
    assert strat.trading_fail_closed() is True
    pos = strat.ledger.positions.get(m.key())
    assert pos is None or pos.is_flat()
    _assert_identity(strat.ledger)


def test_unattributable_live_inventory_clears_only_when_gone():
    strat = ArbStrategy(_cfg(starting_cash="100"))
    m = _market()
    msgs = strat.reconcile_with_exchange(
        token_sizes={"mystery-token": 5},
        now_ts=10_000,
        token_prices={"mystery-token": 0.40},
        token_values={"mystery-token": 2.00},
        markets={},
    )
    assert any("无法安全归属" in msg for msg in msgs)
    assert UNATTRIBUTABLE_LIVE_INVENTORY_REASON in strat._fail_closed_reasons
    assert UNATTRIBUTABLE_LIVE_INVENTORY_REASON in strat._block_new_second_legs_reasons
    assert strat.trading_fail_closed() is True
    assert _first_leg_intents(strat, m)[0] == []

    # Still unbooked and unattributable.
    strat.reconcile_with_exchange(
        token_sizes={"mystery-token": 5},
        now_ts=20_000,
        token_prices={"mystery-token": 0.40},
        token_values={"mystery-token": 2.00},
        markets={},
    )
    assert UNATTRIBUTABLE_LIVE_INVENTORY_REASON in strat._fail_closed_reasons
    assert strat.trading_fail_closed() is True
    assert _first_leg_intents(strat, m)[0] == []

    # Later complete snapshot shows it is no longer live unbooked inventory.
    apply_exchange_snapshot(strat, {}, now_ts=30_000, markets={})
    assert UNATTRIBUTABLE_LIVE_INVENTORY_REASON not in strat._fail_closed_reasons
    assert UNATTRIBUTABLE_LIVE_INVENTORY_REASON not in strat._block_new_second_legs_reasons
    assert strat.trading_fail_closed() is False
    assert strat._block_new_second_legs is False
    intents, _ = _first_leg_intents(strat, m)
    assert _has_first_leg(intents) is True


def test_unattributable_does_not_clear_other_reasons():
    strat = ArbStrategy(_cfg(starting_cash="100"))
    other = NO_ORDER_ID_COST_REASON
    strat.fail_closed(other)
    strat.reconcile_with_exchange(
        token_sizes={"mystery-token": 5},
        now_ts=10_000,
        token_prices={"mystery-token": 0.40},
        token_values={"mystery-token": 2.00},
        markets={},
    )
    apply_exchange_snapshot(strat, {}, now_ts=20_000, markets={})
    assert UNATTRIBUTABLE_LIVE_INVENTORY_REASON not in strat._fail_closed_reasons
    assert other in strat._fail_closed_reasons
    assert strat.trading_fail_closed() is True
    m = _market()
    assert _first_leg_intents(strat, m)[0] == []


def test_cost_exceeds_cash_clears_when_later_granted_or_gone():
    m = _market()
    strat = ArbStrategy(_cfg(starting_cash="2"))
    msgs = strat.reconcile_with_exchange(
        token_sizes={m.up_token: 6, m.down_token: 0},
        now_ts=10_000,
        official_costs={m.up_token: d("2.40")},
        markets={m.key(): m},
    )
    reason = cost_exceeds_cash_reason(m.key(), "Up", d("6"), d("2.40"))
    assert any("超过账本现金" in msg for msg in msgs)
    assert reason in strat._fail_closed_reasons
    assert strat.trading_fail_closed() is True
    assert _first_leg_intents(strat, m)[0] == []

    # Inventory still present and still too expensive: keep the reason.
    strat.reconcile_with_exchange(
        token_sizes={m.up_token: 6, m.down_token: 0},
        now_ts=20_000,
        official_costs={m.up_token: d("2.40")},
        markets={m.key(): m},
    )
    assert reason in strat._fail_closed_reasons
    assert strat.trading_fail_closed() is True

    # Inventory no longer present as live unbooked.
    apply_exchange_snapshot(
        strat, {}, official_costs={m.up_token: d("2.40")},
        now_ts=30_000, markets={m.key(): m},
    )
    assert reason not in strat._fail_closed_reasons
    assert reason not in strat._block_new_second_legs_reasons
    assert strat.trading_fail_closed() is False
    # The starting cash was only $2 so the halt could fire; top up only
    # to exercise the first-leg gate after the reason is gone.
    strat.ledger.cash = d("200")
    strat.ledger.starting_cash = d("200")
    intents, _ = _first_leg_intents(strat, m)
    assert _has_first_leg(intents) is True


def test_cost_exceeds_cash_clears_when_later_granted():
    m = _market()
    strat = ArbStrategy(_cfg(starting_cash="2"))
    strat.reconcile_with_exchange(
        token_sizes={m.up_token: 6, m.down_token: 0},
        now_ts=10_000,
        official_costs={m.up_token: d("2.40")},
        markets={m.key(): m},
    )
    reason = cost_exceeds_cash_reason(m.key(), "Up", d("6"), d("2.40"))
    assert reason in strat._fail_closed_reasons
    # Test-only: later cash is enough to apply the official cost.
    strat.ledger.cash = d("10")
    strat.ledger.starting_cash = d("10")
    strat.reconcile_with_exchange(
        token_sizes={m.up_token: 6, m.down_token: 0},
        now_ts=20_000,
        official_costs={m.up_token: d("2.40")},
        markets={m.key(): m},
    )
    assert reason not in strat._fail_closed_reasons
    assert strat.trading_fail_closed() is False
    assert strat.ledger.positions[m.key()].up == d("6")
    assert strat.ledger.positions[m.key()].up_cost == d("2.40")
    _assert_identity(strat.ledger)


def test_unreadable_state_stays_latched_after_complete_snapshot():
    strat = ArbStrategy(_cfg())
    strat._state_unreadable = True
    strat.fail_closed(UNREADABLE_STATE_LOAD_REASON)
    strat.block_new_second_legs(UNREADABLE_STATE_LOAD_REASON)
    m = _market()
    assert strat.trading_fail_closed() is True
    assert _first_leg_intents(strat, m)[0] == []

    apply_exchange_snapshot(
        strat, {}, now_ts=10_000, markets={m.key(): m},
    )
    assert UNREADABLE_STATE_LOAD_REASON in strat._fail_closed_reasons
    assert UNREADABLE_STATE_LOAD_REASON in strat._block_new_second_legs_reasons
    assert strat.trading_fail_closed() is True
    assert strat._state_unreadable is True
    assert _first_leg_intents(strat, m)[0] == []

    # recover_unbooked_inventory also must not lift the load-time latch,
    # and adds the recover-path reason without clearing either.
    msgs = strat.recover_unbooked_inventory(markets={m.key(): m})
    assert any("不按空账补进" in msg for msg in msgs)
    assert UNREADABLE_STATE_LOAD_REASON in strat._fail_closed_reasons
    assert UNREADABLE_STATE_RECOVER_REASON in strat._fail_closed_reasons
    assert strat.trading_fail_closed() is True


def test_unreadable_load_stays_latched_after_reconcile(tmp_path):
    path = Path(tmp_path) / "arb_state.json"
    path.write_text("{not-json", encoding="utf-8")
    strat = ArbStrategy.load(_cfg(), path=str(path))
    assert strat._state_unreadable is True
    assert strat.trading_fail_closed() is True
    assert UNREADABLE_STATE_LOAD_REASON in strat._fail_closed_reasons
    damaged = path.read_text(encoding="utf-8")

    apply_exchange_snapshot(strat, {}, now_ts=10_000, markets={})
    strat.reconcile_with_exchange(token_sizes={}, now_ts=10_000, markets={})
    assert strat._state_unreadable is True
    assert UNREADABLE_STATE_LOAD_REASON in strat._fail_closed_reasons
    assert strat.trading_fail_closed() is True
    assert path.read_text(encoding="utf-8") == damaged
    assert strat.may_persist_state() is False
    strat.save_state()
    assert path.read_text(encoding="utf-8") == damaged


def test_no_order_id_fill_reason_stays_latched():
    strat = ArbStrategy(_cfg())
    strat.fail_closed(NO_ORDER_ID_COST_REASON)
    m = _market()
    apply_exchange_snapshot(strat, {}, now_ts=10_000, markets={m.key(): m})
    assert NO_ORDER_ID_COST_REASON in strat._fail_closed_reasons
    assert strat.trading_fail_closed() is True
    assert _first_leg_intents(strat, m)[0] == []


def test_complete_position_snapshot_does_not_clear_snapshot_unavailable():
    """BOT-79: inventory snapshot success must not lift the open-order halt."""
    strat = ArbStrategy(_cfg())
    strat.fail_closed(OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK)
    strat.block_new_second_legs(OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK)
    apply_exchange_snapshot(strat, {}, now_ts=10_000, markets={})
    assert OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK in strat._fail_closed_reasons
    assert OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK in strat._block_new_second_legs_reasons
    assert strat.trading_fail_closed() is True
    m = _market()
    assert _first_leg_intents(strat, m)[0] == []
