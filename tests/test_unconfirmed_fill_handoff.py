"""Handoff fixes for unconfirmed official fills and restart inventory.

1. After a deferred fill is booked from an official-amount retry, the
   tracker must record booked_size and go terminal so a later user-channel
   event does not debit again, and the market leaves in-flight so a
   second leg / unwind can be sent.
2. Startup/periodic reconcile must see official live inventory that is
   not yet in token_map or the ledger, and after fail-closed must not
   send another second leg when the official other side is already filled.
"""
from __future__ import annotations

from types import SimpleNamespace

from polymarket_arb_paper.books import Book
from polymarket_arb_paper.fees import d, taker_fee
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.timeutil import fmt, from_unix

from arb_strategy import ArbStrategy, PendingLeg
from execution import OrderIntent, Side
from main import Runtime
from user_ws import LiveFillTracker, UserFillDelta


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


def _first_leg(key="eth-5m:handoff", size=7.473847, price=0.66, fee="0.128826"):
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


def _completable_books(m, shares="7.473847"):
    shares = d(shares)
    up = _book(m.up_token, asks=[("0.41", "20")], bids=[("0.39", "20")], hash_="hf-u")
    down = _book(
        m.down_token,
        asks=[("0.50", "20"), ("0.51", "20")],
        bids=[("0.49", "20")],
        hash_="hf-d",
    )
    return up, down, shares


# ---------- 1. retry booking must be idempotent and release in-flight ----------

def test_retry_unconfirmed_fill_updates_tracker_and_does_not_double_book():
    """REST defer → official retry books once; a later user-channel event must not debit again."""
    import config as config_mod

    strat = ArbStrategy(_cfg(starting_cash="100"))
    cash_before = strat.ledger.cash
    key = "eth-5m:retry-dup"
    info, intent = _first_leg(key)
    official = {"making_amount": None, "taking_amount": None}
    rt = _runtime(strat, official)

    prev = config_mod.cfg.dry_run
    config_mod.cfg.dry_run = False
    try:
        rt._defer_unconfirmed_fill(info, intent, 7.473847, order_id="ord-rest")
        tracked = rt.fills.orders["ord-rest"]
        assert tracked.booked_size == 0.0
        assert tracked.terminal is False
        assert key in rt.fills.in_flight_market_keys()
        assert strat.ledger.cash == cash_before
        assert strat.ledger.positions.get(key) is None

        official["making_amount"] = 4.805021
        official["taking_amount"] = 7.473847
        rt._retry_unconfirmed_fills()
        assert not rt._unconfirmed_fills
        assert strat.ledger.cash == cash_before - d("4.805021")
        assert strat.ledger.positions[key].up == d("7.473847")
        tracked = rt.fills.orders["ord-rest"]
        assert tracked.booked_size == 7.473847
        assert tracked.ledger_booked_size == 7.473847
        assert tracked.terminal is True
        assert key not in rt.fills.in_flight_market_keys()
        assert key not in rt._unconfirmed_market_keys()
        _assert_identity(strat.ledger)

        deltas = rt.fills.apply_message({
            "event_type": "order",
            "id": "ord-rest",
            "status": "MATCHED",
            "size_matched": "7.473847",
            "making_amount": "4.805021",
            "taking_amount": "7.473847",
        })
        assert deltas == []
        rt._book_user_deltas(deltas)
        assert strat.ledger.cash == cash_before - d("4.805021")
        assert strat.ledger.positions[key].up == d("7.473847")
        _assert_identity(strat.ledger)
    finally:
        config_mod.cfg.dry_run = prev


def test_retry_unconfirmed_fill_releases_in_flight_so_second_leg_can_run():
    """After retry books a first leg, the market is no longer in-flight and a hedge can be sent."""
    import config as config_mod

    m = _market()
    key = m.key()
    strat = ArbStrategy(_cfg(starting_cash="100"))
    shares = d("10")
    entry_px = d("0.40")
    entry_fee = taker_fee(shares, entry_px, m.fee_rate, m.fee_exponent)
    making = float(shares * entry_px + entry_fee)
    info = {
        "kind": "first_leg", "market_key": key,
        "filled_side": "Up", "other_side": "Down",
        "shares": str(shares), "price": str(entry_px), "fee": str(entry_fee),
    }
    intent = OrderIntent(
        token_id=m.up_token, side=Side.BUY, price=float(entry_px),
        size=float(shares), kind="first_leg", fak=True,
    )
    official = {"making_amount": None, "taking_amount": None}
    rt = _runtime(strat, official)

    prev = config_mod.cfg.dry_run
    config_mod.cfg.dry_run = False
    try:
        rt._defer_unconfirmed_fill(info, intent, float(shares), order_id="ord-hedge")
        official["making_amount"] = making
        official["taking_amount"] = float(shares)
        rt._retry_unconfirmed_fills()
        assert not rt._unconfirmed_fills
        assert key not in rt.fills.in_flight_market_keys()
        assert key not in rt._unconfirmed_market_keys()
        assert key in strat.state.pending
        _assert_identity(strat.ledger)

        # The evaluate path skips on_books while a market is in-flight.
        in_flight = rt.fills.in_flight_market_keys() | rt._unconfirmed_market_keys()
        assert key not in in_flight

        up, down, _ = _completable_books(m, shares)
        intents = strat._complete_or_unwind(m, up, down, strat.state.pending[key], now_ts=1)
        assert intents and intents[0][1]["kind"] == "second_leg"
    finally:
        config_mod.cfg.dry_run = prev


def test_user_channel_book_then_retry_does_not_double_book():
    """If the user channel books first, the trailing retry must not debit again."""
    import config as config_mod

    strat = ArbStrategy(_cfg(starting_cash="100"))
    cash_before = strat.ledger.cash
    key = "eth-5m:user-first"
    info, intent = _first_leg(key)
    official = {"making_amount": None, "taking_amount": None}
    rt = _runtime(strat, official)

    prev = config_mod.cfg.dry_run
    config_mod.cfg.dry_run = False
    try:
        rt._defer_unconfirmed_fill(info, intent, 7.473847, order_id="ord-user")
        official["making_amount"] = 4.805021
        official["taking_amount"] = 7.473847
        deltas = rt.fills.apply_message({
            "event_type": "order",
            "id": "ord-user",
            "status": "MATCHED",
            "size_matched": "7.473847",
            "making_amount": "4.805021",
            "taking_amount": "7.473847",
        })
        assert deltas and deltas[0].incremental_size == 7.473847
        rt._book_user_deltas(deltas)
        assert not rt._unconfirmed_fills
        assert strat.ledger.cash == cash_before - d("4.805021")
        assert strat.ledger.positions[key].up == d("7.473847")
        assert rt.fills.orders["ord-user"].terminal is True
        assert key not in rt.fills.in_flight_market_keys()
        _assert_identity(strat.ledger)

        # A direct retry afterwards is also a no-op.
        rt._unconfirmed_fills.append({
            "info": info, "intent": intent,
            "filled_size": 7.473847, "order_id": "ord-user",
        })
        rt._retry_unconfirmed_fills()
        assert not rt._unconfirmed_fills
        assert strat.ledger.cash == cash_before - d("4.805021")
        assert strat.ledger.positions[key].up == d("7.473847")
        _assert_identity(strat.ledger)
    finally:
        config_mod.cfg.dry_run = prev



def test_on_filled_does_not_treat_cumulative_official_as_increment():
    """A second on_filled with incremental size but cumulative official amounts must not double-book."""
    strat = ArbStrategy(_cfg(starting_cash="100"))
    cash_before = strat.ledger.cash
    key = "eth-5m:cum-on-filled"
    info, intent = _first_leg(key, size=10, price=0.40, fee="0.02")
    strat.on_filled(info, intent, filled_size=4.0, taking_amount=4.0, making_amount=1.60)
    strat.on_filled(info, intent, filled_size=6.0, taking_amount=10.0, making_amount=4.10)
    assert strat.ledger.positions[key].up == d("10")
    assert strat.ledger.positions[key].up_cost == d("4.10")
    assert strat.ledger.cash == cash_before - d("4.10")
    _assert_identity(strat.ledger)


def test_retry_unconfirmed_fill_deltas_partial_cumulative_lookup():
    """Partial book 4/1.60, later official lookup 10/4.10: book 10/4.10, not 14/5.70."""
    import config as config_mod

    strat = ArbStrategy(_cfg(starting_cash="100"))
    cash_before = strat.ledger.cash
    key = "eth-5m:retry-partial"
    info, intent = _first_leg(key, size=10, price=0.40, fee="0.02")
    official = {"making_amount": None, "taking_amount": None}
    rt = _runtime(strat, official)

    prev = config_mod.cfg.dry_run
    config_mod.cfg.dry_run = False
    try:
        strat.on_filled(info, intent, filled_size=4.0, taking_amount=4.0, making_amount=1.60)
        rt.fills.register(
            "ord-partial", intent, info,
            booked_size=4.0, booked_making=1.60, booked_taking=4.0,
            ledger_booked_size=4.0,
        )
        rt._defer_unconfirmed_fill(info, intent, 10.0, order_id="ord-partial")
        official["making_amount"] = 4.10
        official["taking_amount"] = 10
        rt._retry_unconfirmed_fills()
        assert not rt._unconfirmed_fills
        assert strat.ledger.positions[key].up == d("10")
        assert strat.ledger.positions[key].up_cost == d("4.10")
        assert strat.ledger.cash == cash_before - d("4.10")
        tracked = rt.fills.orders["ord-partial"]
        assert tracked.ledger_booked_size == 10
        assert abs((tracked.booked_making or 0) - 4.10) < 1e-12
        assert abs((tracked.booked_taking or 0) - 10) < 1e-12
        assert tracked.terminal is True
        _assert_identity(strat.ledger)

        # A later user-channel cumulative event must not debit again.
        deltas = rt.fills.apply_message({
            "event_type": "order",
            "id": "ord-partial",
            "status": "MATCHED",
            "size_matched": "10",
            "making_amount": "4.10",
            "taking_amount": "10",
        })
        rt._book_user_deltas(deltas)
        assert strat.ledger.cash == cash_before - d("4.10")
        assert strat.ledger.positions[key].up == d("10")
        assert strat.ledger.positions[key].up_cost == d("4.10")
        _assert_identity(strat.ledger)
    finally:
        config_mod.cfg.dry_run = prev


# ---------- 2. unmapped official inventory and no second leg after fail-closed ----------

def test_unmapped_official_live_inventory_is_seen_and_fail_closes():
    """Official live inventory not yet in token_map/ledger must be visible."""
    m = _market(asset="eth")
    strat = ArbStrategy(_cfg(starting_cash="100"))
    cash_before = strat.ledger.cash
    assert not strat.state.token_map
    assert not strat.ledger.positions

    msgs = strat.reconcile_with_exchange(
        token_sizes={m.up_token: 6, m.down_token: 0},
        now_ts=10_000,
        token_prices={m.up_token: 0.40, m.down_token: 0},
        token_values={m.up_token: 2.40, m.down_token: 0},
        markets={m.key(): m},
    )
    assert m.key() in strat.state.token_map
    assert strat.ledger.positions.get(m.key()) is None or strat.ledger.positions[m.key()].is_flat()
    assert strat.ledger.cash == cash_before
    assert strat.trading_fail_closed() is True
    assert strat._block_new_second_legs is True
    assert any("官方成本" in msg or "不补进" in msg for msg in msgs)
    _assert_identity(strat.ledger)


def test_unattributable_official_live_inventory_fail_closes():
    """A live official holding that cannot be mapped to a known market fail-closes."""
    strat = ArbStrategy(_cfg(starting_cash="100"))
    cash_before = strat.ledger.cash
    msgs = strat.reconcile_with_exchange(
        token_sizes={"mystery-token": 5},
        now_ts=10_000,
        token_prices={"mystery-token": 0.40},
        token_values={"mystery-token": 2.00},
        markets={},
    )
    assert not strat.ledger.positions
    assert strat.ledger.cash == cash_before
    assert strat.trading_fail_closed() is True
    assert strat._block_new_second_legs is True
    assert any("无法安全归属" in msg for msg in msgs)
    _assert_identity(strat.ledger)


def test_unmapped_zero_value_leftover_is_not_treated_as_live():
    """Zero-value settled leftovers not in token_map must not fail-close."""
    strat = ArbStrategy(_cfg(starting_cash="100"))
    msgs = strat.reconcile_with_exchange(
        token_sizes={"old-loser-token": 8},
        now_ts=10_000,
        token_prices={"old-loser-token": 0},
        token_values={"old-loser-token": 0},
        markets={},
    )
    assert strat.trading_fail_closed() is False
    assert strat._block_new_second_legs is False
    assert strat.ledger.cash == d("100")
    assert not any("无法安全归属" in msg for msg in msgs)
    _assert_identity(strat.ledger)


def test_unmapped_inventory_with_official_cost_is_granted_once():
    m = _market(asset="eth")
    strat = ArbStrategy(_cfg(starting_cash="100"))
    cash_before = strat.ledger.cash
    msgs = strat.reconcile_with_exchange(
        token_sizes={m.up_token: 6, m.down_token: 0},
        now_ts=10_000,
        official_costs={m.up_token: d("2.40")},
        markets={m.key(): m},
    )
    assert any("扣现金" in msg for msg in msgs)
    assert strat.ledger.positions[m.key()].up == d("6")
    assert strat.ledger.positions[m.key()].up_cost == d("2.40")
    assert strat.ledger.cash == cash_before - d("2.40")
    assert strat.trading_fail_closed() is False
    _assert_identity(strat.ledger)

    strat.reconcile_with_exchange(
        token_sizes={m.up_token: 6, m.down_token: 0},
        now_ts=20_000,
        official_costs={m.up_token: d("2.40")},
        markets={m.key(): m},
    )
    assert strat.ledger.cash == cash_before - d("2.40")
    assert strat.ledger.positions[m.key()].up == d("6")
    _assert_identity(strat.ledger)


def test_fail_closed_unbooked_second_leg_does_not_send_another_second_leg():
    """First leg booked, official second leg filled but unbooked: no new second leg."""
    m = _market()
    key = m.key()
    strat = ArbStrategy(_cfg(starting_cash="100"))
    shares = d("10")
    entry_px = d("0.40")
    entry_fee = taker_fee(shares, entry_px, m.fee_rate, m.fee_exponent)
    strat.state.token_map[key] = {"Up": m.up_token, "Down": m.down_token}
    strat.state.pending[key] = PendingLeg(
        market_key=key, filled_side="Up", other_side="Down",
        shares=shares, entry_price=entry_px, entry_fee=entry_fee,
        opened_at=0.0, token_id=m.up_token,
    )
    strat.ledger.buy(key, "Up", shares, entry_px, entry_fee)
    cash_after_first = strat.ledger.cash
    _assert_identity(strat.ledger)

    # Control: the same books would complete a hedge before fail-closed.
    control = ArbStrategy(_cfg(starting_cash="100"))
    control.state.pending[key] = PendingLeg(
        market_key=key, filled_side="Up", other_side="Down",
        shares=shares, entry_price=entry_px, entry_fee=entry_fee,
        opened_at=0.0, token_id=m.up_token,
    )
    control.ledger.buy(key, "Up", shares, entry_px, entry_fee)
    up, down, _ = _completable_books(m, shares)
    control_intents = control._complete_or_unwind(m, up, down, control.state.pending[key], now_ts=1)
    assert control_intents and control_intents[0][1]["kind"] == "second_leg"

    msgs = strat.reconcile_with_exchange(
        token_sizes={m.up_token: float(shares), m.down_token: float(shares)},
        now_ts=10_000,
        token_prices={m.up_token: 0.40, m.down_token: 0.50},
        token_values={m.up_token: 4.0, m.down_token: 5.0},
    )
    assert strat.trading_fail_closed() is True
    assert strat._block_new_second_legs is True
    assert strat.ledger.cash == cash_after_first
    assert strat.ledger.positions[key].up == shares
    assert strat.ledger.positions[key].down == 0 or strat.ledger.positions[key].down == d("0")
    assert any("官方成本" in msg or "不补进" in msg for msg in msgs)
    _assert_identity(strat.ledger)

    intents = strat._complete_or_unwind(m, up, down, strat.state.pending[key], now_ts=1)
    assert all(info["kind"] != "second_leg" for _, info in intents)
    # Age is still inside the soft timeout, so the booked first leg is not forced off.
    assert intents == []
    assert strat.ledger.cash == cash_after_first
    _assert_identity(strat.ledger)
