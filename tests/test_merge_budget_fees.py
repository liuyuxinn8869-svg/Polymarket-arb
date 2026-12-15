"""Real merge/redeem budgeting and fees_paid reporting (2026-12-06)."""
from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace

from polymarket_arb_paper.fees import d
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.timeutil import fmt, from_unix

from arb_strategy import ArbStrategy
from execution import OrderIntent, Side, shares_to_base_units
from polymarket_arb_paper.ledger import Ledger


def _cfg(**kwargs):
    base = dict(
        dry_run=False,
        starting_cash=100,
        size_fraction=0.03,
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


def _market(**kwargs) -> Market:
    vals = dict(
        tf="5m",
        asset="eth",
        slug="eth-updown-5m-test",
        title="ETH Up or Down test",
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


def _assert_identity(ledger: Ledger):
    inv = sum((p.up_cost + p.down_cost) for p in ledger.positions.values())
    assert ledger.cash + inv == ledger.starting_cash + ledger.realized_pnl


class FakePositionOps:
    def __init__(self, merge_ok=True, redeem_ok=True):
        self.merge_ok = merge_ok
        self.redeem_ok = redeem_ok
        self.merge_calls = []
        self.redeem_calls = []

    def merge_positions(self, *, condition_id, shares, metadata=None):
        self.merge_calls.append(
            {"condition_id": condition_id, "shares": float(shares), "metadata": metadata}
        )
        if not self.merge_ok:
            return {"ok": False, "shares": None, "error": "merge denied"}
        return {"ok": True, "shares": float(shares), "error": None}

    def redeem_positions(self, *, condition_id, metadata=None):
        self.redeem_calls.append({"condition_id": condition_id, "metadata": metadata})
        if not self.redeem_ok:
            return {"ok": False, "error": "redeem denied"}
        return {"ok": True, "shares": None, "error": None}


def test_shares_to_base_units_rounds_down():
    assert shares_to_base_units("1") == 1_000_000
    assert shares_to_base_units("5.62") == 5_620_000
    assert shares_to_base_units("0.0000004") == 0


def test_live_available_cash_is_min_of_ledger_and_exchange():
    strat = ArbStrategy(_cfg(starting_cash="100"))
    assert strat.available_cash() == d("0")  # exchange cash unknown → fail-closed
    strat.reconcile_with_exchange({}, exchange_cash=40.0, now_ts=1)
    assert strat._have_exchange_cash is True
    assert strat.available_cash() == d("40")
    strat.ledger.cash = d("30")
    assert strat.available_cash() == d("30")
    strat.reserve_cash("r1", d("10"))
    assert strat.available_cash() == d("20")


def test_dry_run_available_cash_ignores_missing_exchange():
    strat = ArbStrategy(_cfg(dry_run=True, starting_cash="100"))
    assert strat.available_cash() == d("100")


def test_merge_failure_does_not_credit_cash():
    strat = ArbStrategy(_cfg(starting_cash="100"))
    ops = FakePositionOps(merge_ok=False)
    strat.bind_position_ops(ops)
    key = "eth-5m:1"
    strat.state.token_map[key] = {"Up": "u", "Down": "d", "condition_id": "0x1"}
    strat.ledger.buy(key, "Up", d("6"), d("0.40"), d("0.02"))
    strat.ledger.buy(key, "Down", d("6"), d("0.50"), d("0.03"))
    cash_before = strat.ledger.cash
    events = strat.merge_paired_inventory(key)
    assert events == []
    assert strat.ledger.n_merges == 0
    assert strat.ledger.cash == cash_before
    assert strat.ledger.positions[key].up == d("6")
    assert len(ops.merge_calls) == 1
    _assert_identity(strat.ledger)


def test_merge_success_credits_only_after_ops_ok():
    strat = ArbStrategy(_cfg(starting_cash="100"))
    ops = FakePositionOps(merge_ok=True)
    strat.bind_position_ops(ops)
    key = "eth-5m:1"
    strat.state.token_map[key] = {"Up": "u", "Down": "d", "condition_id": "0x1"}
    strat.ledger.buy(key, "Up", d("6"), d("0.40"), d("0.02"))
    strat.ledger.buy(key, "Down", d("6"), d("0.50"), d("0.03"))
    cash_before = strat.ledger.cash
    events = strat.merge_paired_inventory(key)
    assert len(events) == 1
    assert events[0]["kind"] == "live_merge"
    assert strat.ledger.cash == cash_before + d("6")
    assert strat.ledger.n_merges == 1
    assert strat.ledger.positions == {}
    _assert_identity(strat.ledger)


def test_official_buy_increments_fees_paid_without_double_debit():
    strat = ArbStrategy(_cfg(starting_cash="100"))
    key = "eth-5m:fee"
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=6, kind="first_leg")
    cash_before = strat.ledger.cash
    fees_before = strat.ledger.fees_paid
    # Quote 0.40; official paid 2.52 for 6 shares → inferred fee 0.12
    strat.on_filled(
        {"kind": "first_leg", "market_key": key, "filled_side": "Up",
         "other_side": "Down", "shares": "6", "price": "0.40", "fee": "0.12"},
        intent,
        filled_size=6,
        taking_amount=6,
        making_amount=2.52,
    )
    assert strat.ledger.cash == cash_before - d("2.52")
    assert strat.ledger.fees_paid == fees_before + d("0.12")
    pos = strat.ledger.positions[key]
    assert pos.up_cost == d("2.52")
    _assert_identity(strat.ledger)


def test_official_buy_better_than_quote_uses_quoted_fee_for_report():
    strat = ArbStrategy(_cfg(starting_cash="100"))
    key = "eth-5m:better"
    intent = OrderIntent(token_id="down-token", side=Side.BUY, price=0.35, size=6.09, kind="first_leg")
    fees_before = strat.ledger.fees_paid
    cash_before = strat.ledger.cash
    quoted_fee = d("0.05")
    strat.on_filled(
        {"kind": "first_leg", "market_key": key, "filled_side": "Down",
         "other_side": "Up", "shares": "6.09", "price": "0.35", "fee": str(quoted_fee)},
        intent,
        filled_size=6.09,
        taking_amount=6.09,
        making_amount=1.7052,  # better than 0.35*6.09
    )
    assert strat.ledger.cash == cash_before - d("1.7052")
    assert strat.ledger.fees_paid == fees_before + quoted_fee
    _assert_identity(strat.ledger)


def test_official_unwind_increments_fees_paid_without_double_credit():
    strat = ArbStrategy(_cfg(starting_cash="100"))
    key = "btc-15m:uw"
    buy = OrderIntent(token_id="down-token", side=Side.BUY, price=0.28, size=6, kind="first_leg")
    strat.on_filled(
        {"kind": "first_leg", "market_key": key, "filled_side": "Down",
         "other_side": "Up", "shares": "6", "price": "0.28", "fee": "0"},
        buy, filled_size=6, taking_amount=6, making_amount=1.68,
    )
    cash_after_buy = strat.ledger.cash
    fees_after_buy = strat.ledger.fees_paid
    sell = OrderIntent(token_id="down-token", side=Side.SELL, price=0.37, size=6, kind="unwind")
    # Quote bid 0.37 → gross 2.22; taking 2.10 → fee 0.12
    strat.on_filled(
        {"kind": "unwind", "market_key": key, "filled_side": "Down",
         "shares": "6", "bid": "0.37", "fee": "0.12"},
        sell, filled_size=6, taking_amount=2.10, making_amount=6,
    )
    assert strat.ledger.cash == cash_after_buy + d("2.10")
    assert strat.ledger.fees_paid == fees_after_buy + d("0.12")
    _assert_identity(strat.ledger)


def test_redeem_failure_does_not_credit_settlement():
    strat = ArbStrategy(_cfg(starting_cash="100"))
    ops = FakePositionOps(redeem_ok=False)
    strat.bind_position_ops(ops)
    m = _market()
    key = m.key()
    strat.state.token_map[key] = {"Up": m.up_token, "Down": m.down_token, "condition_id": m.condition_id}
    strat.ledger.buy(key, "Up", d("6"), d("0.40"), d("0.01"))
    cash_before = strat.ledger.cash
    m.outcome_prices = ["1", "0"]
    events = strat.settle_market(m)
    assert events == []
    assert strat.ledger.n_redeems == 0
    assert strat.ledger.cash == cash_before
    assert key in strat.ledger.positions
    assert len(ops.redeem_calls) == 1


def test_redeem_skipped_when_exchange_already_flat():
    strat = ArbStrategy(_cfg(starting_cash="100"))
    ops = FakePositionOps()
    strat.bind_position_ops(ops)
    m = _market()
    key = m.key()
    strat.state.token_map[key] = {"Up": m.up_token, "Down": m.down_token, "condition_id": m.condition_id}
    strat.ledger.buy(key, "Up", d("6"), d("0.40"), d("0.01"))
    strat.reconcile_with_exchange(
        {m.up_token: 0, m.down_token: 0}, exchange_cash=95.0, now_ts=10_000,
        resolutions={key: ("1", "0")},
    )
    # reconcile may already apply_resolution when winner + both flat
    # Reset to only test settle_market skip path:
    strat2 = ArbStrategy(_cfg(starting_cash="100"))
    strat2.bind_position_ops(ops)
    strat2.state.token_map[key] = {"Up": m.up_token, "Down": m.down_token, "condition_id": m.condition_id}
    strat2.ledger.buy(key, "Up", d("6"), d("0.40"), d("0.01"))
    strat2._have_exchange_snapshot = True
    strat2._exchange_sizes = {m.up_token: d("0"), m.down_token: d("0")}
    m.outcome_prices = ["1", "0"]
    before_calls = len(ops.redeem_calls)
    events = strat2.settle_market(m)
    assert events
    assert strat2.ledger.n_redeems == 1
    assert len(ops.redeem_calls) == before_calls  # no chain redeem
