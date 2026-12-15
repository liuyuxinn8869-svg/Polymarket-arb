"""Tests for the five live-ledger fixes approved 2026-12-02."""
from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

from polymarket_arb_paper.books import Book
from polymarket_arb_paper.fees import d, taker_fee
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.simulator import max_tradeable_shares
from polymarket_arb_paper.timeutil import fmt, from_unix

from arb_strategy import ArbStrategy, PendingLeg
from execution import OrderIntent, Side, interpret_execution, official_amounts_usable, resolve_fill_amounts
import main as main_mod
from user_ws import LiveFillTracker


def _cfg(**kwargs):
    base = dict(
        dry_run=False,
        starting_cash=202.75,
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
        asset="sol",
        slug="sol-updown-5m-test",
        title="Solana Up or Down test",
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


def _first_fill(strat: ArbStrategy, key: str, side: str, other: str, shares, price, fee="0"):
    token = "up-token" if side == "Up" else "down-token"
    intent = OrderIntent(token_id=token, side=Side.BUY, price=float(price), size=float(shares), kind="first_leg")
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token"}
    strat.on_filled(
        {"kind": "first_leg", "market_key": key, "filled_side": side,
         "other_side": other, "shares": str(shares), "price": str(price), "fee": str(fee)},
        intent,
    )



class _FakePositionOps:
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


def _assert_identity(ledger):
    inv = sum((p.up_cost + p.down_cost) for p in ledger.positions.values())
    assert ledger.cash + inv == ledger.starting_cash + ledger.realized_pnl


def _history_order_row(token_id, shares, making, price=0.63):
    return {
        "ts": "2026-12-03T00:13:00",
        "mode": "LIVE",
        "token_id": token_id,
        "side": "BUY",
        "price": price,
        "size": float(shares),
        "kind": "second_leg",
        "response": {
            "ok": True,
            "status": "matched",
            "making_amount": str(making),
            "taking_amount": str(shares),
            "filled_size": float(shares),
        },
    }


# ---------- 1. reconcile must not write off winners at 0 ----------

def test_reconcile_redeems_winner_instead_of_write_off_zero():
    """18:50-style leftover: exchange already paid ~$1/share, official Up won."""
    strat = ArbStrategy(_cfg())
    key = "sol-5m:1796204400"
    shares = d("6.5714")
    cost_fee = d("0.013245")
    _first_fill(strat, key, "Up", "Down", shares, "0.28", fee=cost_fee)
    cash_before = strat.ledger.cash
    realized_before = strat.ledger.realized_pnl
    # Skip grace so the snapshot is applied.
    strat._recent_fill_ts[key] = 0
    msgs = strat.reconcile_with_exchange(
        token_sizes={"up-token": 0, "down-token": 0},
        exchange_cash=200.80,
        now_ts=10_000,
        resolutions={key: ("1", "0")},
    )
    assert any("官方结算" in m or "兑付" in m for m in msgs)
    assert strat.ledger.positions.get(key) is None or strat.ledger.positions[key].is_flat()
    assert strat.ledger.n_redeems == 1
    assert strat.ledger.cash == cash_before + shares
    # Redeeming a winner at $1 must improve realized PnL, not charge the cost as a total loss.
    assert strat.ledger.realized_pnl > realized_before
    # Exchange cash is reported, never copied onto the ledger.
    assert any("不对账本现金做覆盖" in m for m in msgs)
    assert strat.ledger.cash != d("200.80")


def test_reconcile_without_official_prices_does_not_write_off():
    strat = ArbStrategy(_cfg())
    key = "sol-5m:1796204700"
    shares = d("5.9514")
    _first_fill(strat, key, "Down", "Up", shares, "0.37", fee="0")
    cash_before = strat.ledger.cash
    realized_before = strat.ledger.realized_pnl
    strat._recent_fill_ts[key] = 0
    msgs = strat.reconcile_with_exchange(
        {"up-token": 0, "down-token": 0},
        exchange_cash=200.80,
        now_ts=10_000,
        resolutions=None,
    )
    assert any("暂不核销" in m for m in msgs)
    pos = strat.ledger.positions[key]
    assert pos.down == shares
    assert strat.ledger.n_redeems == 0
    assert strat.ledger.cash == cash_before
    assert strat.ledger.realized_pnl == realized_before


def test_reconcile_paired_disappearance_is_a_merge():
    strat = ArbStrategy(_cfg())
    key = "sol-5m:pair"
    # Hold both legs, as the 17:41 fill did before a shadow merge.
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token"}
    first = OrderIntent(token_id="up-token", side=Side.BUY, price=0.28, size=6.571429, kind="first_leg")
    # Bypass immediate merge by buying directly, then both sides exist.
    strat.ledger.buy(key, "Up", d("6.571429"), d("0.28"), d("0"))
    strat.ledger.buy(key, "Down", d("6.563379"), d("0.59"), d("0"))
    # Temporarily prevent merge_paired from running by not calling on_filled.
    cash_before = strat.ledger.cash
    strat._recent_fill_ts[key] = 0
    assert strat.ledger.n_merges == 0
    msgs = strat.reconcile_with_exchange(
        {"up-token": 0, "down-token": 0},
        now_ts=10_000,
    )
    assert any("配对合并" in m for m in msgs)
    assert strat.ledger.n_merges == 1
    # Paired 6.563379 credited; leftover dust Up remains.
    leftover = strat.ledger.positions.get(key)
    if leftover:
        assert leftover.down == 0
        assert leftover.up > 0
        assert leftover.up < d("0.02")
    assert strat.ledger.cash == cash_before + d("6.563379")


def test_settle_market_retries_when_prices_are_not_one_zero():
    strat = ArbStrategy(_cfg())
    ops = _FakePositionOps()
    strat.bind_position_ops(ops)
    m = _market()
    key = m.key()
    strat.state.token_map[key] = {"Up": m.up_token, "Down": m.down_token, "condition_id": m.condition_id}
    _first_fill(strat, key, "Up", "Down", "6", "0.40")
    m.outcome_prices = ["0.8", "0.2"]
    events = strat.settle_market(m)
    assert events == []
    assert key in strat.ledger.positions
    assert key in strat.state.pending
    m.outcome_prices = ["1", "0"]
    events = strat.settle_market(m)
    assert events
    assert any(ev.get("action") == "redeem" for ev in events)
    assert strat.ledger.n_redeems == 1
    assert len(ops.redeem_calls) == 1


def test_settle_grace_is_at_least_two_minutes():
    assert main_mod.SETTLE_GRACE_SEC >= 120


# ---------- 2. unwind books the actual FAK average ----------

def test_unwind_books_actual_taking_over_quoted_bid():
    """20:25-style: quoted bid 0.37, actual taking 1.6042 for 6.17 shares (~0.26)."""
    strat = ArbStrategy(_cfg(starting_cash=100))
    key = "btc-15m:test"
    shares = d("6.178572")
    _first_fill(strat, key, "Down", "Up", shares, "0.28", fee="0")
    cash_after_buy = strat.ledger.cash
    intent = OrderIntent(token_id="down-token", side=Side.SELL, price=0.37, size=6.178572, kind="unwind")
    strat.on_filled(
        {"kind": "unwind", "market_key": key, "filled_side": "Down",
         "shares": "6.178572", "bid": "0.37", "fee": "0"},
        intent,
        filled_size=6.17,
        taking_amount=1.6042,
        making_amount=6.17,
    )
    # Cash must rise by the actual USDC received, not 6.17 * 0.37.
    assert strat.ledger.cash == cash_after_buy + d("1.6042")
    quoted = cash_after_buy + d("6.17") * d("0.37")
    assert strat.ledger.cash < quoted


def test_interpret_execution_exposes_sell_taking_and_making():
    intent = OrderIntent(token_id="down-token", side=Side.SELL, price=0.37, size=6.178572, kind="unwind")
    result = interpret_execution(
        {"status": "matched", "taking_amount": "1.6042", "making_amount": "6.17", "ok": True},
        intent,
    )
    assert result.filled is True
    assert result.filled_size == 6.17
    assert result.taking_amount == 1.6042
    assert result.making_amount == 6.17


def test_unwind_falls_back_to_quoted_bid_without_actuals():
    strat = ArbStrategy(_cfg(starting_cash=100))
    key = "eth-5m:test"
    shares = d("6")
    _first_fill(strat, key, "Up", "Down", shares, "0.50", fee="0")
    cash_after_buy = strat.ledger.cash
    intent = OrderIntent(token_id="up-token", side=Side.SELL, price=0.49, size=6, kind="unwind")
    strat.on_filled(
        {"kind": "unwind", "market_key": key, "filled_side": "Up",
         "shares": "6", "bid": "0.49", "fee": "0"},
        intent,
        filled_size=6,
    )
    assert strat.ledger.cash == cash_after_buy + d("6") * d("0.49")


# ---------- 3. live second-leg fill still merges (already wired; pin it) ----------

def test_live_second_leg_still_merges_immediately():
    strat = ArbStrategy(_cfg(dry_run=False, starting_cash=100))
    strat.bind_position_ops(_FakePositionOps())
    key = "eth-15m:1"
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token", "condition_id": "0xeth"}
    first = OrderIntent(token_id="down-token", side=Side.BUY, price=0.40, size=10, kind="first_leg")
    strat.on_filled({"kind": "first_leg", "market_key": key, "filled_side": "Down",
                     "other_side": "Up", "shares": "10", "price": "0.40", "fee": "0.02"}, first)
    second = OrderIntent(token_id="up-token", side=Side.BUY, price=0.55, size=10, kind="second_leg")
    strat.on_filled({"kind": "second_leg", "market_key": key, "other_side": "Up",
                     "shares": "10", "price": "0.55", "fee": "0.03"}, second)
    assert strat.ledger.n_merges == 1
    assert strat.ledger.positions == {}
    assert strat.ledger.cash - strat.ledger.starting_cash == d("0.450000")


# ---------- 4. balance reject must not drop pending or allow a stacked first leg ----------

def test_balance_reject_keeps_pending_and_blocks_another_first_leg():
    cfg = _cfg(starting_cash=100, size_fraction=1.0)
    strat = ArbStrategy(cfg)
    strat.reconcile_with_exchange({}, exchange_cash=100.0, now_ts=1)
    m = _market()
    up = _book("up-token", asks=[("0.36", "10000")], bids=[("0.35", "10000")], hash_="u1")
    down = _book("down-token", asks=[("0.37", "10000")], bids=[("0.41", "10000")], hash_="d1")
    strat.seed_book_history(m, up, down, 100)
    intents = strat.on_books(m, up, down, now_ts=100)
    assert len(intents) == 1
    intent, info = intents[0]
    assert info["kind"] == "first_leg"
    strat.on_filled(info, intent, filled_size=float(intent.size))
    assert m.key() in strat.state.pending
    held = strat.ledger.positions[m.key()].down or strat.ledger.positions[m.key()].up

    unwind = OrderIntent(token_id=intent.token_id, side=Side.SELL, price=0.41, size=float(held), kind="unwind")
    strat.on_rejected(
        {"kind": "unwind", "market_key": m.key(), "filled_side": info["filled_side"], "shares": str(held)},
        unwind,
        reason="not enough balance / allowance: the balance is not enough -> balance: 0, order amount: 5940000",
    )
    assert m.key() in strat.state.pending
    assert strat.has_open_first_leg_risk(m.key()) is True

    # A new book tick must not open another first leg on this market.
    up2 = _book("up-token", asks=[("0.36", "10000")], bids=[("0.35", "10000")], hash_="u2")
    down2 = _book("down-token", asks=[("0.36", "10000")], bids=[("0.41", "10000")], hash_="d2")
    again = strat.on_books(m, up2, down2, now_ts=102)
    assert all(info2.get("kind") != "first_leg" for _, info2 in again)


# ---------- 5. sizing must make both legs clear the $1 notional ----------

def test_sizing_raises_or_skips_when_cheap_leg_would_miss_dollar():
    """20:22-style: Down @ 0.16 with 5.98 shares is $0.9568 and would be rejected."""
    m = _market()
    up = _book("up-token", asks=[("0.77", "50")], bids=[("0.76", "50")])
    down = _book("down-token", asks=[("0.16", "50")], bids=[("0.15", "50")])
    # Plenty of cash, so the sizer should lift shares to at least 1/0.16 = 6.25.
    shares, reason = max_tradeable_shares(up, down, m, d("100"), budget=d("100"), cost_mode="both_legs")
    assert shares >= d("6.25")
    assert shares * d("0.16") >= d("1")
    assert shares * d("0.77") >= d("1")
    assert reason.startswith("ok_")

    # Tight displayed size: cannot reach 6.25, so skip instead of emitting 5.98.
    down_small = _book("down-token", asks=[("0.16", "5.98")], bids=[("0.15", "5.98")])
    up_small = _book("up-token", asks=[("0.77", "5.98")], bids=[("0.76", "5.98")])
    shares, reason = max_tradeable_shares(
        up_small, down_small, m, d("100"), budget=d("100"), cost_mode="both_legs",
    )
    assert shares == 0
    assert reason == "both_legs_cannot_meet_min_buy_notional"



def test_live_mode_keeps_existing_root_state_files(tmp_path: Path):
    """A live restart must reopen the root ledger, not an empty data/live book."""
    from run_paths import state_paths

    (tmp_path / "arb_state.json").write_text('{"ledger": {"cash": "188.016568"}}\n', encoding="utf-8")
    (tmp_path / "orders.jsonl").write_text("{}" + "\n", encoding="utf-8")
    (tmp_path / "risk_state.json").write_text("{}\n", encoding="utf-8")

    live = state_paths(False, tmp_path)
    assert live.arb_state == tmp_path / "arb_state.json"
    assert live.orders == tmp_path / "orders.jsonl"
    assert live.risk_state == tmp_path / "risk_state.json"
    assert live.bot_log == tmp_path / "bot.log"
    assert live.data_dir == tmp_path
    assert not (tmp_path / "data" / "live").exists()

    # Dry-run still stays isolated even when root live files exist.
    dry = state_paths(True, tmp_path)
    assert dry.arb_state == tmp_path / "data" / "dry_run" / "arb_state.json"
    assert dry.data_dir == tmp_path / "data" / "dry_run"


# ---------- 6. restart recovery, ambiguous fills, cash debit basis ----------

def test_settle_does_not_mint_winner_from_historical_orders(tmp_path: Path):
    """Historical orders.jsonl must not invent a complementary $1 winner."""
    strat = ArbStrategy(_cfg(starting_cash="197.76"), state_path=str(tmp_path / "arb_state.json"))
    m = _market(asset="btc", tf="15m", start_unix=1796227200, up_token="up-token", down_token="down-token")
    key = m.key()
    down_shares = d("6.23070")
    up_shares = d("6.405796")
    strat.ledger.buy(key, "Down", down_shares, d("0.26"), d("0"))
    cash_before = strat.ledger.cash
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token"}
    rec = {
        "ts": "2026-12-03T00:13:00",
        "mode": "LIVE",
        "token_id": "up-token",
        "side": "BUY",
        "price": 0.63,
        "size": float(up_shares),
        "kind": "second_leg",
        "response": {
            "ok": True,
            "status": "matched",
            "making_amount": "4.419999",
            "taking_amount": str(up_shares),
            "filled_size": float(up_shares),
        },
    }
    (tmp_path / "orders.jsonl").write_text(json.dumps(rec) + "\n", encoding="utf-8")
    m.outcome_prices = ["1", "0"]
    events = strat.settle_market(m)
    # No official snapshot yet, and the book only holds the loser: delay expire.
    assert events == []
    assert strat.ledger.cash == cash_before
    assert strat.ledger.positions[key].down == down_shares
    assert strat.ledger.n_redeems == 0
    _assert_identity(strat.ledger)



def test_redeem_fail_still_writes_off_losers_without_crediting_winners():
    """Missing Relayer/Builder key must not block loser write-off or invent winner cash."""
    strat = ArbStrategy(_cfg(dry_run=False))
    m = _market()
    key = m.key()
    strat.state.token_map[key] = {
        "Up": m.up_token, "Down": m.down_token, "condition_id": m.condition_id,
    }
    strat._have_exchange_snapshot = True
    # Official still holds the dust winner — redeem is required before crediting it.
    strat._exchange_sizes = {str(m.up_token): d("5"), str(m.down_token): d("0.01")}
    strat.ledger.buy(key, "Up", d("5"), d("0.40"), d("0"))   # loser if Down wins
    strat.ledger.buy(key, "Down", d("0.01"), d("0.50"), d("0"))  # dust winner
    cash_before = strat.ledger.cash

    class _FailRedeem:
        def redeem_positions(self, **kwargs):
            return {"ok": False, "error": "Builder API Key required"}

    strat.bind_position_ops(_FailRedeem())
    m.outcome_prices = ["0", "1"]  # Down wins
    events = strat.settle_market(m)
    assert any(ev.get("action") == "expire_losing_zero" for ev in events)
    assert strat.ledger.cash == cash_before  # no invented winner credit
    pos = strat.ledger.positions.get(key)
    assert pos is not None
    assert pos.up == 0 or pos.up == d("0")
    assert pos.down == d("0.01")
    _assert_identity(strat.ledger)


def test_settle_true_loser_still_expires_at_zero():
    strat = ArbStrategy(_cfg())
    m = _market()
    key = m.key()
    shares = d("6.900400")
    strat.ledger.buy(key, "Up", shares, d("0.73"), d("0"))
    cash_before = strat.ledger.cash
    realized_before = strat.ledger.realized_pnl
    strat._have_exchange_snapshot = True
    m.outcome_prices = ["0", "1"]
    events = strat.settle_market(m)
    assert any(ev.get("action") == "expire_losing_zero" for ev in events)
    assert strat.ledger.cash == cash_before
    assert strat.ledger.realized_pnl < realized_before
    assert strat.ledger.positions.get(key) is None or strat.ledger.positions[key].is_flat()


def test_settle_delays_expire_when_no_exchange_snapshot():
    strat = ArbStrategy(_cfg())
    m = _market()
    key = m.key()
    shares = d("6.23070")
    strat.ledger.buy(key, "Down", shares, d("0.26"), d("0"))
    cash_before = strat.ledger.cash
    m.outcome_prices = ["1", "0"]
    events = strat.settle_market(m)
    assert events == []
    assert strat.ledger.positions[key].down == shares
    assert strat.ledger.cash == cash_before
    assert strat._have_exchange_snapshot is False


def test_interpret_nested_matched_is_a_fill():
    intent = OrderIntent(token_id="down-token", side=Side.SELL, price=0.46, size=5.88, kind="unwind")
    result = interpret_execution(
        {
            "ok": True,
            "data": {
                "status": "matched",
                "making_amount": "5.88",
                "taking_amount": "2.646",
                "filled_size": 5.88,
            },
        },
        intent,
    )
    assert result.filled is True
    assert result.filled_size == 5.88
    assert result.taking_amount == 2.646
    assert result.making_amount == 5.88


def test_interpret_no_orders_found_is_not_a_fill():
    intent = OrderIntent(token_id="down-token", side=Side.SELL, price=0.46, size=5.88, kind="unwind", fak=True)
    result = interpret_execution(
        {"ok": False, "status": "unmatched", "message": "no orders found to match with FAK order"},
        intent,
    )
    assert result.filled is False
    assert result.filled_size == 0.0
    assert "no orders found to match" in result.reason


def test_interpret_live_size_zero_is_not_a_fill():
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.66, size=5.9, kind="first_leg")
    result = interpret_execution(
        {"ok": True, "status": "live", "filled_size": 0, "making_amount": 0, "taking_amount": 0},
        intent,
    )
    assert result.filled is False
    assert result.filled_size == 0.0
    assert "status=live" in result.reason


def test_buy_debits_making_amount_not_quote():
    """03:46-style: quote 0.35 * 6.09 booked 2.1315, exchange deducted making 1.7052."""
    strat = ArbStrategy(_cfg(starting_cash="100"))
    key = "eth-5m:test-making"
    intent = OrderIntent(token_id="down-token", side=Side.BUY, price=0.35, size=6.09, kind="first_leg")
    cash_before = strat.ledger.cash
    strat.on_filled(
        {"kind": "first_leg", "market_key": key, "filled_side": "Down",
         "other_side": "Up", "shares": "6.09", "price": "0.35", "fee": "0"},
        intent,
        filled_size=6.09,
        taking_amount=6.09,
        making_amount=1.7052,
    )
    assert strat.ledger.cash == cash_before - d("1.7052")
    pos = strat.ledger.positions[key]
    assert pos.down == d("6.09")
    assert pos.down_cost == d("1.7052")


def test_buy_without_making_keeps_quote_and_fee():
    strat = ArbStrategy(_cfg(starting_cash="100"))
    key = "eth-5m:test-quote"
    intent = OrderIntent(token_id="down-token", side=Side.BUY, price=0.66, size=5.9, kind="first_leg")
    cash_before = strat.ledger.cash
    fee = d("0.01324")
    strat.on_filled(
        {"kind": "first_leg", "market_key": key, "filled_side": "Down",
         "other_side": "Up", "shares": "5.9", "price": "0.66", "fee": str(fee)},
        intent,
        filled_size=5.9,
    )
    assert strat.ledger.cash == cash_before - (d("0.66") * d("5.9") + fee)


# ---------- 7. official-holdings recovery and official cash amounts ----------

def test_flat_book_does_not_regrant_settled_history(tmp_path: Path):
    """Flat book whose cash already reflects settled history must not $1-redeem again."""
    strat = ArbStrategy(_cfg(starting_cash="197.76"), state_path=str(tmp_path / "arb_state.json"))
    m = _market(asset="btc", tf="15m", start_unix=1796227200, up_token="up-token", down_token="down-token")
    key = m.key()
    up_shares = d("6.405796")
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token"}
    # Cash already includes the prior settlement / manual credit.
    (tmp_path / "orders.jsonl").write_text(
        json.dumps(_history_order_row("up-token", up_shares, "4.419999")) + "\n",
        encoding="utf-8",
    )
    cash_before = strat.ledger.cash
    realized_before = strat.ledger.realized_pnl
    assert strat.recover_unbooked_inventory(orders_path=tmp_path / "orders.jsonl") == []
    assert strat.ledger.cash == cash_before
    assert strat.ledger.positions.get(key) is None or strat.ledger.positions[key].is_flat()

    strat._recent_fill_ts[key] = 0
    msgs = strat.reconcile_with_exchange(
        token_sizes={"up-token": 0, "down-token": 5.12},
        exchange_cash=196.531913,
        now_ts=10_000,
        resolutions={key: ("1", "0")},
        token_prices={"up-token": 0, "down-token": 0},
        token_values={"up-token": 0, "down-token": 0},
    )
    m.outcome_prices = ["1", "0"]
    events = strat.settle_market(m)
    assert events == []
    assert strat.ledger.n_redeems == 0
    assert strat.ledger.cash == cash_before
    assert strat.ledger.realized_pnl == realized_before
    assert strat.ledger.positions.get(key) is None or strat.ledger.positions[key].is_flat()
    assert all("补入" not in m for m in msgs)
    _assert_identity(strat.ledger)


def test_official_winner_shares_granted_then_redeemed_once():
    """Official current winner shares the book is missing are granted, then redeemed once."""
    strat = ArbStrategy(_cfg(starting_cash="197.76"))
    ops = _FakePositionOps()
    strat.bind_position_ops(ops)
    key = "btc-15m:official-winner"
    down_shares = d("6.23070")
    up_shares = d("6.405796")
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token", "condition_id": "0xwin"}
    strat.ledger.buy(key, "Down", down_shares, d("0.26"), d("0"))
    cash_after_buy = strat.ledger.cash
    strat._recent_fill_ts[key] = 0
    msgs = strat.reconcile_with_exchange(
        token_sizes={"up-token": float(up_shares), "down-token": 0},
        now_ts=10_000,
        resolutions={key: ("1", "0")},
        token_prices={"up-token": 1, "down-token": 0},
        token_values={"up-token": float(up_shares), "down-token": 0},
    )
    assert any("补入" in m and "Up" in m for m in msgs)
    pos = strat.ledger.positions[key]
    assert pos.up == up_shares
    # Official still holds the winner, so this is not a $1 redeem yet.
    assert strat.ledger.cash == cash_after_buy
    assert strat.ledger.n_redeems == 0
    _assert_identity(strat.ledger)

    m = _market(asset="btc", tf="15m", start_unix=1, up_token="up-token", down_token="down-token")
    # Force the same key the strategy is using.
    m_key = key
    # settle_market uses market.key(); build a market whose key matches.
    class _M:
        def key(self):
            return m_key
        outcome_prices = ["1", "0"]
        up_token = "up-token"
        down_token = "down-token"
        condition_id = "0xwin"
    events = strat.settle_market(_M())
    assert any(ev.get("action") == "redeem" for ev in events)
    assert strat.ledger.cash == cash_after_buy + up_shares
    assert strat.ledger.positions.get(key) is None or strat.ledger.positions[key].is_flat()
    assert key in strat.settled_keys
    _assert_identity(strat.ledger)

    # Official may still list the winner until the chain redeem; do not credit again.
    cash_after_redeem = strat.ledger.cash
    strat.reconcile_with_exchange(
        token_sizes={"up-token": float(up_shares), "down-token": 0},
        now_ts=20_000,
        resolutions={key: ("1", "0")},
        token_prices={"up-token": 1, "down-token": 0},
        token_values={"up-token": float(up_shares), "down-token": 0},
    )
    assert strat.ledger.cash == cash_after_redeem
    assert strat.ledger.n_redeems == 1
    assert strat.ledger.positions.get(key) is None or strat.ledger.positions[key].is_flat()
    _assert_identity(strat.ledger)


def test_official_loser_at_zero_expires_only_after_snapshot():
    """Pure official losers at 0 expire at credit 0 after a snapshot, not before."""
    strat = ArbStrategy(_cfg())
    m = _market()
    key = m.key()
    shares = d("6.900400")
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token"}
    strat.ledger.buy(key, "Up", shares, d("0.73"), d("0"))
    cash_before = strat.ledger.cash
    realized_before = strat.ledger.realized_pnl
    m.outcome_prices = ["0", "1"]
    assert strat.settle_market(m) == []
    assert strat.ledger.positions[key].up == shares
    assert strat.ledger.cash == cash_before

    strat._recent_fill_ts[key] = 0
    strat.reconcile_with_exchange(
        token_sizes={"up-token": float(shares), "down-token": 0},
        now_ts=10_000,
        resolutions={key: ("0", "1")},
        token_prices={"up-token": 0, "down-token": 1},
        token_values={"up-token": 0, "down-token": 0},
    )
    events = strat.settle_market(m)
    assert any(ev.get("action") == "expire_losing_zero" for ev in events)
    assert all(ev.get("credit") == "0" for ev in events if ev.get("action") == "expire_losing_zero")
    assert strat.ledger.cash == cash_before
    assert strat.ledger.realized_pnl < realized_before
    assert strat.ledger.positions.get(key) is None or strat.ledger.positions[key].is_flat()
    _assert_identity(strat.ledger)


def test_user_channel_size_matched_uses_later_official_making():
    """User-channel size_matched plus a later official making books the making, not quote+fee."""
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.66, size=7.473847, kind="first_leg")
    ack = interpret_execution(
        {"ok": True, "status": "live", "filled_size": 0, "making_amount": 0, "taking_amount": 0},
        intent,
    )
    assert ack.filled is False
    assert ack.filled_size == 0.0

    info = {
        "kind": "first_leg",
        "market_key": "eth-5m:official-making",
        "filled_side": "Up",
        "other_side": "Down",
        "shares": "7.473847",
        "price": "0.66",
        "fee": "0.128826",
    }
    tracker = LiveFillTracker()
    tracker.register("ord-live", intent, info)
    deltas = tracker.apply_message(
        {
            "event_type": "order",
            "id": "ord-live",
            "type": "UPDATE",
            "status": "LIVE",
            "size_matched": "7.473847",
        }
    )
    assert len(deltas) == 1
    assert deltas[0].incremental_size == 7.473847
    assert official_amounts_usable(intent, deltas[0].making_amount, deltas[0].taking_amount) is False

    official_making = 4.805021
    making, taking = resolve_fill_amounts(
        intent,
        deltas[0].making_amount,
        deltas[0].taking_amount,
        lookup=lambda oid, _intent: {
            "making_amount": official_making,
            "taking_amount": 7.473847,
            "size_matched": 7.473847,
        },
        order_id="ord-live",
    )
    assert making == official_making
    assert taking == 7.473847

    strat = ArbStrategy(_cfg(starting_cash="100"))
    cash_before = strat.ledger.cash
    strat.on_filled(
        info, intent, filled_size=deltas[0].incremental_size,
        taking_amount=taking, making_amount=making,
    )
    assert strat.ledger.cash == cash_before - d(str(official_making))
    quoted_plus_fee = d("0.66") * d("7.473847") + d("0.128826")
    assert strat.ledger.cash != cash_before - quoted_plus_fee
    pos = strat.ledger.positions["eth-5m:official-making"]
    assert pos.up == d("7.473847")
    assert pos.up_cost == d(str(official_making))
    _assert_identity(strat.ledger)


def test_ledger_identity_holds_after_grant_redeem_and_official_buy():
    strat = ArbStrategy(_cfg(starting_cash="197.76"))
    key = "eth-5m:identity"
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token"}
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=6, kind="first_leg")
    strat.on_filled(
        {"kind": "first_leg", "market_key": key, "filled_side": "Up",
         "other_side": "Down", "shares": "6", "price": "0.40", "fee": "0.02"},
        intent,
        filled_size=6,
        taking_amount=6,
        making_amount=2.37,
    )
    _assert_identity(strat.ledger)
    strat.ledger.grant_shares(key, "Down", d("6"))
    _assert_identity(strat.ledger)
    strat.ledger.merge(key, d("6"))
    _assert_identity(strat.ledger)
    assert strat.ledger.positions.get(key) is None or strat.ledger.positions[key].is_flat()
    assert strat.ledger.cash + d("0") == strat.ledger.starting_cash + strat.ledger.realized_pnl


# ---------- 8. merge-lag re-grant, FAK entry, adoption, making, pagination ----------

def test_shadow_merge_lag_does_not_regrant_and_remerge(tmp_path: Path):
    """After a successful live merge, official leftover legs must not be granted again."""
    strat = ArbStrategy(_cfg(starting_cash="100"), state_path=str(tmp_path / "arb_state.json"))
    strat.bind_position_ops(_FakePositionOps())
    key = "eth-5m:merge-lag"
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token", "condition_id": "0xlag"}
    first = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=6, kind="first_leg", fak=True)
    strat.on_filled(
        {"kind": "first_leg", "market_key": key, "filled_side": "Up",
         "other_side": "Down", "shares": "6", "price": "0.40", "fee": "0"},
        first, filled_size=6, taking_amount=6, making_amount=2.40,
    )
    second = OrderIntent(token_id="down-token", side=Side.BUY, price=0.55, size=6, kind="second_leg", fak=True)
    strat.on_filled(
        {"kind": "second_leg", "market_key": key, "other_side": "Down",
         "shares": "6", "price": "0.55", "fee": "0"},
        second, filled_size=6, taking_amount=6, making_amount=3.30,
    )
    assert strat.ledger.n_merges == 1
    assert strat.ledger.positions.get(key) is None or strat.ledger.positions[key].is_flat()
    cash_after_merge = strat.ledger.cash
    assert strat._shadow_merged[key] == d("6")

    # Official still holds both legs after the 60s grace; this is the morning lag path.
    strat._recent_fill_ts[key] = 0
    msgs = strat.reconcile_with_exchange(
        token_sizes={"up-token": 6, "down-token": 6},
        now_ts=10_000,
        token_prices={"up-token": 0.40, "down-token": 0.55},
        token_values={"up-token": 2.40, "down-token": 3.30},
    )
    assert all("补入" not in m for m in msgs)
    assert strat.ledger.n_merges == 1
    assert strat.ledger.cash == cash_after_merge
    assert strat.ledger.positions.get(key) is None or strat.ledger.positions[key].is_flat()
    _assert_identity(strat.ledger)

    # Restart must keep the lag credit; otherwise the next snapshot would re-grant.
    strat.save_state()
    loaded = ArbStrategy.load(_cfg(starting_cash="100"), path=str(tmp_path / "arb_state.json"))
    assert loaded._shadow_merged[key] == d("6")
    loaded._recent_fill_ts[key] = 0
    loaded.reconcile_with_exchange(
        token_sizes={"up-token": 6, "down-token": 6},
        now_ts=20_000,
        token_prices={"up-token": 0.40, "down-token": 0.55},
        token_values={"up-token": 2.40, "down-token": 3.30},
    )
    assert loaded.ledger.n_merges == 1
    assert loaded.ledger.cash == cash_after_merge
    assert loaded.ledger.positions.get(key) is None or loaded.ledger.positions[key].is_flat()

    # Once official retires the pair, a genuine later unbooked one-sided fill
    # can still be granted when official cost is known, and cash is debited.
    loaded.reconcile_with_exchange(
        token_sizes={"up-token": 0, "down-token": 0},
        now_ts=30_000,
    )
    assert loaded._shadow_merged.get(key, d("0")) == d("0")
    loaded._recent_fill_ts[key] = 0
    cash_before_later = loaded.ledger.cash
    later = loaded.reconcile_with_exchange(
        token_sizes={"up-token": 5, "down-token": 0},
        now_ts=40_000,
        token_prices={"up-token": 0.40, "down-token": 0},
        token_values={"up-token": 2.0, "down-token": 0},
        official_costs={"up-token": d("2.0")},
    )
    assert any("补入" in m and "Up" in m for m in later)
    assert loaded.ledger.positions[key].up == d("5")
    assert loaded.ledger.cash == cash_before_later - d("2.0")
    assert loaded.ledger.positions[key].up_cost == d("2.0")
    _assert_identity(loaded.ledger)


def test_genuine_unbooked_pair_is_still_granted_without_shadow_merge():
    """Live unbooked legs are granted only with official cost, and cash is debited."""
    strat = ArbStrategy(_cfg(starting_cash="100"))
    strat.bind_position_ops(_FakePositionOps())
    key = "eth-5m:real-missing"
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token", "condition_id": "0xreal"}
    cash_before = strat.ledger.cash
    msgs = strat.reconcile_with_exchange(
        token_sizes={"up-token": 6, "down-token": 6},
        now_ts=10_000,
        token_prices={"up-token": 0.40, "down-token": 0.55},
        token_values={"up-token": 2.40, "down-token": 3.30},
        official_costs={"up-token": d("2.40"), "down-token": d("3.30")},
    )
    assert any("补入" in m and "Up" in m for m in msgs)
    assert any("补入" in m and "Down" in m for m in msgs)
    pos = strat.ledger.positions[key]
    assert pos.up == d("6") and pos.down == d("6")
    assert strat.ledger.cash == cash_before - d("2.40") - d("3.30")
    assert pos.up_cost == d("2.40") and pos.down_cost == d("3.30")
    _assert_identity(strat.ledger)
    # recover itself does not merge; the evaluate loop would, and then records lag.
    events = strat.merge_paired_inventory(key)
    assert events and strat.ledger.n_merges == 1
    assert strat._shadow_merged[key] == d("6")
    _assert_identity(strat.ledger)


def test_user_ws_does_not_double_count_cumulative_making():
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=10, kind="first_leg", fak=True)
    info = {
        "kind": "first_leg", "market_key": "eth-5m:making-inc",
        "filled_side": "Up", "other_side": "Down",
        "shares": "10", "price": "0.40", "fee": "0.02",
    }
    tracker = LiveFillTracker()
    # Place path already booked the first 4 shares and their official making.
    tracker.register("ord-partial", intent, info, booked_size=4.0, booked_making=1.60, booked_taking=4.0)
    deltas = tracker.apply_message(
        {
            "event_type": "order",
            "id": "ord-partial",
            "type": "UPDATE",
            "status": "LIVE",
            "size_matched": "10",
            "making_amount": "4.10",
            "taking_amount": "10",
        }
    )
    assert len(deltas) == 1
    assert abs(deltas[0].incremental_size - 6.0) < 1e-12
    assert abs((deltas[0].making_amount or 0) - 2.50) < 1e-12
    assert abs((deltas[0].taking_amount or 0) - 6.0) < 1e-12
    # Observing cumulative amounts must not advance the ledger-booked base.
    # booked_making moves only after the strategy books the fill.
    assert abs(tracker.orders["ord-partial"].booked_making - 1.60) < 1e-12
    assert abs(tracker.orders["ord-partial"].observed_making - 4.10) < 1e-12

    strat = ArbStrategy(_cfg(starting_cash="100"))
    cash = strat.ledger.cash
    strat.on_filled(info, intent, filled_size=4.0, taking_amount=4.0, making_amount=1.60)
    strat.on_filled(
        info, intent, filled_size=deltas[0].incremental_size,
        taking_amount=deltas[0].taking_amount, making_amount=deltas[0].making_amount,
    )
    assert strat.ledger.cash == cash - d("4.10")
    assert strat.ledger.positions["eth-5m:making-inc"].up == d("10")
    _assert_identity(strat.ledger)


def test_user_ws_books_official_overfill_beyond_planned_size():
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.52, size=6.41, kind="first_leg", fak=True)
    info = {
        "kind": "first_leg", "market_key": "eth-5m:overfill-ws",
        "filled_side": "Up", "other_side": "Down",
        "shares": "6.41", "price": "0.52", "fee": "0.02",
    }
    tracker = LiveFillTracker()
    tracker.register("ord-over", intent, info)
    deltas = tracker.apply_message(
        {
            "event_type": "order",
            "id": "ord-over",
            "type": "UPDATE",
            "status": "MATCHED",
            "size_matched": "6.7776",
            "taking_amount": "6.7776",
            "making_amount": "3.30",
        }
    )
    assert len(deltas) == 1
    assert abs(deltas[0].incremental_size - 6.7776) < 1e-12
    assert abs(deltas[0].cumulative_size - 6.7776) < 1e-12
    assert deltas[0].terminal is True
    strat = ArbStrategy(_cfg(starting_cash="100"))
    strat.on_filled(
        info, intent, filled_size=deltas[0].incremental_size,
        taking_amount=deltas[0].taking_amount, making_amount=deltas[0].making_amount,
    )
    assert strat.ledger.positions["eth-5m:overfill-ws"].up == d("6.7776")
    assert strat.state.pending["eth-5m:overfill-ws"].shares == d("6.7776")
    _assert_identity(strat.ledger)


def test_lookup_making_is_not_added_twice_onto_booked_amount():
    """A later official cumulative lookup must debit only the increment."""
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=10, kind="first_leg")
    info = {
        "kind": "first_leg", "market_key": "eth-5m:lookup-inc",
        "filled_side": "Up", "other_side": "Down",
        "shares": "10", "price": "0.40", "fee": "0.02",
    }
    tracker = LiveFillTracker()
    tracker.register("ord-look", intent, info, booked_size=4.0, booked_making=1.60)
    deltas = tracker.apply_message(
        {
            "event_type": "order",
            "id": "ord-look",
            "type": "UPDATE",
            "status": "LIVE",
            "size_matched": "10",
        }
    )
    assert len(deltas) == 1
    assert official_amounts_usable(intent, deltas[0].making_amount, deltas[0].taking_amount) is False
    making, taking = resolve_fill_amounts(
        intent,
        deltas[0].making_amount,
        deltas[0].taking_amount,
        lookup=lambda oid, _intent: {"making_amount": 4.10, "taking_amount": 10, "size_matched": 10},
        order_id="ord-look",
        booked_making=tracker.orders["ord-look"].booked_making,
        booked_taking=tracker.orders["ord-look"].booked_taking,
    )
    assert abs(making - 2.50) < 1e-12
