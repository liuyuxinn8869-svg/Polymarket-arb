"""Ready-version live-desk rules: no stacked first legs, guard 120, overfill, balance wait."""
from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace

from polymarket_arb_paper.books import Book
from polymarket_arb_paper.fees import d, residual_after_fees
from polymarket_arb_paper.ledger import Position
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.timeutil import fmt, from_unix

from arb_strategy import ArbStrategy, PendingLeg
from execution import (
    LiveExecutor, OrderIntent, Side, interpret_execution,
    simulate_fak_fill, unwind_sell_hard_floor,
)


def _cfg(**kwargs):
    base = dict(
        dry_run=True,
        starting_cash=200,
        size_fraction=1.0,
        entry_guard_sec=120,
        max_pending_legs=1,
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


def _market(asset="eth", end_unix=10_000, **kwargs) -> Market:
    vals = dict(
        tf="5m", asset=asset, slug=f"{asset}-updown-5m-test",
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


def _opportunity(market: Market, hash_="open"):
    up = _book(market.up_token, asks=[("0.10", "10000")], bids=[("0.09", "10000")], hash_=hash_ + "-u")
    down = _book(market.down_token, asks=[("0.80", "10000")], bids=[("0.79", "10000")], hash_=hash_ + "-d")
    return up, down


def _intent(**kw):
    vals = dict(token_id="tok-up", side=Side.BUY, price=0.52, size=6.41, kind="first_leg",
                tick_size=0.01, lot_size=0.01, min_order_size=0.01)
    vals.update(kw)
    return OrderIntent(**vals)


def test_config_defaults_guard_120_and_example_pending_one():
    from pathlib import Path
    root = Path(__file__).resolve().parents[1]
    cfg_src = (root / "config.py").read_text(encoding="utf-8")
    example = (root / ".env.example").read_text(encoding="utf-8")
    assert 'os.getenv("ENTRY_GUARD_SEC", "120")' in cfg_src
    assert "ENTRY_GUARD_SEC=120" in example
    assert 'os.getenv("ENTRY_GUARD_SEC_5M", "180")' in cfg_src
    assert "ENTRY_GUARD_SEC_5M=180" in example
    assert 'os.getenv("FIRST_LEG_MAX_PRICE", "0.60")' in cfg_src
    assert "FIRST_LEG_MAX_PRICE=0.60" in example
    assert 'os.getenv("FIRST_LEG_THIN_RATIO", "1.5")' in cfg_src
    assert 'os.getenv("REVERSE_FIRST_LEG", "false")' in cfg_src
    assert "REVERSE_FIRST_LEG=false" in example
    assert 'os.getenv("SECOND_LEG_DEPTH_MULT", "1.5")' in cfg_src
    assert 'os.getenv("EDGE_PERSIST_SEC", "2.5")' in cfg_src
    assert 'os.getenv("EDGE_STABILITY_SEC", "5")' in cfg_src
    assert 'os.getenv("EDGE_STABILITY_MAX_MOVE", "0.01")' in cfg_src
    assert 'os.getenv("EDGE_SAMPLE_GAP_SEC", "8")' in cfg_src
    assert "EDGE_PERSIST_SEC=2.5" in example
    assert "EDGE_STABILITY_SEC=5" in example
    assert "EDGE_STABILITY_MAX_MOVE=0.01" in example
    assert "EDGE_SAMPLE_GAP_SEC=8" in example
    assert "MAX_PENDING_LEGS=1" in example
    assert 'os.getenv("MAX_PENDING_LEGS", "1")' in cfg_src


def test_entry_guard_120_blocks_90s_before_expiry_allows_earlier():
    # 15 分钟盘仍用 ENTRY_GUARD_SEC=120：剩余 90 秒不得开仓，剩余 130 秒可以。
    m = _market(end_unix=200, tf="15m", slug="eth-updown-15m-test")
    late = ArbStrategy(_cfg(entry_guard_sec=120))
    late_books = _opportunity(m, "late")
    late.seed_book_history(m, *late_books, 110)
    assert late.on_books(m, *late_books, now_ts=110) == []  # 90s left
    early = ArbStrategy(_cfg(entry_guard_sec=120))
    early_books = _opportunity(m, "early")
    early.seed_book_history(m, *early_books, 70)
    intents = early.on_books(m, *early_books, now_ts=70)  # 130s left
    assert len(intents) == 1 and intents[0][1]["kind"] == "first_leg"


def test_no_second_first_leg_when_pending():
    m = _market()
    strat = ArbStrategy(_cfg())
    p1 = _opportunity(m, "p1")
    strat.seed_book_history(m, *p1, 100)
    first = strat.on_books(m, *p1, now_ts=100)
    assert len(first) == 1 and first[0][1]["kind"] == "first_leg"
    strat.on_filled(first[0][1], first[0][0], filled_size=float(first[0][0].size))
    assert m.key() in strat.state.pending
    strat.state.last_hash[m.key()] = "stale"
    again = strat.on_books(m, *_opportunity(m, "p2"), now_ts=101)
    assert all(info["kind"] != "first_leg" for _, info in again)


def test_no_second_first_leg_when_unhedged_inventory_even_without_pending():
    m = _market()
    strat = ArbStrategy(_cfg(max_pending_legs=0))
    strat.ledger.buy(m.key(), "Up", d("6.9"), d("0.73"), d("0.02"))
    assert strat.has_open_first_leg_risk(m.key()) is True
    strat.state.last_hash[m.key()] = "stale"
    assert strat.on_books(m, *_opportunity(m, "inv"), now_ts=100) == []


def test_unhedged_cost_alone_blocks_new_first_leg():
    m = _market()
    strat = ArbStrategy(_cfg(max_pending_legs=0))
    strat.ledger.positions[m.key()] = Position(up=d("0"), down=d("0"), up_cost=d("5.05"), down_cost=d("0"))
    assert strat.has_unhedged_inventory(m.key()) is True
    assert strat.has_open_first_leg_risk(m.key()) is True
    strat.state.last_hash[m.key()] = "stale"
    assert strat.on_books(m, *_opportunity(m, "cost"), now_ts=100) == []


def test_max_pending_legs_one_blocks_another_market():
    eth = _market(asset="eth")
    btc = _market(asset="btc")
    strat = ArbStrategy(_cfg(max_pending_legs=1, starting_cash=400))
    e1 = _opportunity(eth, "e1")
    strat.seed_book_history(eth, *e1, 100)
    first = strat.on_books(eth, *e1, now_ts=100)
    assert first and first[0][1]["kind"] == "first_leg"
    strat.on_filled(first[0][1], first[0][0], filled_size=float(first[0][0].size))
    # Leftover unhedged ETH inventory occupies the single pending slot.
    assert strat.on_books(btc, *_opportunity(btc, "b1"), now_ts=100) == []


def test_balance_insufficient_unwind_does_not_open_new_first_leg_and_waits():
    m = _market()
    strat = ArbStrategy(_cfg())
    b1 = _opportunity(m, "b1")
    strat.seed_book_history(m, *b1, 100)
    first = strat.on_books(m, *b1, now_ts=100)
    intent, info = first[0]
    strat.on_filled(info, intent, filled_size=float(intent.size))
    held = strat.state.pending[m.key()].shares
    unwind = OrderIntent(
        token_id=intent.token_id, side=Side.SELL, price=0.09, size=float(held), kind="unwind",
    )
    reason = "not enough balance / allowance: the balance is not enough -> balance: 0, order amount: 5940000"
    strat.on_rejected(
        {"kind": "unwind", "market_key": m.key(), "filled_side": info["filled_side"], "shares": str(held)},
        unwind,
        reason=reason,
        now_ts=100,
    )
    assert m.key() in strat.state.pending
    assert strat.has_open_first_leg_risk(m.key()) is True
    assert strat.consume_reconcile_request() is True

    # Still inside the short wait and no snapshot: do not unwind, and do not open a first leg.
    strat.state.last_hash[m.key()] = "stale"
    waiting = strat.on_books(m, *_opportunity(m, "b2"), now_ts=101)
    assert waiting == []
    assert m.key() in strat.state.pending

    # Snapshot shows sellable size: retry unwind even before the wait ends.
    token = strat.state.pending[m.key()].token_id
    strat._exchange_sizes[token] = held
    strat.state.last_hash[m.key()] = "stale"
    ready = strat.on_books(m, *_opportunity(m, "b3"), now_ts=101)
    assert ready and all(info2["kind"] != "first_leg" for _, info2 in ready)
    assert any(info2["kind"] in {"unwind", "second_leg"} for _, info2 in ready)


def test_balance_wait_expires_without_snapshot_then_retries_unwind():
    m = _market()
    strat = ArbStrategy(_cfg())
    w1 = _opportunity(m, "w1")
    strat.seed_book_history(m, *w1, 100)
    first = strat.on_books(m, *w1, now_ts=100)
    intent, info = first[0]
    strat.on_filled(info, intent, filled_size=float(intent.size))
    held = strat.state.pending[m.key()].shares
    strat.on_rejected(
        {"kind": "unwind", "market_key": m.key(), "filled_side": info["filled_side"], "shares": str(held)},
        OrderIntent(token_id=intent.token_id, side=Side.SELL, price=0.09, size=float(held), kind="unwind"),
        reason="not enough balance / allowance",
        now_ts=100,
    )
    strat.state.last_hash[m.key()] = "stale"
    # After UNWIND_BALANCE_WAIT_SEC, retry even without a snapshot.
    later = strat.on_books(m, *_opportunity(m, "w2"), now_ts=104)
    assert later and all(info2["kind"] != "first_leg" for _, info2 in later)
    assert any(info2["kind"] in {"unwind", "second_leg"} for _, info2 in later)


def test_first_leg_overfill_uses_actual_size_for_second_leg_and_unwind():
    m = _market()
    strat = ArbStrategy(_cfg())
    intended = d("6.41")
    actual = d("6.7776")
    intent = OrderIntent(
        token_id=m.up_token, side=Side.BUY, price=0.52, size=float(intended),
        kind="first_leg", tick_size=0.01, lot_size=0.01, min_order_size=0.01,
    )
    info = {
        "kind": "first_leg", "market_key": m.key(), "filled_side": "Up",
        "other_side": "Down", "shares": str(intended), "price": "0.52", "fee": "0.02",
    }
    fill = interpret_execution(
        {
            "ok": True, "status": "matched", "fak": True,
            "taking_amount": float(actual), "filled_size": float(actual),
        },
        intent,
    )
    assert fill.filled is True
    assert fill.filled_size == float(actual)
    assert fill.filled_size > float(intended)

    strat.on_filled(info, intent, filled_size=fill.filled_size, taking_amount=float(actual))
    pending = strat.state.pending[m.key()]
    assert pending.shares == actual
    pos = strat.ledger.positions[m.key()]
    assert pos.up == actual

    # 盘口深度大于超填份额，补腿/撤腿必须带上 6.7776，而不是当初的 6.41。
    up = _book(m.up_token, asks=[("0.52", "20")], bids=[("0.51", "20")], hash_="o2-u")
    down = _book(m.down_token, asks=[("0.40", "20")], bids=[("0.39", "20")], hash_="o2-d")
    follow = strat._complete_or_unwind(m, up, down, pending, now_ts=108)
    assert follow and follow[0][1]["kind"] in {"second_leg", "unwind"}
    assert d(follow[0][1]["shares"]) == actual
    assert abs(follow[0][0].size - float(actual)) < 1e-12

    strat.state.last_hash[m.key()] = "stale"
    again = strat.on_books(m, *_opportunity(m, "o3"), now_ts=101)
    assert all(info2["kind"] != "first_leg" for _, info2 in again)


def test_interpret_execution_keeps_overfill_example_641_to_67776():
    intent = _intent(size=6.41, price=0.52)
    result = interpret_execution(
        {"ok": True, "status": "matched", "taking_amount": 6.7776, "filled_size": 6.7776, "fak": True},
        intent,
    )
    assert result.filled is True
    assert result.filled_size == 6.7776
    assert result.taking_amount == 6.7776


def test_fetch_account_snapshot_reads_positions_and_usdc():
    ex = LiveExecutor.__new__(LiveExecutor)

    class _Pos:
        def __init__(self, asset_id, current_size):
            self.asset_id = asset_id
            self.current_size = current_size

        def model_dump(self):
            return {"asset_id": self.asset_id, "current_size": self.current_size}

    class _Page:
        def first_page(self):
            return self

        items = [_Pos("up-token", "6.9"), _Pos("down-token", 0)]

    class _Bal:
        balance = 197760000  # 197.76 USDC in 6-decimal base units

    class _Client:
        def list_positions(self):
            return _Page()

        def get_balance_allowance(self, asset_type="COLLATERAL"):
            assert asset_type == "COLLATERAL"
            return _Bal()

    ex.client = _Client()
    sizes, cash, marks = LiveExecutor.fetch_account_snapshot(ex)
    assert sizes == {"up-token": 6.9, "down-token": 0.0}
    assert abs(cash - 197.76) < 1e-9
    assert marks["up-token"] == {"price": None, "value": None}
    assert marks["down-token"] == {"price": None, "value": None}


def test_unwind_limit_follows_book_walk_and_buffer_still_work():
    from arb_strategy import PendingLeg
    # 撤腿限价由盘口逐档遍历决定，且不低于入场价减去代码上限 0.08 的含费下限。
    m = _market()
    strat = ArbStrategy(_cfg(unwind_max_slip=0.12))
    assert strat._unwind_slip_cap() == d("0.08")
    p = PendingLeg(
        market_key=m.key(), filled_side="Down", other_side="Up",
        shares=d("10"), entry_price=d("0.80"), entry_fee=d("0.01"),
        opened_at=0.0, token_id=m.down_token,
    )
    up = _book(m.up_token, asks=[("0.90", "10")], bids=[("0.10", "10")], hash_="u")
    down = _book(m.down_token, asks=[("0.80", "10")], bids=[("0.79", "20")], hash_="d")
    bid = d("0.79")
    # Top-of-book already covers the size inside the 0.08 cap, so the walk
    # limit stays at the best bid and never goes below entry - 0.08 = 0.72.
    entry_floor = d("0.80") - d("0.08")
    for ts in (1, 2, 3, 4, 5):
        intents = strat._complete_or_unwind(m, up, down, p, now_ts=ts)
        assert intents and intents[0][1]["kind"] == "unwind"
        intent = intents[0][0]
        assert Decimal(str(intent.min_price)) == bid
        assert Decimal(str(intent.price)) == bid
        assert Decimal(str(intent.min_price)) >= entry_floor
        assert intent.size == 10

    # 入场仍先扣每股 0.01 的第二腿滑点，再和 MIN_NET_EDGE 比较。
    now_ts = 100
    up = _book("eth-up-token", asks=[("0.47", "10000")], bids=[("0.46", "10000")], hash_="buf-u")
    down = _book("eth-down-token", asks=[("0.48", "10000")], bids=[("0.47", "10000")], hash_="buf-d")
    quote = residual_after_fees(d("10"), d("0.47"), d("0.48"), d("0.01"), d("1"))
    per = quote["residual"] / d("10")
    assert d("0.04") <= per < d("0.05")
    blocked = ArbStrategy(_cfg(min_net_edge=0.04, entry_guard_sec=45, max_pending_legs=0))
    assert blocked.on_books(_market(), up, down, now_ts) == []
    opened = ArbStrategy(_cfg(min_net_edge=0.02, entry_guard_sec=45, max_pending_legs=0))
    m_open = _market()
    up2 = _book("eth-up-token", asks=[("0.10", "10000")], bids=[("0.09", "10000")], hash_="buf2-u")
    down2 = _book("eth-down-token", asks=[("0.80", "10000")], bids=[("0.79", "10000")], hash_="buf2-d")
    opened.seed_book_history(m_open, up2, down2, now_ts)
    intents = opened.on_books(m_open, up2, down2, now_ts)
    assert len(intents) == 1 and intents[0][1]["kind"] == "first_leg"


def test_entry_legs_are_fak():
    m = _market()
    strat = ArbStrategy(_cfg())
    fak1 = _opportunity(m, "fak1")
    strat.seed_book_history(m, *fak1, 100)
    first = strat.on_books(m, *fak1, now_ts=100)
    assert len(first) == 1
    intent, info = first[0]
    assert info["kind"] == "first_leg"
    assert intent.fak is True
    assert intent.max_price == intent.price

    strat.on_filled(info, intent, filled_size=float(intent.size), taking_amount=float(intent.size))
    pending = strat.state.pending[m.key()]
    # Cheap second-leg book so the residual stays positive and a second leg is sent.
    up = _book(m.up_token, asks=[("0.10", "10000")], bids=[("0.09", "10000")], hash_="fak2-u")
    down = _book(m.down_token, asks=[("0.80", "10000")], bids=[("0.79", "10000")], hash_="fak2-d")
    follow = strat._complete_or_unwind(m, up, down, pending, now_ts=101)
    assert follow and follow[0][1]["kind"] == "second_leg"
    assert follow[0][0].fak is True
    assert follow[0][0].max_price == follow[0][0].price


def test_startup_adopts_in_flight_entry_and_marks_cancel():
    from user_ws import LiveFillTracker, adopt_open_entry_orders

    m = _market()
    strat = ArbStrategy(_cfg())
    tracker = LiveFillTracker()
    rows = [
        {
            "id": "ord-startup",
            "asset_id": m.up_token,
            "side": "BUY",
            "price": "0.10",
            "original_size": "10",
            "size_matched": "4",
            "status": "LIVE",
        }
    ]
    adopted = adopt_open_entry_orders(
        rows, strategy=strat, markets={m.key(): m}, tracker=tracker,
    )
    assert len(adopted) == 1
    item = adopted[0]
    assert item["order_id"] == "ord-startup"
    assert item["market_key"] == m.key()
    assert item["kind"] == "first_leg"
    assert item["should_cancel"] is True
    assert "ord-startup" in tracker.orders
    assert m.key() in tracker.in_flight_market_keys()
    assert strat.has_open_first_leg_risk(m.key()) is True
    assert len(item["deltas"]) == 1
    assert abs(item["deltas"][0].incremental_size - 4.0) < 1e-12

    # Already-tracked reconnect snapshot only updates fills, and does not re-request cancel.
    again = adopt_open_entry_orders(
        [{**rows[0], "size_matched": "4", "status": "LIVE"}],
        strategy=strat, markets={m.key(): m}, tracker=tracker,
    )
    assert again and again[0]["should_cancel"] is False
    assert again[0]["deltas"] == []


def test_adopted_open_order_blocks_a_second_first_leg():
    from user_ws import LiveFillTracker, adopt_open_entry_orders

    m = _market()
    strat = ArbStrategy(_cfg(max_pending_legs=0))
    tracker = LiveFillTracker()
    adopt_open_entry_orders(
        [{
            "id": "ord-hanging",
            "asset_id": m.up_token,
            "side": "BUY",
            "price": "0.10",
            "original_size": "8",
            "size_matched": "0",
            "status": "LIVE",
        }],
        strategy=strat, markets={m.key(): m}, tracker=tracker,
    )
    assert m.key() in tracker.in_flight_market_keys()
    assert strat.has_open_first_leg_risk(m.key()) is True
    # The evaluate loop skips in-flight markets; the strategy also blocks a new first leg.
    strat.state.last_hash[m.key()] = "stale"
    assert strat.on_books(m, *_opportunity(m, "dup"), now_ts=100) == []


def test_fetch_account_snapshot_pages_all_positions():
    ex = LiveExecutor.__new__(LiveExecutor)

    class _Pos:
        def __init__(self, asset_id, current_size, current_price=None, current_value=None):
            self.asset_id = asset_id
            self.current_size = current_size
            self.current_price = current_price
            self.current_value = current_value

        def model_dump(self):
            return {
                "asset_id": self.asset_id,
                "current_size": self.current_size,
                "current_price": self.current_price,
                "current_value": self.current_value,
            }

    class _Page:
        def __init__(self, items, next_cursor=None):
            self.items = items
            self.next_cursor = next_cursor

    class _Paginator:
        def __init__(self):
            self._pages = {
                None: _Page([_Pos("leftover-zero", "12", 0, 0)], next_cursor="page-2"),
                "page-2": _Page([_Pos("real-up", "6.9", 0.4, 2.76)], next_cursor=None),
            }

        def first_page(self):
            return self._pages[None]

        def from_cursor(self, cursor):
            self._cursor = cursor
            return self

        # After from_cursor, first_page should return that page.
        def first_page(self):  # noqa: F811
            cursor = getattr(self, "_cursor", None)
            return self._pages[cursor]

    # Redefine clearly without the double first_page.
    class _Paginator:
        def __init__(self):
            self._cursor = None
            self._pages = {
                None: _Page([_Pos("leftover-zero", "12", 0, 0)], next_cursor="page-2"),
                "page-2": _Page([_Pos("real-up", "6.9", 0.4, 2.76)], next_cursor=None),
            }

        def first_page(self):
            return self._pages[self._cursor]

        def from_cursor(self, cursor):
            nxt = _Paginator()
            nxt._cursor = cursor
            nxt._pages = self._pages
            return nxt

    class _Bal:
        balance = 197760000

    class _Client:
        def list_positions(self):
            return _Paginator()

        def get_balance_allowance(self, asset_type="COLLATERAL"):
            return _Bal()

    ex.client = _Client()
    sizes, cash, marks = LiveExecutor.fetch_account_snapshot(ex)
    assert sizes is not None
    assert sizes["leftover-zero"] == 12.0
    assert sizes["real-up"] == 6.9
    assert abs(cash - 197.76) < 1e-9
    assert marks["real-up"]["price"] == 0.4
    assert marks["leftover-zero"]["value"] == 0


def test_cancel_order_uses_official_client_method():
    ex = LiveExecutor.__new__(LiveExecutor)

    class _Resp:
        def __init__(self):
            self.canceled = ("ord-1",)
            self.not_canceled = {}

        def model_dump(self):
            return {"canceled": list(self.canceled), "not_canceled": dict(self.not_canceled)}

    class _Client:
        def __init__(self):
            self.seen = []

        def cancel_order(self, order_id):
            self.seen.append(order_id)
            return _Resp()

    ex.client = _Client()
    result = LiveExecutor.cancel_order(ex, "ord-1")
    assert ex.client.seen == ["ord-1"]
    assert result["ok"] is True

    class _Bare:
        pass

    ex.client = _Bare()
    assert LiveExecutor.cancel_order(ex, "ord-1") is None



def _pending(m, side="Up", shares="6", price="0.72", opened_at=100.0):
    other = "Down" if side == "Up" else "Up"
    token = m.up_token if side == "Up" else m.down_token
    return PendingLeg(
        market_key=m.key(), filled_side=side, other_side=other,
        shares=d(shares), entry_price=d(price), entry_fee=d("0.02"),
        opened_at=float(opened_at), token_id=token,
    )


def test_no_reentry_after_failed_hedge_even_when_flat():
    """Same window must not open another first leg after an unwind starts."""
    m = _market()
    strat = ArbStrategy(_cfg(max_pending_legs=0, entry_guard_sec=45))
    p = _pending(m, side="Up", shares="6.90", price="0.73", opened_at=0)
    strat.state.pending[p.market_key] = p
    strat.ledger.buy(p.market_key, "Up", p.shares, p.entry_price, p.entry_fee)
    # Completing would lock a loss; bid is still inside the slip cap so unwind is placed.
    up = _book(m.up_token, asks=[("0.90", "20")], bids=[("0.70", "20")], hash_="fail-u")
    down = _book(m.down_token, asks=[("0.90", "20")], bids=[("0.10", "20")], hash_="fail-d")
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=30)
    assert intents and intents[0][1]["kind"] == "unwind"
    assert strat.entry_blocked_after_hedge_fail(m.key()) is True
    strat.on_filled(intents[0][1], intents[0][0], filled_size=float(p.shares))
    assert m.key() not in strat.state.pending
    assert not strat.has_unhedged_inventory(m.key())
    # Fresh book, flat inventory: still no new first leg in this window.
    strat.state.last_hash[m.key()] = "stale"
    again = strat.on_books(m, *_opportunity(m, "reentry"), now_ts=100)
    assert again == []


def test_hedge_fail_block_survives_restart(tmp_path):
    m = _market()
    path = tmp_path / "arb_state.json"
    strat = ArbStrategy(_cfg(max_pending_legs=0, entry_guard_sec=45), state_path=str(path))
    p = _pending(m, side="Up", shares="6.90", price="0.73", opened_at=0)
    strat.state.pending[p.market_key] = p
    strat.ledger.buy(p.market_key, "Up", p.shares, p.entry_price, p.entry_fee)
    up = _book(m.up_token, asks=[("0.90", "20")], bids=[("0.70", "20")], hash_="rs-u")
    down = _book(m.down_token, asks=[("0.90", "20")], bids=[("0.10", "20")], hash_="rs-d")
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=30)
    strat.on_filled(intents[0][1], intents[0][0], filled_size=float(p.shares))
    strat.save_state()

    loaded = ArbStrategy.load(_cfg(max_pending_legs=0, entry_guard_sec=45), path=str(path))
    assert m.key() in loaded.hedge_failed_keys
    assert loaded.entry_blocked_after_hedge_fail(m.key()) is True
    loaded.state.last_hash[m.key()] = "stale"
    assert loaded.on_books(m, *_opportunity(m, "after-restart"), now_ts=100) == []
    # A different window/key may still open.
    other = _market(asset="btc", start_unix=9_000)
    other_books = _opportunity(other, "other-window")
    loaded.seed_book_history(other, *other_books, 100)
    opened = loaded.on_books(other, *other_books, now_ts=100)
    assert len(opened) == 1 and opened[0][1]["kind"] == "first_leg"


def test_leftover_onesided_inventory_on_load_blocks_reentry(tmp_path):
    m = _market()
    path = tmp_path / "arb_state.json"
    strat = ArbStrategy(_cfg(max_pending_legs=0, entry_guard_sec=45), state_path=str(path))
    strat.ledger.buy(m.key(), "Up", d("6.90"), d("0.73"), d("0.02"))
    # No pending: leftover from a prior failed hedge in this window.
    strat.save_state()

    loaded = ArbStrategy.load(_cfg(max_pending_legs=0, entry_guard_sec=45), path=str(path))
    assert loaded.entry_blocked_after_hedge_fail(m.key()) is True
    # Flatten the leftover; the same window still cannot re-enter.
    loaded.ledger.sell(m.key(), "Up", d("6.90"), d("0.70"), d("0.01"))
    loaded.state.last_hash[m.key()] = "stale"
    assert loaded.on_books(m, *_opportunity(m, "after-flat"), now_ts=100) == []


def test_successful_hedge_does_not_block_later_entry():
    m = _market()
    strat = ArbStrategy(_cfg(max_pending_legs=0, entry_guard_sec=45, min_net_edge=0.02))
    ok1 = _opportunity(m, "ok1")
    strat.seed_book_history(m, *ok1, 100)
    first = strat.on_books(m, *ok1, now_ts=100)
    assert first and first[0][1]["kind"] == "first_leg"
    strat.on_filled(first[0][1], first[0][0], filled_size=float(first[0][0].size))
    pending = strat.state.pending[m.key()]
    # Completable second leg at a still-positive residual.
    up, down = _opportunity(m, "ok2")
    follow = strat._complete_or_unwind(m, up, down, pending, now_ts=101)
    assert follow and follow[0][1]["kind"] == "second_leg"
    strat.on_filled(follow[0][1], follow[0][0], filled_size=float(follow[0][0].size))
    assert m.key() not in strat.hedge_failed_keys
    strat.state.last_hash[m.key()] = "stale"
    ok3 = _opportunity(m, "ok3")
    # History from the first entry still covers stability; keep mids the same.
    again = strat.on_books(m, *ok3, now_ts=102)
    assert len(again) == 1 and again[0][1]["kind"] == "first_leg"


def test_unwind_rejects_walking_072_down_to_004():
    """The 12-03 05:31-style unwind (entry ~0.72, bid 0.04) must not be placed."""
    m = _market(asset="btc")
    strat = ArbStrategy(_cfg(unwind_max_slip=0.05, pending_timeout_sec=1, max_pending_legs=0))
    p = _pending(m, side="Up", shares="6", price="0.72", opened_at=0)
    strat.state.pending[p.market_key] = p
    strat.ledger.buy(p.market_key, "Up", p.shares, p.entry_price, p.entry_fee)
    hard = strat._unwind_entry_floor(d("0.72"))
    assert hard == d("0.67")
    up = _book(m.up_token, asks=[("0.90", "20")], bids=[("0.04", "100")], hash_="thin-u")
    down = _book(m.down_token, asks=[("0.90", "20")], bids=[("0.10", "20")], hash_="thin-d")
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=30)
    assert intents == []
    assert strat.entry_blocked_after_hedge_fail(m.key()) is True
    # Inventory is still held: the accepted tradeoff is leaving it to settlement
    # rather than selling through the slip cap.
    assert strat.has_unhedged_inventory(m.key()) is True
    assert m.key() in strat.state.pending

    # Execution-level belt: even a hand-built 0.72→0.04 FAK must not fill at 0.04.
    bad = OrderIntent(
        token_id=m.up_token, side=Side.SELL, price=0.04, size=6,
        kind="unwind", fak=True, min_price=0.04,
        entry_price=0.72, unwind_max_slip=0.05,
    )
    data = simulate_fak_fill(bad, book_levels=[(0.04, 100), (0.03, 100)])
    assert data["filled_size"] == 0
    assert data["status"] == "unfilled"
    no_book = simulate_fak_fill(bad, book_levels=None)
    assert no_book["filled_size"] == 0

    # A bid inside the cap may still unwind, but never below 0.67.
    up2 = _book(m.up_token, asks=[("0.90", "20")], bids=[("0.70", "20")], hash_="ok-u")
    down2 = _book(m.down_token, asks=[("0.90", "20")], bids=[("0.10", "20")], hash_="ok-d")
    ok = strat._complete_or_unwind(m, up2, down2, p, now_ts=31)
    assert ok and ok[0][1]["kind"] == "unwind"
    intent = ok[0][0]
    assert Decimal(str(intent.price)) == d("0.70")
    assert Decimal(str(intent.min_price)) >= hard
    assert Decimal(str(intent.entry_price)) == d("0.72")


def test_forced_expiry_unwind_still_respects_entry_slip_cap():
    m = _market()
    strat = ArbStrategy(_cfg(pending_timeout_sec=8, unwind_max_slip=0.05))
    p = _pending(m, side="Up", shares="6", price="0.72", opened_at=100)
    strat.state.pending[p.market_key] = p
    strat.ledger.buy(p.market_key, "Up", p.shares, p.entry_price, p.entry_fee)
    # Second leg is still completable (edge alive) but the hard wait cap is hit.
    # Held bid has already smashed through the slip cap.
    up = _book(m.up_token, asks=[("0.10", "20")], bids=[("0.04", "100")], hash_="exp-u")
    down = _book(m.down_token, asks=[("0.20", "20")], bids=[("0.19", "20")], hash_="exp-d")
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=130)  # 30s hard cap
    assert intents == []
    assert strat.entry_blocked_after_hedge_fail(m.key()) is True


def test_unwind_sell_hard_floor_helper():
    assert unwind_sell_hard_floor("0.72", "0.05") == d("0.67")
    assert unwind_sell_hard_floor("0.80", 0.05) == d("0.75")


def test_second_leg_completes_when_cumulative_depth_lives_on_later_levels():
    """Best ask alone is thinner than remaining shares, but 1.5x depth sits
    on later levels inside the 0.01 slip buffer: the hedge is still sent."""
    m = _market()
    strat = ArbStrategy(_cfg())
    shares = d("10")
    entry_px = d("0.40")
    from polymarket_arb_paper.fees import taker_fee
    entry_fee = taker_fee(shares, entry_px, m.fee_rate, m.fee_exponent)
    p = PendingLeg(
        market_key=m.key(), filled_side="Up", other_side="Down",
        shares=shares, entry_price=entry_px, entry_fee=entry_fee,
        opened_at=0.0, token_id=m.up_token,
    )
    strat.state.pending[p.market_key] = p
    strat.ledger.buy(p.market_key, "Up", shares, entry_px, entry_fee)
    # Need 15 shares within 0.50+0.01. Best ask 4 (< 10); 0.51 has 20 more.
    up = _book(m.up_token, asks=[("0.41", "20")], bids=[("0.39", "20")], hash_="cu-u")
    down = _book(
        m.down_token,
        asks=[("0.50", "4"), ("0.51", "20")],
        bids=[("0.49", "20")],
        hash_="cu-d",
    )
    assert down.best_ask()[1] < shares
    assert down.ask_depth_at_or_below(d("0.51")) >= shares * d("1.5")
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=1)
    assert len(intents) == 1
    intent, info = intents[0]
    assert info["kind"] == "second_leg"
    assert d(info["shares"]) == shares
    assert abs(intent.size - float(shares)) < 1e-12
    # Limit walks to the later level inside the buffer, not just the thin best ask.
    assert d(str(intent.price)) == d("0.51")
    assert d(str(intent.max_price)) == d("0.51")


def test_second_leg_blocked_when_cumulative_depth_is_short():
    """Best ask size already equals remaining shares, but 1.5x depth is not
    available inside the 0.01 buffer: do not send a second leg."""
    m = _market()
    strat = ArbStrategy(_cfg())
    shares = d("10")
    entry_px = d("0.40")
    from polymarket_arb_paper.fees import taker_fee
    entry_fee = taker_fee(shares, entry_px, m.fee_rate, m.fee_exponent)
    p = PendingLeg(
        market_key=m.key(), filled_side="Up", other_side="Down",
        shares=shares, entry_price=entry_px, entry_fee=entry_fee,
        opened_at=0.0, token_id=m.up_token,
    )
    strat.state.pending[p.market_key] = p
    strat.ledger.buy(p.market_key, "Up", shares, entry_px, entry_fee)
    # 10 at 0.50 (>= shares) plus 100 at 0.53 (outside the 0.01 buffer).
    up = _book(m.up_token, asks=[("0.41", "20")], bids=[("0.39", "20")], hash_="sh-u")
    down = _book(
        m.down_token,
        asks=[("0.50", "10"), ("0.53", "100")],
        bids=[("0.49", "20")],
        hash_="sh-d",
    )
    assert down.best_ask()[1] >= shares
    assert down.ask_depth_at_or_below(d("0.51")) < shares * d("1.5")
    assert strat._second_leg_depth_ok(down, shares) is False
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=1)
    assert all(info["kind"] != "second_leg" for _, info in intents)

