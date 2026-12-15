"""Focused tests for the dry-run bookkeeping / risk / geoblock fixes."""
from __future__ import annotations

import json
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from polymarket_arb_paper.books import Book, book_is_stale
from polymarket_arb_paper.fees import d, residual_after_fees, taker_fee
from polymarket_arb_paper.ledger import Ledger, Position
from polymarket_arb_paper.markets import Market, _first_event
from polymarket_arb_paper.timeutil import fmt, from_unix

from arb_strategy import ArbStrategy, PendingLeg
from execution import OrderIntent, Side, interpret_execution
from gamma_check import GeoCheckResult, apply_geoblock_result, check_geoblock
from risk import RiskBreach, RiskManager


def _cfg(**kwargs):
    base = dict(
        dry_run=True,
        starting_cash=100,
        size_fraction=0.05,
        entry_guard_sec=45,
        max_pending_legs=3,
        max_position_per_market=20,
        max_daily_exposure=100,
        min_price=0.01,
        max_price=0.99,
        max_orders_per_minute=20,
    )
    base.update(kwargs)
    return SimpleNamespace(**base)


def _market(fee_rate="0.01", end_unix=10_000) -> Market:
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
        min_order_size=d("5"),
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


def _pending_eth18() -> PendingLeg:
    shares = d("18")
    price = d("0.09")
    fee = taker_fee(shares, price, d("0.01"), d("1"))
    return PendingLeg(
        market_key="eth-15m:1",
        filled_side="Down",
        other_side="Up",
        shares=shares,
        entry_price=price,
        entry_fee=fee,
        opened_at=0.0,
        token_id="down-token",
    )


def test_negative_residual_unwinds_instead_of_merge():
    """Ethereum 18 sh, Down @ 0.09 then Up @ 0.93: locked residual is negative."""
    m = _market()
    strat = ArbStrategy(_cfg())
    p = _pending_eth18()
    strat.state.pending[p.market_key] = p
    strat.ledger.buy(p.market_key, "Down", p.shares, p.entry_price, p.entry_fee)

    up = _book("up-token", asks=[("0.93", "30")], bids=[("0.92", "30")], hash_="u2")
    down = _book("down-token", asks=[("0.09", "30")], bids=[("0.08", "30")], hash_="d2")

    quote = residual_after_fees(p.shares, d("0.93"), d("0.09"), m.fee_rate, m.fee_exponent)
    assert quote["residual"] < 0
    assert quote["residual"] == d("-0.38646")

    intents = strat._complete_or_unwind(m, up, down, p)
    assert len(intents) == 1
    intent, info = intents[0]
    assert info["kind"] == "unwind"
    assert intent.side == Side.SELL
    assert "第二腿" not in intent.reason


def test_positive_residual_still_merges():
    m = _market()
    strat = ArbStrategy(_cfg())
    shares = d("14.15")
    price = d("0.35")
    fee = taker_fee(shares, price, m.fee_rate, m.fee_exponent)
    p = PendingLeg(
        market_key="eth-15m:2", filled_side="Down", other_side="Up",
        shares=shares, entry_price=price, entry_fee=fee, opened_at=0.0, token_id="down-token",
    )
    up = _book("up-token", asks=[("0.64", "30")], bids=[("0.63", "30")], hash_="u3")
    down = _book("down-token", asks=[("0.36", "30")], bids=[("0.35", "30")], hash_="d3")
    quote = residual_after_fees(shares, d("0.64"), d("0.35"), m.fee_rate, m.fee_exponent)
    assert quote["residual"] > 0

    intents = strat._complete_or_unwind(m, up, down, p)
    assert len(intents) == 1
    intent, info = intents[0]
    assert info["kind"] == "second_leg"
    assert intent.side == Side.BUY


def test_zero_residual_does_not_merge():
    """Locked residual must be strictly positive; zero is not enough."""
    m = _market(fee_rate="0")  # no fees, asks that sum to exactly 1
    strat = ArbStrategy(_cfg())
    shares = d("10")
    p = PendingLeg(
        market_key="eth-15m:3", filled_side="Down", other_side="Up",
        shares=shares, entry_price=d("0.40"), entry_fee=d("0"), opened_at=0.0, token_id="down-token",
    )
    up = _book("up-token", asks=[("0.60", "20")], bids=[("0.59", "20")])
    down = _book("down-token", asks=[("0.40", "20")], bids=[("0.39", "20")])
    quote = residual_after_fees(shares, d("0.60"), d("0.40"), m.fee_rate, m.fee_exponent)
    assert quote["residual"] == 0

    intents = strat._complete_or_unwind(m, up, down, p)
    assert len(intents) == 1
    assert intents[0][1]["kind"] == "unwind"


def test_realized_pnl_updates_on_merge_and_matches_cash():
    led = Ledger(name="conservative", cash=d("100"), starting_cash=d("100"))
    shares = d("10")
    fee_up = d("0.045")
    fee_down = d("0.06375")
    led.buy("m", "Up", shares, d("0.10"), fee_up)
    led.buy("m", "Down", shares, d("0.85"), fee_down)
    # still open: realized should not yet equal cash drain
    assert led.realized_pnl == 0
    led.merge("m", shares)
    # cost = 1 + 8.5 + 0.045 + 0.06375 = 9.60875; credit 10; residual 0.39125
    assert led.realized_pnl == d("0.391250")
    assert led.cash - led.starting_cash == led.realized_pnl
    assert led.positions == {}


def test_realized_pnl_updates_on_unwind():
    led = Ledger(name="conservative", cash=d("100"), starting_cash=d("100"))
    shares = d("10")
    fee_in = d("0.05")
    led.buy("m", "Up", shares, d("0.12"), fee_in)
    fee_out = taker_fee(shares, d("0.01"), d("0.01"), d("1"))
    led.sell("m", "Up", shares, d("0.01"), fee_out)
    assert led.positions == {}
    assert led.realized_pnl == led.cash - led.starting_cash
    assert led.realized_pnl < 0


def test_realized_pnl_updates_on_redeem():
    led = Ledger(name="conservative", cash=d("100"), starting_cash=d("100"))
    shares = d("8")
    fee = d("0.02")
    led.buy("m", "Up", shares, d("0.40"), fee)
    evs = led.apply_resolution("m", d("1"), d("0"))
    assert evs and evs[0]["action"] == "redeem"
    assert led.positions == {}
    assert led.realized_pnl == led.cash - led.starting_cash
    # paid 8*0.40+0.02=3.22, redeemed 8 → +4.78
    assert led.realized_pnl == d("4.780000")


def test_load_backfills_realized_pnl_when_flat(tmp_path: Path):
    state = {
        "last_hash": {},
        "pending": {},
        "ledger": {
            "cash": "100.623350",
            "starting_cash": "100.0",
            "positions": {},
            "realized_pnl": "0",
            "fees_paid": "0.493250",
            "n_trades": 29,
            "n_merges": 10,
            "n_unwinds": 5,
            "n_redeems": 0,
        },
    }
    path = tmp_path / "arb_state.json"
    path.write_text(json.dumps(state))
    strat = ArbStrategy.load(_cfg(), path=str(path))
    assert strat.ledger.realized_pnl == d("0.623350")
    assert strat.ledger.cash == d("100.623350")
    assert strat.ledger.n_trades == 29


def test_daily_exposure_does_not_block_second_leg_or_unwind(tmp_path: Path):
    cfg = _cfg(max_daily_exposure=100, max_position_per_market=20)
    risk = RiskManager(cfg, state_path=str(tmp_path / "risk_state.json"))
    risk.daily_opened = 99.28
    risk.daily_exposure = 1.20
    risk.positions["down-token"] = 1.20

    second = OrderIntent(token_id="up-token", side=Side.BUY, price=0.93, size=18, kind="second_leg")
    # 18*0.93 = 16.74 would have breached both the daily cap and (with first leg) positions historically
    risk.check(second, kind="second_leg")  # must not raise

    unwind = OrderIntent(token_id="down-token", side=Side.SELL, price=0.01, size=10, kind="unwind")
    risk.check(unwind, kind="unwind")  # must not raise

    first = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=10, kind="first_leg")
    with pytest.raises(RiskBreach, match="每日敞口超限"):
        risk.check(first, kind="first_leg")


def test_exposure_releases_after_merge_and_unwind(tmp_path: Path):
    cfg = _cfg()
    risk = RiskManager(cfg, state_path=str(tmp_path / "risk_state.json"))
    strat = ArbStrategy(cfg)
    mkey = "eth-15m:1"
    shares = d("18")
    fee = taker_fee(shares, d("0.09"), d("0.01"), d("1"))
    first = OrderIntent(token_id="down-token", side=Side.BUY, price=0.09, size=18, kind="first_leg")
    info_first = {"kind": "first_leg", "market_key": mkey, "filled_side": "Down",
                  "other_side": "Up", "shares": "18", "price": "0.09", "fee": str(fee)}
    strat.on_filled(info_first, first)
    risk.record(first, kind="first_leg", market_key=mkey)
    risk.reconcile(strat)
    assert risk.daily_opened == pytest.approx(1.62)
    assert risk.daily_exposure == pytest.approx(1.62)
    assert risk.positions["down-token"] == pytest.approx(1.62)

    # merge
    fee2 = taker_fee(shares, d("0.64"), d("0.01"), d("1"))
    second = OrderIntent(token_id="up-token", side=Side.BUY, price=0.64, size=18, kind="second_leg")
    info_second = {"kind": "second_leg", "market_key": mkey, "other_side": "Up",
                   "shares": "18", "price": "0.64", "fee": str(fee2)}
    strat.on_filled(info_second, second)
    risk.record(second, kind="second_leg", market_key=mkey)
    risk.reconcile(strat)
    assert strat.state.pending == {}
    assert strat.ledger.positions == {}
    assert risk.daily_exposure == 0
    assert risk.positions == {}
    # daily cap counter stays (author's daily cap)
    assert risk.daily_opened == pytest.approx(1.62)

    # A fresh first leg then unwind should also release open risk
    mkey2 = "eth-15m:2"
    first2 = OrderIntent(token_id="down-token", side=Side.BUY, price=0.20, size=10, kind="first_leg")
    fee3 = taker_fee(d("10"), d("0.20"), d("0.01"), d("1"))
    strat.on_filled({"kind": "first_leg", "market_key": mkey2, "filled_side": "Down",
                     "other_side": "Up", "shares": "10", "price": "0.20", "fee": str(fee3)}, first2)
    risk.record(first2, kind="first_leg", market_key=mkey2)
    risk.reconcile(strat)
    assert risk.daily_exposure == pytest.approx(2.0)
    unwind = OrderIntent(token_id="down-token", side=Side.SELL, price=0.19, size=10, kind="unwind")
    fee4 = taker_fee(d("10"), d("0.19"), d("0.01"), d("1"))
    strat.on_filled({"kind": "unwind", "market_key": mkey2, "filled_side": "Down",
                     "shares": "10", "bid": "0.19", "fee": str(fee4)}, unwind)
    risk.record(unwind, kind="unwind", market_key=mkey2)
    risk.reconcile(strat)
    assert risk.daily_exposure == 0
    assert risk.positions == {}
    assert risk.daily_opened == pytest.approx(1.62 + 2.0)


def test_reconcile_clears_stale_risk_positions_when_ledger_flat(tmp_path: Path):
    cfg = _cfg()
    path = tmp_path / "risk_state.json"
    path.write_text(json.dumps({
        "date": __import__("time").strftime("%Y-%m-%d"),
        "daily_exposure": 99.2834,
        "positions": {"tok-a": 1.75, "tok-b": 4.89},
        "order_ts": [],
    }))
    risk = RiskManager(cfg, state_path=str(path))
    # Old file: daily_opened inherited from stale cumulative exposure
    assert risk.daily_opened == pytest.approx(99.2834)
    strat = ArbStrategy(cfg)  # empty ledger, no pending
    risk.reconcile(strat)
    assert risk.positions == {}
    assert risk.daily_exposure == 0
    assert risk.daily_opened == pytest.approx(99.2834)  # cap preserved
    saved = json.loads(path.read_text())
    assert saved["positions"] == {}
    assert saved["daily_exposure"] == 0
    assert saved["daily_opened"] == pytest.approx(99.2834)


def test_geoblock_http_error_is_not_a_pass():
    with patch("gamma_check._curl_get", return_value=(403, b"error code: 1010", None)):
        result = check_geoblock()
    assert result.ok is False
    assert result.blocked is False
    assert "403" in (result.error or "")


def test_geoblock_empty_or_missing_blocked_is_not_a_pass():
    with patch("gamma_check._curl_get", return_value=(200, b"", None)):
        result = check_geoblock()
    assert result.ok is False
    assert "empty" in (result.error or "")

    with patch("gamma_check._curl_get", return_value=(200, b"{}", None)):
        result = check_geoblock()
    assert result.ok is False
    assert "blocked" in (result.error or "")


def test_geoblock_invalid_json_is_not_a_pass():
    with patch("gamma_check._curl_get", return_value=(200, b"not-json", None)):
        result = check_geoblock()
    assert result.ok is False
    assert "JSON" in (result.error or "")


def test_geoblock_explicit_block_is_not_a_pass():
    with patch("gamma_check._curl_get", return_value=(200, b'{"blocked": true, "reason": "country"}', None)):
        result = check_geoblock()
    assert result.ok is False
    assert result.blocked is True


def test_geoblock_unblocked_is_a_pass():
    with patch("gamma_check._curl_get", return_value=(200, b'{"blocked": false}', None)):
        result = check_geoblock()
    assert result.ok is True
    assert result.data == {"blocked": False}


def test_geoblock_missing_curl_is_not_a_pass_and_does_not_use_urllib():
    with patch("gamma_check._find_curl", return_value=None):
        with patch("gamma_check.subprocess.run") as run:
            result = check_geoblock()
    assert result.ok is False
    assert "curl not found" in (result.error or "")
    assert "urllib" in (result.error or "")
    run.assert_not_called()


def test_geoblock_uses_curl_without_user_agent_or_proxy():
    import subprocess
    completed = subprocess.CompletedProcess(
        args=[],
        returncode=0,
        stdout=b'{"blocked":false}\n200',
        stderr=b"",
    )
    with patch("gamma_check._find_curl", return_value="/usr/bin/curl"):
        with patch("gamma_check.subprocess.run", return_value=completed) as run:
            result = check_geoblock()
    assert result.ok is True
    assert result.data == {"blocked": False}
    argv = run.call_args[0][0]
    assert argv[0] == "/usr/bin/curl"
    assert "https://polymarket.com/api/geoblock" in argv
    lowered = [str(part).lower() for part in argv]
    assert "-a" not in lowered
    assert "--user-agent" not in lowered
    assert "-h" not in lowered
    assert not any("user-agent" in part for part in lowered)
    assert "--noproxy" in argv
    assert argv[argv.index("--noproxy") + 1] == "*"
    env = run.call_args.kwargs["env"]
    assert not any(key.lower() in {"http_proxy", "https_proxy", "all_proxy"} for key in env)


def test_main_live_refuses_to_start_on_failed_geoblock():
    failed = GeoCheckResult(ok=False, error="HTTP Error 403: Forbidden")
    with pytest.raises(SystemExit) as ei:
        apply_geoblock_result(failed, dry_run=False)
    assert "拒绝启动" in str(ei.value)
    assert "检查通过" not in str(ei.value)


def test_main_dry_run_warns_and_does_not_print_pass(capsys):
    failed = GeoCheckResult(ok=False, error="HTTP Error 403: Forbidden")
    result = apply_geoblock_result(failed, dry_run=True)
    assert result.ok is False
    out = capsys.readouterr().out
    assert "检查通过" not in out
    assert "geoblock 检查失败" in out
    assert "未视为通过" in out


def test_first_event_empty_list_is_not_found():
    with pytest.raises(RuntimeError, match="empty list"):
        _first_event([])


# ----- remaining 就绪版 review fixes -----


def test_stale_book_is_skipped():
    now_ts = 1_796_000_000
    fresh = _book("up", asks=[("0.40", "10")], bids=[("0.39", "10")])
    fresh.exchange_ts_ms = (now_ts - 5) * 1000
    stale = _book("down", asks=[("0.59", "10")], bids=[("0.58", "10")])
    stale.exchange_ts_ms = (now_ts - 45) * 1000
    assert book_is_stale(fresh, now_ts, 30) is False
    assert book_is_stale(stale, now_ts, 30) is True


def test_book_without_timestamp_is_stale():
    now_ts = 1_796_000_000
    blank = _book("up", asks=[("0.40", "10")], bids=[("0.39", "10")])
    blank.exchange_ts_ms = None
    blank.received_at = ""
    assert book_is_stale(blank, now_ts, 30) is True


def test_received_at_fallback_is_fresh():
    now_ts = 1_796_000_000
    book = _book("up", asks=[("0.40", "10")], bids=[("0.39", "10")])
    book.exchange_ts_ms = None
    from datetime import datetime, timezone
    book.received_at = datetime.fromtimestamp(now_ts - 2, timezone.utc).isoformat()
    assert book_is_stale(book, now_ts, 30) is False


def test_missing_fee_schedule_skips_first_and_second_leg():
    m = _market()
    m.fee_schedule_missing = True
    m.fee_rate = d("0")
    strat = ArbStrategy(_cfg())
    now_ts = 100
    up = _book("up-token", asks=[("0.40", "20")], bids=[("0.39", "20")], hash_="u-fee")
    down = _book("down-token", asks=[("0.55", "20")], bids=[("0.54", "20")], hash_="d-fee")
    # Would look profitable if fee_rate=0 were trusted (0.40+0.55=0.95).
    assert strat.on_books(m, up, down, now_ts) == []

    # Existing pending must not complete on a missing fee table; unwind also
    # fail-closes without a fee schedule (do not treat rate as 0).
    shares = d("10")
    p = PendingLeg(
        market_key=m.key(), filled_side="Down", other_side="Up",
        shares=shares, entry_price=d("0.40"), entry_fee=d("0.01"),
        opened_at=0.0, token_id="down-token",
    )
    strat.state.pending[p.market_key] = p
    strat.state.last_hash[p.market_key] = "old"
    intents = strat.on_books(m, up, down, now_ts)
    assert intents == []


def test_complement_not_ok_skips_new_entries():
    m = _market()
    m.complement_ok = False
    strat = ArbStrategy(_cfg())
    now_ts = 100
    up = _book("up-token", asks=[("0.40", "20")], bids=[("0.39", "20")], hash_="u-c")
    down = _book("down-token", asks=[("0.55", "20")], bids=[("0.54", "20")], hash_="d-c")
    assert strat.on_books(m, up, down, now_ts) == []


def test_ambiguous_live_success_is_not_a_fill():
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=10, kind="first_leg")
    result = interpret_execution({"success": True, "orderID": "abc"}, intent)
    assert result.filled is False
    assert result.filled_size == 0


def test_dry_run_success_is_a_simulated_fill():
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=10, kind="first_leg")
    result = interpret_execution({"success": True, "order_id": "dry-1", "dry_run": True}, intent)
    assert result.filled is True
    assert result.filled_size == 10


def test_live_resting_status_is_not_a_fill():
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=10, kind="first_leg")
    for status in ("live", "open", "delayed"):
        result = interpret_execution({"success": True, "status": status}, intent)
        assert result.filled is False, status


def test_live_matched_size_is_a_partial_fill():
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=10, kind="first_leg")
    result = interpret_execution({"status": "matched", "size_matched": 4}, intent)
    assert result.filled is True
    assert result.filled_size == 4


def test_live_filled_status_without_size_is_not_a_fill():
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=10, kind="first_leg")
    result = interpret_execution({"status": "filled"}, intent)
    assert result.filled is False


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


def test_live_path_merges_via_bound_ops():
    """Live second-leg fills merge only after the bound official merge succeeds."""
    cfg = _cfg(dry_run=False)
    strat = ArbStrategy(cfg)
    ops = _FakePositionOps()
    strat.bind_position_ops(ops)
    key = "eth-15m:1"
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token", "condition_id": "0xcond"}
    fee1 = d("0.02")
    fee2 = d("0.03")
    first = OrderIntent(token_id="down-token", side=Side.BUY, price=0.40, size=10, kind="first_leg")
    strat.on_filled({"kind": "first_leg", "market_key": key, "filled_side": "Down",
                     "other_side": "Up", "shares": "10", "price": "0.40", "fee": str(fee1)}, first)
    second = OrderIntent(token_id="up-token", side=Side.BUY, price=0.55, size=10, kind="second_leg")
    strat.on_filled({"kind": "second_leg", "market_key": key, "other_side": "Up",
                     "shares": "10", "price": "0.55", "fee": str(fee2)}, second)
    assert len(ops.merge_calls) == 1
    assert strat.ledger.positions == {}
    assert strat.state.pending == {}
    assert strat.ledger.n_merges == 1
    # paid 4+0.02 + 5.5+0.03 = 9.55, merge credits 10 → +0.45
    assert strat.ledger.cash - strat.ledger.starting_cash == d("0.450000")
    assert strat.ledger.realized_pnl == d("0.450000")


def test_dry_run_still_merges_immediately():
    strat = ArbStrategy(_cfg(dry_run=True))
    key = "eth-15m:1"
    first = OrderIntent(token_id="down-token", side=Side.BUY, price=0.40, size=10, kind="first_leg")
    strat.on_filled({"kind": "first_leg", "market_key": key, "filled_side": "Down",
                     "other_side": "Up", "shares": "10", "price": "0.40", "fee": "0.02"}, first)
    second = OrderIntent(token_id="up-token", side=Side.BUY, price=0.55, size=10, kind="second_leg")
    strat.on_filled({"kind": "second_leg", "market_key": key, "other_side": "Up",
                     "shares": "10", "price": "0.55", "fee": "0.03"}, second)
    assert strat.ledger.positions == {}
    assert strat.ledger.cash - strat.ledger.starting_cash == d("0.450000")


def test_zero_limits_do_not_block_first_leg(tmp_path: Path):
    cfg = _cfg(max_daily_exposure=0, max_position_per_market=0, max_orders_per_minute=0)
    risk = RiskManager(cfg, state_path=str(tmp_path / "risk_state.json"))
    risk.daily_opened = 99.28
    risk.positions["up-token"] = 50
    first = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=10, kind="first_leg")
    risk.check(first, kind="first_leg")  # must not raise
    # rate cap of 0 must also allow a burst
    for _ in range(25):
        risk.check(first, kind="first_leg")
        risk.record(first, kind="first_leg")


def test_size_fraction_two_percent_budget():
    cfg = _cfg(size_fraction=0.02, starting_cash=100)
    strat = ArbStrategy(cfg)
    # 2% of 100 cash equity is 2
    assert float(strat._budget()) == pytest.approx(2.0)


def test_size_fraction_five_percent_budget():
    cfg = _cfg(size_fraction=0.05, starting_cash=100)
    strat = ArbStrategy(cfg)
    # 5% of 100 cash equity is 5, same rule as the paper desk
    assert float(strat._budget()) == pytest.approx(5.0)



# ---------- Execution safety: alignment, $1 floor, reject backoff, lock, data dirs ----------

def _intent(**kwargs) -> OrderIntent:
    base = dict(
        token_id="tok-up",
        side=Side.BUY,
        price=0.5,
        size=10.0,
        kind="first_leg",
    )
    base.update(kwargs)
    return OrderIntent(**base)


def test_prepare_order_aligns_tick_and_lot():
    from order_guard import prepare_order

    # Binary float noise around a valid tick must snap, not drop a tick.
    noisy = _intent(price=0.1 + 0.03, size=10.019999)
    prepared, err = prepare_order(noisy, tick_size="0.01", min_order_size="5")
    assert err is None
    assert prepared is not None
    assert prepared.price == 0.13
    assert prepared.size == 10.01

    # Buy slightly above a tick floors when it is not just noise.
    over = _intent(price=0.136, size=10)
    prepared, err = prepare_order(over, tick_size="0.01")
    assert err is None
    assert prepared.price == 0.13

    # Sell slightly below a tick ceils.
    sell = _intent(side=Side.SELL, price=0.134, size=10)
    prepared, err = prepare_order(sell, tick_size="0.01")
    assert err is None
    assert prepared.price == 0.14


def test_prepare_order_blocks_dust_and_sub_dollar_buys():
    from order_guard import prepare_order
    from execution import interpret_execution
    from order_guard import precheck_response

    dust, err = prepare_order(_intent(side=Side.SELL, price=0.5, size=2e-16))
    assert dust is None
    assert err and "灰尘" in err

    small, err = prepare_order(_intent(price=0.4, size=2), min_order_size=None)
    assert small is None
    assert err and "买入名义额低于 $1" in err

    # Exactly $1 is allowed when min_order_size is not binding.
    ok, err = prepare_order(_intent(price=0.5, size=2), min_order_size=None)
    assert err is None
    assert ok is not None
    assert ok.size == 2.0
    assert ok.price == 0.5

    # Below market min_order_size is blocked even if notional is large.
    short, err = prepare_order(_intent(price=0.5, size=4.2), min_order_size=5)
    assert short is None
    assert err and "min_order_size" in err

    # A precheck payload must never be booked as a fill.
    fill = interpret_execution(precheck_response(err, dry_run=False), _intent())
    assert fill.filled is False
    assert fill.filled_size == 0.0


def test_dry_run_executor_does_not_fill_sub_dollar(tmp_path: Path):
    from execution import DryRunExecutor, interpret_execution

    ex = DryRunExecutor(log_path=str(tmp_path / "orders.jsonl"))
    resp = ex.place_limit_order(_intent(price=0.4, size=2))
    fill = interpret_execution(resp, _intent(price=0.4, size=2))
    assert fill.filled is False
    assert resp.get("precheck") is True
    line = (tmp_path / "orders.jsonl").read_text(encoding="utf-8")
    assert "PRE_CHECK" in line or "买入名义额低于" in line


def test_live_place_limit_order_precheck_does_not_post():
    from decimal import Decimal
    from execution import LiveExecutor
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    ex = LiveExecutor.__new__(LiveExecutor)
    posted = MagicMock()
    ex.client = SimpleNamespace(place_limit_order=posted, get_order_book=MagicMock(side_effect=RuntimeError("no meta")))
    ex.log_path = Path("unused-orders.jsonl")
    ex._record_sink = lambda line: None
    ex._meta_cache = {}

    resp = LiveExecutor.place_limit_order(ex, _intent(price=0.4, size=2))
    assert posted.call_count == 0
    assert resp.get("precheck") is True
    assert "买入名义额低于 $1" in str(resp.get("reason"))

    # Official tick/min size metadata unavailable: fail closed, do not post,
    # even for an otherwise valid order.
    posted.reset_mock()
    posted.return_value = {"ok": True, "status": "live", "success": True, "order_id": "x"}
    intent = _intent(price=0.1 + 0.03, size=10.019)
    resp = LiveExecutor.place_limit_order(ex, intent)
    assert posted.call_count == 0
    assert resp.get("precheck") is True
    assert "元数据" in str(resp.get("reason"))

    # With official metadata available, the order is handed to the official
    # client at the tick-aligned price/size.
    class _Book:
        tick_size = "0.01"
        min_order_size = "5"

    ex.client = SimpleNamespace(place_limit_order=posted, get_order_book=lambda token_id: _Book())
    posted.reset_mock()
    resp = LiveExecutor.place_limit_order(ex, intent)
    assert posted.call_count == 1
    kwargs = posted.call_args.kwargs
    assert kwargs["price"] == Decimal("0.13")
    assert kwargs["size"] == Decimal("10.01")
    assert kwargs["side"] == "BUY"
    assert kwargs["token_id"] == "tok-up"


def test_reject_guard_halts_dust_and_backs_off_invalid_maker():
    from order_guard import RejectGuard

    clock = {"t": 0.0}
    guard = RejectGuard(clock=lambda: clock["t"], skip_log_interval=30)
    info = {"market_key": "m1", "kind": "unwind"}
    dust = _intent(side=Side.SELL, price=0.5, size=2e-16, kind="unwind")

    assert guard.allow(info, dust)[0] is True
    assert guard.remember(info, dust, "PRE_CHECK 数量过小（灰尘单 size=2e-16）") == "dust"
    assert guard.allow(info, dust)[0] is False
    # A mere price tick must not unlock a dust unwind (avoids retry-every-book).
    assert guard.allow(info, replace(dust, price=0.4))[0] is False
    # A real size increase unlocks.
    assert guard.allow(info, replace(dust, size=5.0))[0] is True

    guard = RejectGuard(clock=lambda: clock["t"], skip_log_interval=30)
    info = {"market_key": "m1", "kind": "first_leg"}
    buy = _intent(price=0.4, size=2.0)
    assert guard.remember(info, buy, "PRE_CHECK 买入名义额低于 $1（0.8）") == "min_notional"
    assert guard.allow(info, buy)[0] is False
    # Price move that makes notional $1 should unlock.
    assert guard.allow(info, replace(buy, price=0.5))[0] is True

    guard = RejectGuard(clock=lambda: clock["t"], skip_log_interval=30)
    sell = _intent(side=Side.SELL, price=0.5, size=6.07, kind="unwind")
    info = {"market_key": "m1", "kind": "unwind"}
    assert guard.remember(info, sell, "not enough balance / 余额不足") == "insufficient_balance"
    assert guard.allow(info, sell)[0] is False
    # Same size, different price: still halted (no invented resize; stop retrying).
    assert guard.allow(info, replace(sell, price=0.49))[0] is False
    # Size change (for example a later booked quantity) unlocks.
    assert guard.allow(info, replace(sell, size=5.0))[0] is True

    guard = RejectGuard(clock=lambda: clock["t"], skip_log_interval=30)
    info = {"market_key": "m1", "kind": "first_leg"}
    buy = _intent(price=0.4, size=10)
    assert guard.remember(info, buy, "invalid maker amount") == "invalid_maker"
    assert guard.allow(info, buy)[0] is False
    clock["t"] = 4.9
    assert guard.allow(info, buy)[0] is False
    clock["t"] = 5.0
    assert guard.allow(info, buy)[0] is True
    # Subsequent rejects lengthen backoff; after the schedule, it halts.
    for _ in range(5):
        guard.remember(info, buy, "invalid maker amount")
        clock["t"] += 1000
    assert guard.allow(info, buy)[0] is False
    # Still halted at the same size/price even after more time.
    clock["t"] += 10_000
    assert guard.allow(info, buy)[0] is False
    assert guard.allow(info, replace(buy, size=10.01))[0] is True


def test_instance_lock_second_process_refuses_without_killing(tmp_path: Path):
    import os
    import subprocess
    import sys

    from instance_lock import InstanceLock

    lock_path = tmp_path / ".instance.lock"
    held = InstanceLock(lock_path)
    assert held.acquire() is True
    holder_pid = os.getpid()
    root = Path(__file__).resolve().parents[1]
    child = (
        "import sys\n"
        "from pathlib import Path\n"
        "from instance_lock import InstanceLock\n"
        "ok = InstanceLock(Path(sys.argv[1])).acquire()\n"
        "print('ACQUIRED' if ok else 'REFUSED')\n"
        "raise SystemExit(0 if not ok else 1)\n"
    )
    env = dict(**os.environ)
    env["PYTHONPATH"] = str(root) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    proc = subprocess.run(
        [sys.executable, "-c", child, str(lock_path)],
        cwd=str(root),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert "REFUSED" in proc.stdout
    assert proc.returncode == 0
    assert os.getpid() == holder_pid
    # Releasing lets a later process take the lock.
    held.release()
    proc2 = subprocess.run(
        [sys.executable, "-c", child, str(lock_path)],
        cwd=str(root),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert "ACQUIRED" in proc2.stdout
    assert proc2.returncode == 1


def test_mode_data_dirs_are_separate_and_leave_legacy_root(tmp_path: Path):
    from run_paths import state_paths
    from polymarket_arb_paper.fees import d as dec
    from state_io import uninstall_async_print

    dry = state_paths(True, tmp_path)
    live = state_paths(False, tmp_path)
    assert dry.data_dir != live.data_dir
    assert dry.arb_state != live.arb_state
    assert dry.orders != live.orders
    assert dry.risk_state != live.risk_state
    assert dry.bot_log != live.bot_log
    assert dry.data_dir == tmp_path / "data" / "dry_run"
    assert live.data_dir == tmp_path / "data" / "live"

    # Plant leftover root files as if from the old shared layout.
    legacy_state = tmp_path / "arb_state.json"
    ArbStrategy(_cfg(starting_cash="999")).save_state(path=str(legacy_state))
    (tmp_path / "orders.jsonl").write_text("LEGACY_ORDER\n", encoding="utf-8")
    (tmp_path / "risk_state.json").write_text('{"daily_opened": 148000}\n', encoding="utf-8")
    (tmp_path / "bot.log").write_text("LEGACY_LOG\n", encoding="utf-8")
    legacy_text = legacy_state.read_text(encoding="utf-8")

    fresh = ArbStrategy.load(_cfg(starting_cash="100"), path=str(dry.arb_state))
    assert fresh.ledger.cash == dec("100")
    fresh.ledger.cash = dec("42")
    fresh.save_state()
    assert dry.arb_state.is_file()
    assert "42" in dry.arb_state.read_text(encoding="utf-8")
    # Legacy root files must be unchanged; nothing is auto-migrated or deleted.
    assert legacy_state.read_text(encoding="utf-8") == legacy_text
    assert (tmp_path / "orders.jsonl").read_text(encoding="utf-8") == "LEGACY_ORDER\n"
    assert (tmp_path / "risk_state.json").read_text(encoding="utf-8") == '{"daily_opened": 148000}\n'
    assert (tmp_path / "bot.log").read_text(encoding="utf-8") == "LEGACY_LOG\n"
    assert not live.arb_state.exists()

    # Runtime in dry-run mode writes only under data/dry_run.
    import sys
    from types import ModuleType
    import pytest

    if "dotenv" not in sys.modules:
        fake = ModuleType("dotenv")
        fake.load_dotenv = lambda *a, **k: False
        sys.modules["dotenv"] = fake

    monkeypatch = pytest.MonkeyPatch()
    try:
        monkeypatch.chdir(tmp_path)
        from main import Runtime
        from config import cfg
        assert cfg.dry_run is True
        rt = Runtime(run_root=tmp_path)
        try:
            assert rt.paths.data_dir == dry.data_dir
            assert rt.strategy.state_path == str(dry.arb_state)
            assert Path(rt.risk.state_path) == dry.risk_state
            assert Path(rt.executor.log_path) == dry.orders
            # Did not pick up the leftover 999 cash from the root ledger.
            assert rt.strategy.ledger.cash == dec("42") or rt.strategy.ledger.cash == dec("100")
            # 42 if it loaded the new dry file we just wrote; 100 if Runtime loaded
            # before that file was visible — we wrote it, so expect 42.
            assert rt.strategy.ledger.cash == dec("42")
        finally:
            uninstall_async_print()
    finally:
        monkeypatch.undo()

    assert legacy_state.read_text(encoding="utf-8") == legacy_text
    assert (tmp_path / "orders.jsonl").read_text(encoding="utf-8") == "LEGACY_ORDER\n"
    assert (tmp_path / "risk_state.json").read_text(encoding="utf-8") == '{"daily_opened": 148000}\n'
    assert (tmp_path / "bot.log").read_text(encoding="utf-8") == "LEGACY_LOG\n"
    assert not live.arb_state.exists()



def _opportunity_books(hash_="h-open"):
    """A fee-positive pair that should produce a first-leg intent on an empty book."""
    up = _book("up-token", asks=[("0.10", "10000")], bids=[("0.09", "10000")], hash_=hash_ + "-u")
    down = _book("down-token", asks=[("0.80", "10000")], bids=[("0.79", "10000")], hash_=hash_ + "-d")
    return up, down


def test_unequal_paired_inventory_merges_overlap_only():
    strat = ArbStrategy(_cfg(dry_run=False, starting_cash=100))
    ops = _FakePositionOps()
    strat.bind_position_ops(ops)
    key = "sol-15m:1"
    strat.state.token_map[key] = {"Up": "u", "Down": "d", "condition_id": "0xsol"}
    strat.ledger.buy(key, "Up", d("5.62"), d("0.40"), d("0.01"))
    strat.ledger.buy(key, "Down", d("10.62"), d("0.50"), d("0.02"))
    cash_before = strat.ledger.cash
    events = strat.merge_paired_inventory(key)
    assert len(events) == 1
    assert events[0]["shares"] == "5.62"
    assert strat.ledger.n_merges == 1
    assert strat.ledger.cash == cash_before + d("5.62")
    assert len(ops.merge_calls) == 1
    pos = strat.ledger.positions[key]
    assert pos.up == 0
    assert pos.down == d("5.00")
    # A second pass is a no-op: leftover is one-sided.
    assert strat.merge_paired_inventory(key) == []
    assert pos.down == d("5.00")


def test_load_does_not_shadow_merge_live_without_ops(tmp_path: Path):
    # Live load must not credit merge cash before an official merge succeeds.
    state = {
        "last_hash": {},
        "pending": {},
        "token_map": {"eth-5m:1": {"Up": "u", "Down": "d", "condition_id": "0xeth"}},
        "ledger": {
            "cash": "94.530470",
            "starting_cash": "100",
            "positions": {
                "eth-5m:1": {
                    "up": "5.85",
                    "down": "5.85",
                    "up_cost": "2.734765",
                    "down_cost": "2.734765",
                }
            },
            "realized_pnl": "0",
            "fees_paid": "0.10",
            "n_trades": 2,
            "n_merges": 0,
            "n_unwinds": 0,
            "n_redeems": 0,
        },
    }
    path = tmp_path / "arb_state.json"
    path.write_text(json.dumps(state), encoding="utf-8")
    strat = ArbStrategy.load(_cfg(dry_run=False, starting_cash="100"), path=str(path))
    assert strat.ledger.n_merges == 0
    assert strat.ledger.positions["eth-5m:1"].up == d("5.85")
    assert strat.ledger.cash == d("94.530470")

    ops = _FakePositionOps()
    strat.bind_position_ops(ops)
    events = strat.merge_paired_inventory("eth-5m:1")
    assert events and strat.ledger.n_merges == 1
    assert strat.ledger.positions == {}
    assert strat.ledger.cash == d("100.380470")
    assert strat.ledger.realized_pnl == d("0.380470")
    assert len(ops.merge_calls) == 1


def test_does_not_stack_first_leg_when_pending_or_inventory():
    m = _market()
    now_ts = 100
    strat = ArbStrategy(_cfg(starting_cash=100, size_fraction=1.0, max_pending_legs=0))
    up, down = _opportunity_books("open1")
    strat.seed_book_history(m, up, down, now_ts)
    first = strat.on_books(m, up, down, now_ts)
    assert len(first) == 1 and first[0][1]["kind"] == "first_leg"
    strat.on_filled(first[0][1], first[0][0])
    assert m.key() in strat.state.pending

    # After pending exists, a newer hash should complete/unwind, never open first_leg.
    strat.state.last_hash[m.key()] = "stale"
    intents = strat.on_books(m, *_opportunity_books("open3"), now_ts)
    assert all(info["kind"] != "first_leg" for _, info in intents)

    # One-sided leftover without pending also blocks a new first leg (DOGE-style stack).
    strat2 = ArbStrategy(_cfg(starting_cash=100, size_fraction=1.0, max_pending_legs=0))
    strat2.ledger.buy(m.key(), "Up", d("17.69"), d("0.68"), d("0.12"))
    strat2.state.last_hash[m.key()] = "stale"
    assert strat2.on_books(m, *_opportunity_books("open4"), now_ts) == []


def test_submitted_first_leg_blocks_until_definite_reject():
    m = _market()
    now_ts = 100
    strat = ArbStrategy(_cfg(starting_cash=100, size_fraction=1.0, max_pending_legs=0))
    s1 = _opportunity_books("s1")
    strat.seed_book_history(m, *s1, now_ts)
    first = strat.on_books(m, *s1, now_ts)
    assert len(first) == 1
    intent, info = first[0]
    strat.note_first_leg_submitted(info["market_key"])

    strat.state.last_hash[m.key()] = "stale"
    assert strat.on_books(m, *_opportunity_books("s2"), now_ts) == []

    # Ambiguous ack: the order may already be live. Keep the lock.
    strat.on_rejected(info, intent, reason="success=True without fill size/status; not booking a fill")
    strat.state.last_hash[m.key()] = "stale"
    assert strat.on_books(m, *_opportunity_books("s3"), now_ts) == []

    # A definite precheck / hard reject releases the lock so a later book may retry.
    strat.on_rejected(info, intent, reason="PRE_CHECK 买入名义额低于 $1（0.8）")
    strat.state.last_hash[m.key()] = "stale"
    s4 = _opportunity_books("s4")
    retry = strat.on_books(m, *s4, now_ts)
    assert len(retry) == 1
    assert retry[0][1]["kind"] == "first_leg"


def test_definite_fak_zero_fill_releases_first_leg_lock():
    """Definite FAK / cancelled zeros release the submitted lock; an ambiguous ack does not."""
    m = _market()
    now_ts = 100
    strat = ArbStrategy(_cfg(starting_cash=100, size_fraction=1.0, max_pending_legs=1))
    s1 = _opportunity_books("z1")
    strat.seed_book_history(m, *s1, now_ts)
    first = strat.on_books(m, *s1, now_ts)
    assert len(first) == 1
    intent, info = first[0]
    key = info["market_key"]

    # Ambiguous success=True may still be live at the exchange. Keep the lock.
    strat.note_first_leg_submitted(key)
    strat.on_rejected(info, intent, reason="success=True without fill size/status; not booking a fill")
    assert key in strat._first_leg_submitted
    assert strat.has_open_first_leg_risk(key) is True
    strat.state.last_hash[m.key()] = "stale"
    assert strat.on_books(m, *_opportunity_books("z-amb"), now_ts) == []

    definite_reasons = (
        "status=unfilled",
        "filled_size=0",
        "filled_size=0.0",
        "no orders found to match",
        "status=canceled",
    )
    for reason in definite_reasons:
        strat.note_first_leg_submitted(key)
        strat.on_rejected(info, intent, reason=reason)
        assert key not in strat._first_leg_submitted, reason
        assert strat.has_open_first_leg_risk(key) is False, reason

    # After a definite zero, a later book may try a new first leg.
    strat.state.last_hash[m.key()] = "stale"
    retry = strat.on_books(m, *_opportunity_books("z-retry"), now_ts)
    assert len(retry) == 1
    assert retry[0][1]["kind"] == "first_leg"
