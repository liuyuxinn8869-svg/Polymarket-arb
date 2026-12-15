"""重启库存恢复的两条补充修复。

1. 从单边库存补回来的挂单腿沿用原来的开仓时间（状态文件里的 leg_opened_at），
   撤腿超时不从重启时刻重新算。
2. 两侧都有库存但数量不等（例如 5 vs 2）且挂单腿丢失时，只把未配对余量
   恢复为只撤腿（unwind-only）的挂单腿，已配对部分不动。

全部离线：不连账户、不下单、不发链上交易。
"""
from __future__ import annotations

import json
import time
from pathlib import Path
from types import SimpleNamespace

from arb_strategy import ArbStrategy, PendingLeg
from execution import OrderIntent, Side
from polymarket_arb_paper.books import Book
from polymarket_arb_paper.fees import d
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.timeutil import fmt, from_unix


def _cfg(**kwargs):
    base = dict(
        dry_run=True,
        starting_cash=100,
        size_fraction=0.05,
        entry_guard_sec=45,
        max_pending_legs=1,
        max_position_per_market=20,
        max_daily_exposure=100,
        min_price=0.01,
        max_price=0.99,
        max_orders_per_minute=0,
        min_net_edge=0.02,
        min_lock_edge=0.002,
        pending_timeout_sec=20,
        unwind_max_slip=0.05,
        market_allowlist="btc,eth",
        daily_loss_limit=5,
        hold_to_settlement=False,
    )
    base.update(kwargs)
    return SimpleNamespace(**base)


def _market(asset="eth", **kwargs) -> Market:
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


class _FailMerge:
    def merge_positions(self, **kwargs):
        return {"ok": False, "error": "Builder API Key required", "shares": None}


def _book_first_leg(strat, key, side="Up", shares="6", price="0.40"):
    other = "Down" if side == "Up" else "Up"
    token = "up-token" if side == "Up" else "down-token"
    intent = OrderIntent(token_id=token, side=Side.BUY, price=float(price), size=float(shares),
                         kind="first_leg", fak=True)
    strat.on_filled(
        {"kind": "first_leg", "market_key": key, "filled_side": side,
         "other_side": other, "shares": str(shares), "price": str(price), "fee": "0"},
        intent, filled_size=float(shares), taking_amount=float(shares),
        making_amount=float(d(price) * d(shares)),
    )


def _drop_pending(path: Path) -> dict:
    """Simulate a saved state where the pending leg was lost but inventory stayed."""
    raw = json.loads(path.read_text(encoding="utf-8"))
    raw["pending"] = {}
    path.write_text(json.dumps(raw, indent=2), encoding="utf-8")
    return raw


# =====================================================================
# 1. 单边库存补回的挂单腿沿用原来的开仓时间
# =====================================================================

def test_saved_state_records_pending_opened_at(tmp_path: Path):
    strat = ArbStrategy(_cfg())
    key = "eth-15m:one"
    _book_first_leg(strat, key)
    path = tmp_path / "arb_state.json"
    strat.save_state(path=str(path))
    raw = json.loads(path.read_text(encoding="utf-8"))
    assert raw["leg_opened_at"][key] == strat.state.pending[key].opened_at


def test_rebuilt_one_sided_pending_reuses_original_opened_at(tmp_path: Path):
    key = "eth-15m:one"
    strat = ArbStrategy(_cfg())
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token"}
    _book_first_leg(strat, key, "Up", "10", "0.40")
    original = time.time() - 3600  # 一小时前开的腿
    strat.state.pending[key].opened_at = original
    path = tmp_path / "arb_state.json"
    strat.save_state(path=str(path))
    raw = _drop_pending(path)
    assert raw["leg_opened_at"][key] == original

    before = time.time()
    again = ArbStrategy.load(_cfg(), path=str(path))
    p = again.state.pending[key]
    assert p.filled_side == "Up"
    assert p.shares == d("10")
    assert p.opened_at == original
    assert p.opened_at < before - 3000


def test_rebuilt_one_sided_pending_hard_cap_counts_from_original_open(tmp_path: Path):
    """价差还在、能补腿：原腿已过 30 秒硬上限，重启后应按原开仓时间强制撤腿；
    若从重启时刻重新计时，则会继续补第二腿。"""
    key = "eth-15m:one"
    strat = ArbStrategy(_cfg())
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token"}
    _book_first_leg(strat, key, "Up", "10", "0.40")
    strat.state.pending[key].opened_at = time.time() - 3600
    path = tmp_path / "arb_state.json"
    strat.save_state(path=str(path))
    _drop_pending(path)

    again = ArbStrategy.load(_cfg(hold_to_settlement=False), path=str(path))
    p = again.state.pending[key]
    m = _market()
    up = _book("up-token", asks=[("0.41", "100")], bids=[("0.40", "100")], hash_="hu")
    down = _book("down-token", asks=[("0.50", "100")], bids=[("0.49", "100")], hash_="hd")
    # 同一张盘口，若按“刚开仓”计时，应补第二腿（对照组）。
    fresh = again._complete_or_unwind(m, up, down, p, now_ts=p.opened_at + 1)
    assert fresh and fresh[0][1]["kind"] == "second_leg"
    intents = again._complete_or_unwind(m, up, down, p, now_ts=time.time())
    assert intents and intents[0][1]["kind"] == "unwind"


def test_rebuilt_one_sided_pending_without_saved_time_falls_back_to_now(tmp_path: Path):
    """旧状态文件没有 leg_opened_at：仍按重启时刻计时（已知限制）。"""
    key = "eth-15m:one"
    strat = ArbStrategy(_cfg())
    strat.ledger.buy(key, "Up", d("10"), d("0.40"), d("0"))
    path = tmp_path / "arb_state.json"
    strat.save_state(path=str(path))
    raw = json.loads(path.read_text(encoding="utf-8"))
    raw.pop("leg_opened_at", None)
    raw["pending"] = {}
    path.write_text(json.dumps(raw), encoding="utf-8")
    before = time.time()
    again = ArbStrategy.load(_cfg(), path=str(path))
    assert again.state.pending[key].opened_at >= before


def test_persisted_pending_leg_keeps_its_own_opened_at(tmp_path: Path):
    """挂单腿本身已持久化时，仍以它自己的 opened_at 为准。"""
    key = "eth-15m:one"
    strat = ArbStrategy(_cfg())
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token"}
    _book_first_leg(strat, key, "Up", "10", "0.40")
    original = time.time() - 1200
    strat.state.pending[key].opened_at = original
    path = tmp_path / "arb_state.json"
    strat.save_state(path=str(path))
    raw = json.loads(path.read_text(encoding="utf-8"))
    raw["leg_opened_at"][key] = original - 999  # 故意写一个不同的值
    path.write_text(json.dumps(raw), encoding="utf-8")
    again = ArbStrategy.load(_cfg(), path=str(path))
    assert again.state.pending[key].opened_at == original


def test_leg_opened_at_pruned_when_market_flat(tmp_path: Path):
    key = "eth-15m:one"
    strat = ArbStrategy(_cfg())
    _book_first_leg(strat, key, "Up", "10", "0.40")
    strat.state.pending.pop(key)
    pos = strat.ledger.positions[key]
    strat.ledger.sell(key, "Up", pos.up, d("0.40"), d("0"))
    path = tmp_path / "arb_state.json"
    strat.save_state(path=str(path))
    raw = json.loads(path.read_text(encoding="utf-8"))
    assert key not in raw["leg_opened_at"]


# =====================================================================
# 2. 两侧不等库存：只恢复未配对余量，且只撤腿
# =====================================================================

def _unequal_live_state(tmp_path: Path, *, up="5", down="2", up_cost="2.00",
                        down_cost="1.10", keep_pending=False) -> tuple[Path, str]:
    key = "eth-15m:unequal"
    cfg = _cfg(dry_run=False)
    strat = ArbStrategy(cfg)
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token", "condition_id": "0xcond"}
    pos = strat.ledger._pos(key)
    pos.up, pos.down = d(up), d(down)
    pos.up_cost, pos.down_cost = d(up_cost), d(down_cost)
    path = tmp_path / "arb_state.json"
    strat.save_state(path=str(path))
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not keep_pending:
        raw["pending"] = {}
    path.write_text(json.dumps(raw), encoding="utf-8")
    return path, key


def _load_live(path: Path) -> ArbStrategy:
    strat = ArbStrategy.load(_cfg(dry_run=False), path=str(path))
    strat.bind_position_ops(_FailMerge())
    return strat


def test_restart_unequal_both_sides_restores_excess_unwind_only(tmp_path: Path):
    path, key = _unequal_live_state(tmp_path, up="5", down="2")
    strat = _load_live(path)
    pos = strat.ledger.positions[key]
    assert pos.up == d("5") and pos.down == d("2")  # 已配对部分不动
    p = strat.state.pending[key]
    assert p.unwind_only is True
    assert p.filled_side == "Up"
    assert p.other_side == "Down"
    assert p.shares == d("3")
    assert p.entry_price == d("0.40")
    assert p.token_id == "up-token"


def test_restart_unequal_down_bigger_restores_down_excess(tmp_path: Path):
    path, key = _unequal_live_state(tmp_path, up="2", down="5", up_cost="0.80", down_cost="2.75")
    strat = _load_live(path)
    p = strat.state.pending[key]
    assert p.unwind_only is True
    assert p.filled_side == "Down"
    assert p.shares == d("3")
    assert p.entry_price == d("0.55")
    assert p.token_id == "down-token"


def test_restart_equal_both_sides_does_not_restore_pending(tmp_path: Path):
    path, key = _unequal_live_state(tmp_path, up="5", down="5", down_cost="2.75")
    strat = _load_live(path)
    assert key not in strat.state.pending


def test_restored_excess_never_buys_second_leg_and_unwinds_only_excess(tmp_path: Path):
    path, key = _unequal_live_state(tmp_path, up="5", down="2")
    strat = _load_live(path)
    p = strat.state.pending[key]
    m = _market()

    class _M:
        def key(self):
            return key
        title = m.title
        accepting_orders = True
        fee_rate = m.fee_rate
        fee_exponent = m.fee_exponent
        fee_schedule_missing = False
        up_token = "up-token"
        down_token = "down-token"
        tick_size = m.tick_size
        min_order_size = m.min_order_size
        outcome_prices = None

    # Down 很便宜，若不是 unwind-only 可能会去补腿；这里不得补。
    up = _book("up-token", asks=[("0.41", "100")], bids=[("0.40", "100")], hash_="xu")
    down = _book("down-token", asks=[("0.10", "100")], bids=[("0.09", "100")], hash_="xd")
    intents = strat.on_books(_M(), up, down, now_ts=time.time())
    assert all(info["kind"] != "second_leg" for _, info in intents)
    assert intents and intents[0][1]["kind"] == "unwind"
    intent, info = intents[0]
    assert intent.side == Side.SELL
    assert intent.token_id == "up-token"
    assert d(info["shares"]) == d("3")
    pos = strat.ledger.positions[key]
    assert pos.up == d("5") and pos.down == d("2")


def test_live_overfill_pending_lost_then_restart_restores_excess(tmp_path: Path):
    """实盘 merge 失败 + 第二腿超填 6 → 8：余量挂单腿丢失后重启，恢复 2 份只撤腿。"""
    key = "eth-5m:merge-fail-excess"
    cfg = _cfg(dry_run=False)
    strat = ArbStrategy(cfg)
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token", "condition_id": "0xcond"}
    strat.bind_position_ops(_FailMerge())
    _book_first_leg(strat, key, "Up", "6", "0.40")
    second = OrderIntent(token_id="down-token", side=Side.BUY, price=0.55, size=6,
                         kind="second_leg", fak=True)
    strat.on_filled(
        {"kind": "second_leg", "market_key": key, "other_side": "Down",
         "shares": "6", "price": "0.55", "fee": "0"},
        second, filled_size=8, taking_amount=8, making_amount=4.40,
    )
    live_pending = strat.state.pending[key]
    assert live_pending.unwind_only is True and live_pending.shares == d("2")
    original = time.time() - 600
    live_pending.opened_at = original
    path = tmp_path / "arb_state.json"
    strat.save_state(path=str(path))
    _drop_pending(path)

    again = ArbStrategy.load(cfg, path=str(path))
    again.bind_position_ops(_FailMerge())
    pos = again.ledger.positions[key]
    assert pos.up == d("6") and pos.down == d("8")
    p = again.state.pending[key]
    assert p.unwind_only is True
    assert p.filled_side == "Down"
    assert p.shares == d("2")
    assert p.entry_price == d("0.55")
    assert p.opened_at == original


def test_unequal_both_sides_with_persisted_pending_is_not_overwritten(tmp_path: Path):
    path, key = _unequal_live_state(tmp_path, up="5", down="2")
    raw = json.loads(path.read_text(encoding="utf-8"))
    raw["pending"] = {key: PendingLeg(
        market_key=key, filled_side="Up", other_side="Down", shares=d("3"),
        entry_price=d("0.40"), entry_fee=d("0"), opened_at=123.0,
        token_id="up-token", unwind_only=True).as_dict()}
    path.write_text(json.dumps(raw), encoding="utf-8")
    strat = _load_live(path)
    p = strat.state.pending[key]
    assert p.opened_at == 123.0
    assert p.shares == d("3")
    assert p.unwind_only is True
