"""FAK 反逆选择改造 + 对账 + 风控收紧的专项测试。"""
from __future__ import annotations

import time
from decimal import Decimal
from types import SimpleNamespace

import pytest

from polymarket_arb_paper.books import Book
from polymarket_arb_paper.fees import d, residual_after_fees, taker_fee
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.simulator import hash_pair
from polymarket_arb_paper.timeutil import fmt, from_unix

from arb_strategy import ArbStrategy, PendingLeg
from execution import OrderIntent, Side, interpret_execution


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
        min_net_edge=0.02,
        pending_timeout_sec=20,
        unwind_max_slip=0.05,
        market_allowlist="btc,eth",
        daily_loss_limit=5,
        reconcile_sec=120,
    )
    base.update(kwargs)
    return SimpleNamespace(**base)


def _market(asset="eth", fee_rate="0.01", end_unix=10_000) -> Market:
    return Market(
        tf="15m",
        asset=asset,
        slug=f"{asset}-updown-15m-test",
        title=f"{asset} Up or Down test",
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


def _pending(key="eth-15m:t", shares="10", side="Up", price="0.40",
             fee="0.01", opened_at=1000.0, token="up-token") -> PendingLeg:
    return PendingLeg(
        market_key=key, filled_side=side,
        other_side="Down" if side == "Up" else "Up",
        shares=d(shares), entry_price=d(price), entry_fee=d(fee),
        opened_at=opened_at, token_id=token,
    )


# ---------- 第一层：入场门槛与 FAK ----------

def test_entry_blocked_when_edge_too_thin():
    """gross gap 0.01 的薄机会：扣费净残余 < min_net_edge × 份额，不开仓。"""
    m = _market()
    strat = ArbStrategy(_cfg())
    up = _book("up-token", asks=[("0.49", "50")], bids=[("0.48", "50")], hash_="u1")
    down = _book("down-token", asks=[("0.50", "50")], bids=[("0.49", "50")], hash_="d1")
    assert strat.on_books(m, up, down, 100) == []


def test_entry_fak_when_edge_sufficient(capsys):
    """入场按缓冲后净边缘判断，且边缘须持续达标；达标后产出 FAK 第一腿，封顶价=看到的卖一，绝不追价。"""
    m = _market()
    # gross gap 0.03：扣掉第二腿 0.01 滑点缓冲后每股只剩 0.015 < 0.02，即使持续观察也不开仓。
    thin = ArbStrategy(_cfg())
    up_thin = _book("up-token", asks=[("0.48", "50")], bids=[("0.47", "50")], hash_="u2")
    down_thin = _book("down-token", asks=[("0.49", "50")], bids=[("0.48", "50")], hash_="d2")
    thin.seed_book_history(m, up_thin, down_thin, 100)
    assert thin.on_books(m, up_thin, down_thin, 100) == []
    assert "净边缘不足" in capsys.readouterr().out

    # 卖一 0.47/0.49：缓冲后边缘足够，但第一次观察还没持续 2.5 秒，不开仓。
    strat = ArbStrategy(_cfg())
    up = _book("up-token", asks=[("0.47", "50")], bids=[("0.46", "50")], hash_="u2b")
    down = _book("down-token", asks=[("0.49", "50")], bids=[("0.48", "50")], hash_="d2b")
    assert strat.on_books(m, up, down, 100) == []
    assert "边缘未持续" in capsys.readouterr().out

    # 同样的盘口持续观察满窗口后，才产出 FAK 第一腿。
    strat = ArbStrategy(_cfg())
    strat.seed_book_history(m, up, down, 100)
    intents = strat.on_books(m, up, down, 100)
    assert len(intents) == 1
    intent, info = intents[0]
    assert info["kind"] == "first_leg"
    assert intent.fak is True
    assert intent.max_price == pytest.approx(0.47)   # 两侧挂单量相同，取 Up
    assert intent.price == pytest.approx(0.47)
    tm = strat.state.token_map[m.key()]
    assert tm["Up"] == "up-token" and tm["Down"] == "down-token"


def test_allowlist_blocks_other_assets():
    m = _market(asset="sol")
    strat = ArbStrategy(_cfg(market_allowlist="btc,eth"))
    up = _book("up-token", asks=[("0.40", "50")], bids=[("0.39", "50")], hash_="u3")
    down = _book("down-token", asks=[("0.40", "50")], bids=[("0.39", "50")], hash_="d3")
    assert strat.on_books(m, up, down, 100) == []


def test_empty_allowlist_allows_all():
    """白名单为空时不按币种拦截；但仍要满足边缘持续观察，达标后 sol 也能开第一腿。"""
    m = _market(asset="sol")
    strat = ArbStrategy(_cfg(market_allowlist=""))
    assert strat.market_allowed(m) is True
    up = _book("up-token", asks=[("0.40", "50")], bids=[("0.39", "50")], hash_="u4")
    down = _book("down-token", asks=[("0.40", "50")], bids=[("0.39", "50")], hash_="d4")
    assert strat.on_books(m, up, down, 100) == []      # 第一次观察：边缘未持续
    seeded = ArbStrategy(_cfg(market_allowlist=""))
    seeded.seed_book_history(m, up, down, 100)
    intents = seeded.on_books(m, up, down, 100)
    assert len(intents) == 1
    assert intents[0][1]["kind"] == "first_leg"

    blocked = ArbStrategy(_cfg(market_allowlist="btc,eth"))
    blocked.seed_book_history(m, up, down, 100)
    assert blocked.on_books(m, up, down, 100) == []    # 有白名单时 sol 仍被拦


def test_hedge_failure_blocks_new_first_leg_in_window():
    """旧的「每市场每日尝试上限」已移除；现在限制同一窗口重复开仓的是对冲失败标记。

    第一腿 FAK 未成交可以再试；一旦该窗口对冲失败（补不上/撤腿），本窗口不再开新的第一腿。
    """
    m = _market()
    strat = ArbStrategy(_cfg(max_market_attempts_per_day=2))   # 旧配置项，现已不读取
    for i in range(3):
        up = _book("up-token", asks=[("0.40", "50")], bids=[("0.39", "50")], hash_=f"ua{i}")
        down = _book("down-token", asks=[("0.45", "50")], bids=[("0.44", "50")], hash_=f"da{i}")
        strat.seed_book_history(m, up, down, 100 + i)
        intents = strat.on_books(m, up, down, 100 + i)
        assert len(intents) == 1 and intents[0][1]["kind"] == "first_leg"
        # 第一腿 FAK 未成交：不记账、不留下挂单腿
        strat.on_rejected(intents[0][1], intents[0][0], reason="no orders found to match")
        assert m.key() not in strat.state.pending
    assert strat.entry_blocked_after_hedge_fail(m.key()) is False

    strat.note_hedge_failed(m.key(), "测试：对冲失败")
    up = _book("up-token", asks=[("0.40", "50")], bids=[("0.39", "50")], hash_="ua9")
    down = _book("down-token", asks=[("0.45", "50")], bids=[("0.44", "50")], hash_="da9")
    strat.seed_book_history(m, up, down, 110)
    assert strat.on_books(m, up, down, 110) == []   # 对冲失败后本窗口不再开第一腿


def test_daily_loss_limit_halts_entries():
    m = _market()
    strat = ArbStrategy(_cfg(daily_loss_limit=5))
    assert strat._daily_loss_halted() is False
    strat.ledger.realized_pnl = d("-6")   # 当日已亏 6 > 上限 5
    assert strat._daily_loss_halted() is True
    up = _book("up-token", asks=[("0.40", "50")], bids=[("0.39", "50")], hash_="u5")
    down = _book("down-token", asks=[("0.40", "50")], bids=[("0.39", "50")], hash_="d5")
    assert strat.on_books(m, up, down, 100) == []


# ---------- 第一层：第二腿价格保证 ----------

def test_second_leg_max_price_guarantees_lock():
    """第二腿 FAK 的 max_price 必须保证：任何 <= 该价的成交都锁定正的扣费残余。

    对侧卖档深度 50，满足第二腿深度要求（份额 × 1.5）。
    """
    m = _market()
    strat = ArbStrategy(_cfg())
    p = _pending(shares="14", side="Down", price="0.35", token="down-token")
    strat.state.pending[p.market_key] = p
    strat.ledger.buy(p.market_key, "Down", p.shares, p.entry_price, p.entry_fee)
    up = _book("up-token", asks=[("0.63", "50")], bids=[("0.62", "20")], hash_="u6")
    down = _book("down-token", asks=[("0.36", "20")], bids=[("0.35", "20")], hash_="d6")

    intents = strat._complete_or_unwind(m, up, down, p, 1005)
    assert len(intents) == 1
    intent, info = intents[0]
    assert info["kind"] == "second_leg"
    assert intent.fak is True
    # 生产环境里执行层会把封顶价再向下对齐到 tick 网格（0.01），按对齐后的价格验证：
    # 任何 <= 该价的成交都锁定正的扣费残余
    from decimal import ROUND_DOWN
    bound = d(intent.max_price)
    bound = (bound / m.tick_size).to_integral_value(rounding=ROUND_DOWN) * m.tick_size
    assert bound >= d("0.63")
    worst_px = min(bound, d("0.5"))
    worst_fee = taker_fee(p.shares, worst_px, m.fee_rate, m.fee_exponent)
    worst_residual = p.shares - (p.shares * p.entry_price + p.entry_fee
                                 + p.shares * bound + worst_fee)
    assert worst_residual > 0   # 第二腿只在扣费后残余严格为正时才发


def test_second_leg_expensive_ask_unwinds_instead():
    """另一边卖价贵到无法锁定残余：放弃补腿，改 FAK 撤腿。

    撤腿第一次贴着买一挂下限价（滑点阶梯从 0 开始），不预先让出 0.05；
    下限价不得低于含往返 taker 费的入场价保护地板。
    """
    m = _market()
    strat = ArbStrategy(_cfg())
    p = _pending(shares="14", side="Down", price="0.35", token="down-token")
    strat.state.pending[p.market_key] = p
    strat.ledger.buy(p.market_key, "Down", p.shares, p.entry_price, p.entry_fee)
    up = _book("up-token", asks=[("0.70", "20")], bids=[("0.69", "20")], hash_="u7")
    down = _book("down-token", asks=[("0.36", "20")], bids=[("0.33", "20")], hash_="d7")

    intents = strat._complete_or_unwind(m, up, down, p, 1005)
    assert len(intents) == 1
    intent, info = intents[0]
    assert info["kind"] == "unwind"
    assert intent.side == Side.SELL
    assert intent.fak is True
    assert intent.min_price == pytest.approx(0.33)   # 首档贴买一，不预先让价
    hard = strat._unwind_entry_floor(
        p.entry_price, shares=p.shares, entry_fee=p.entry_fee, market=m,
    )
    assert hard is not None
    assert d(intent.min_price) >= hard               # 不砸穿含费保护地板
    assert d(intent.min_price) >= p.entry_price - d(strat._unwind_slip_cap())


def test_timeout_forces_unwind_even_when_completion_profitable():
    """软超时 20 秒只管补不上第二腿的挂单腿；补腿仍有利时等到硬上限 30 秒才强制撤腿。"""
    m = _market()
    strat = ArbStrategy(_cfg())
    p = _pending(shares="14", side="Down", price="0.35", opened_at=1000.0, token="down-token")
    strat.state.pending[p.market_key] = p
    strat.ledger.buy(p.market_key, "Down", p.shares, p.entry_price, p.entry_fee)
    up = _book("up-token", asks=[("0.60", "20")], bids=[("0.59", "20")], hash_="u8")
    down = _book("down-token", asks=[("0.36", "20")], bids=[("0.34", "20")], hash_="d8")

    intents = strat._complete_or_unwind(m, up, down, p, 1021)   # age=21 > 20
    assert len(intents) == 1
    intent, info = intents[0]
    assert info["kind"] == "unwind"
    # 这里对侧卖档只有 20，低于 14 × 1.5 的深度要求，第二腿补不上，所以软超时后撤腿。
    assert "超过常规等待仍无法补腿" in intent.reason

    # 补腿仍有利可图且深度足够：过了软超时 20 秒仍补腿，不撤。
    alive = ArbStrategy(_cfg())
    q = _pending(shares="14", side="Down", price="0.35", opened_at=1000.0, token="down-token")
    alive.state.pending[q.market_key] = q
    alive.ledger.buy(q.market_key, "Down", q.shares, q.entry_price, q.entry_fee)
    up_deep = _book("up-token", asks=[("0.60", "50")], bids=[("0.59", "20")], hash_="u8b")
    intents = alive._complete_or_unwind(m, up_deep, down, q, 1021)
    assert len(intents) == 1 and intents[0][1]["kind"] == "second_leg"

    # 到硬上限 30 秒：即使补腿有利也强制撤腿。
    intents = alive._complete_or_unwind(m, up_deep, down, q, 1031)
    assert len(intents) == 1
    intent, info = intents[0]
    assert info["kind"] == "unwind"
    assert "硬上限" in intent.reason


def test_aged_leg_reevaluates_without_book_change():
    """盘口没变但挂单腿已老：on_books 也要重新评估（强制撤腿不能干等盘口变化）。"""
    m = _market()
    strat = ArbStrategy(_cfg())
    p = _pending(key=m.key(), shares="14", side="Down", price="0.35", opened_at=1000.0, token="down-token")
    strat.state.pending[p.market_key] = p
    strat.ledger.buy(p.market_key, "Down", p.shares, p.entry_price, p.entry_fee)
    up = _book("up-token", asks=[("0.60", "20")], bids=[("0.59", "20")], hash_="u9")
    down = _book("down-token", asks=[("0.36", "20")], bids=[("0.34", "20")], hash_="d9")
    strat.state.last_hash[m.key()] = hash_pair(up, down)

    assert strat.on_books(m, up, down, 1010) == []    # age=10，未超时，同盘口不重评
    intents = strat.on_books(m, up, down, 1030)       # age=30，超时，同盘口也重评
    assert len(intents) == 1
    assert intents[0][1]["kind"] == "unwind"


def test_cooldown_throttles_repeated_second_leg():
    """旧的发单冷却已移除；现在的节流发生在补腿/撤腿被拒（无对手盘）之后，冷却 2 秒。"""
    m = _market()
    strat = ArbStrategy(_cfg())
    p = _pending(shares="14", side="Down", price="0.35", token="down-token")
    strat.state.pending[p.market_key] = p
    strat.ledger.buy(p.market_key, "Down", p.shares, p.entry_price, p.entry_fee)
    up = _book("up-token", asks=[("0.60", "50")], bids=[("0.59", "20")], hash_="u10")
    down = _book("down-token", asks=[("0.36", "20")], bids=[("0.35", "20")], hash_="d10")

    first = strat._complete_or_unwind(m, up, down, p, 1005)
    assert len(first) == 1 and first[0][1]["kind"] == "second_leg"
    strat.on_rejected(first[0][1], first[0][0], reason="no orders found to match", now_ts=1005.05)
    assert strat._complete_or_unwind(m, up, down, p, 1005.1) == []   # 被拒后 2 秒内不再发
    assert strat._complete_or_unwind(m, up, down, p, 1006.9) == []
    retry = strat._complete_or_unwind(m, up, down, p, 1007.1)        # 冷却结束后可再试
    assert len(retry) == 1 and retry[0][1]["kind"] == "second_leg"
    assert p.market_key in strat.state.pending


# ---------- 第二层：交易所对账 ----------

def test_reconcile_shrinks_pending_leg_to_exchange_size():
    """账本仍有该腿库存时，交易所份额偏少不收缩、不核销（等官方 1/0）；
    只有账本已平、交易所仍有少量份额时，空挂单腿才缩到交易所份额。"""
    m = _market()
    strat = ArbStrategy(_cfg())
    p = _pending(shares="6.89", side="Up", price="0.45", opened_at=100.0, token="up-token")
    strat.state.pending[p.market_key] = p
    strat.ledger.buy(p.market_key, "Up", p.shares, p.entry_price, p.entry_fee)
    strat.state.token_map[p.market_key] = {"Up": "up-token", "Down": "down-token"}

    msgs = strat.reconcile_with_exchange({"up-token": 6.0, "down-token": 0.0}, None, now_ts=200.0)
    assert p.shares == d("6.89")                       # 账本仍持有 6.89，不按快照收缩
    assert strat.ledger.positions[p.market_key].up == d("6.89")
    assert any("暂不核销" in m_ for m_ in msgs)

    up = _book("up-token", asks=[("0.50", "50")], bids=[("0.49", "50")], hash_="u11")
    down = _book("down-token", asks=[("0.50", "50")], bids=[("0.49", "50")], hash_="d11")
    intents = strat._complete_or_unwind(m, up, down, p, 200)
    assert intents and intents[0][0].size == pytest.approx(6.89)

    flat = ArbStrategy(_cfg())
    q = _pending(shares="6.89", side="Up", price="0.45", opened_at=100.0, token="up-token")
    flat.state.pending[q.market_key] = q               # 账本没有这 6.89 份
    flat.reconcile_with_exchange({"up-token": 5.0}, None, now_ts=200.0)
    assert flat.state.pending[q.market_key].shares == d("5.0")


def test_reconcile_removes_phantom_leg_after_grace():
    strat = ArbStrategy(_cfg())
    p = _pending(shares="6.89", side="Up", opened_at=100.0, token="up-token")
    strat.state.pending[p.market_key] = p
    msgs = strat.reconcile_with_exchange({"up-token": 0.0}, None, now_ts=200.0)
    assert p.market_key not in strat.state.pending
    assert any("移除空挂单腿" in m_ for m_ in msgs)


def test_reconcile_respects_recent_fill_grace():
    """刚成交 30 秒（链上结算延迟窗口内）：不用交易所快照收缩，防止误杀刚买的货。"""
    strat = ArbStrategy(_cfg())
    p = _pending(shares="6.89", side="Up", opened_at=100.0, token="up-token")
    strat.state.pending[p.market_key] = p
    strat._recent_fill_ts[p.market_key] = 170.0   # 30 秒前刚有成交
    msgs = strat.reconcile_with_exchange({"up-token": 0.0}, None, now_ts=200.0)
    assert p.market_key in strat.state.pending    # 宽限期内不动
    assert p.shares == d("6.89")


def test_reconcile_writes_off_vanished_position():
    """交易所份额少于账本、官方结果未到 1/0：不核销、不覆盖账本现金；
    单边库存恢复为挂单腿。官方 1/0 且份额已离开交易所后，才按结算入账。"""
    strat = ArbStrategy(_cfg())
    key = "eth-15m:gone"
    strat.ledger.buy(key, "Up", d("10"), d("0.50"), d("0.01"))
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token"}
    cash_before = strat.ledger.cash
    msgs = strat.reconcile_with_exchange({"up-token": 4.0}, 88.5, now_ts=1000.0)
    pos = strat.ledger.positions.get(key)
    assert pos is not None and pos.up == d("10")       # 官方未结算，不核销
    assert any("暂不核销" in m_ for m_ in msgs)
    assert strat.ledger.cash == cash_before            # 不用交易所现金覆盖账本
    assert strat._exchange_cash == d("88.5")
    assert key in strat.state.pending                  # 单边库存恢复为挂单腿
    assert strat.state.pending[key].filled_side == "Up"

    strat.reconcile_with_exchange(
        {"up-token": 0.0, "down-token": 0.0}, 88.5, now_ts=1100.0,
        resolutions={key: ("1", "0")},
    )
    assert key not in strat.ledger.positions           # 官方 1/0 后按结算处理
    assert strat.ledger.cash == cash_before + d("10")  # 赢家每份兑 1


def test_effective_cash_uses_exchange_floor():
    """可用现金：空跑只看账本；实盘取账本与交易所的较小值，交易所现金未知时按 0。"""
    strat = ArbStrategy(_cfg())                          # dry_run=True
    assert strat.available_cash() == strat.ledger.cash
    strat.reconcile_with_exchange(None, 42.0, now_ts=1000.0)
    assert strat.available_cash() == strat.ledger.cash   # 空跑不受交易所现金影响

    live = ArbStrategy(_cfg(dry_run=False))
    assert live.available_cash() == d("0")               # 实盘交易所现金未知：fail-closed
    live.reconcile_with_exchange(None, 42.0, now_ts=1000.0)
    assert live.available_cash() == d("42.0")            # 交易所更少：用交易所的
    live.reconcile_with_exchange(None, 999.0, now_ts=1001.0)
    assert live.available_cash() == live.ledger.cash     # 交易所更多：仍按账本（保守）


# ---------- 成交记账：FAK 不封顶 ----------

def test_fak_overfill_booked_honestly():
    """FAK 市价买入按金额成交，价格改善多拿的份额如实记账（否则撤腿又遇'余额不足'）。"""
    strat = ArbStrategy(_cfg())
    info = {"kind": "first_leg", "market_key": "eth-15m:of", "filled_side": "Up",
            "other_side": "Down", "shares": "5", "price": "0.40", "fee": "0.01"}
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=5, kind="first_leg", fak=True)
    strat.on_filled(info, intent, filled_size=6.25)
    p = strat.state.pending["eth-15m:of"]
    assert p.shares == d("6.25")
    pos = strat.ledger.positions["eth-15m:of"]
    assert pos.up == d("6.25")


def test_interpret_fak_buy_uses_taking_amount_no_cap():
    intent = OrderIntent(token_id="t", side=Side.BUY, price=0.5, size=6.0, fak=True)
    resp = {"ok": True, "status": "matched", "taking_amount": "6.5", "making_amount": "3.0", "fak": True}
    fill = interpret_execution(resp, intent)
    assert fill.filled and fill.filled_size == pytest.approx(6.5)   # FAK 不封顶
    resp2 = {"ok": True, "status": "matched", "filled_size": 6.5}   # 限价单仍封顶
    fill2 = interpret_execution(resp2, intent)
    assert fill2.filled and fill2.filled_size == pytest.approx(6.5)   # 超填同样按实际份额记账


def test_interpret_fak_rejection_passthrough():
    intent = OrderIntent(token_id="t", side=Side.BUY, price=0.5, size=6.0, fak=True)
    resp = {"ok": False, "code": "fak_not_filled",
            "message": "no orders found to match with FAK order"}
    fill = interpret_execution(resp, intent)
    assert not fill.filled
    assert fill.filled_size == 0
    assert fill.reason == "no orders found to match"
    from execution import is_definite_zero_fill_reason
    assert is_definite_zero_fill_reason(fill.reason) is True


def test_first_leg_rejection_not_counted_toward_cap():
    """第一腿被拒不记账、不留挂单腿、不记对冲失败。

    连续拒绝计数已移除。明确未成交时释放「已提交第一腿」锁，允许再试；
    回报含糊（可能已在交易所挂着）时保留锁，防止叠开第一腿。
    """
    strat = ArbStrategy(_cfg())
    key = "eth-15m:rj"
    info = {"kind": "first_leg", "market_key": key}
    intent = OrderIntent(token_id="t", side=Side.BUY, price=0.5, size=6.0, kind="first_leg", fak=True)
    assert not hasattr(strat, "_rejects")
    for _ in range(3):
        strat.note_first_leg_submitted(key)
        strat.on_rejected(info, intent, reason="no orders found to match")
        assert key not in strat._first_leg_submitted
    assert key not in strat.state.pending
    assert strat.ledger.positions.get(key) is None
    assert strat.entry_blocked_after_hedge_fail(key) is False

    strat.note_first_leg_submitted(key)
    strat.on_rejected(info, intent, reason="ambiguous ack")
    assert key in strat._first_leg_submitted
    assert strat.has_open_first_leg_risk(key) is True


# ---------- 运维：单实例锁 ----------

def test_single_instance_lock(tmp_path):
    main = pytest.importorskip("main")
    lock = main.acquire_instance_lock(str(tmp_path / ".bot.lock"))
    assert lock is not None
    # 第二个实例拿不到锁（返回 None），由启动流程拒绝退出，不结束已有进程
    assert main.acquire_instance_lock(str(tmp_path / ".bot.lock")) is None
    lock.release()
    # 锁释放后可以再拿（进程退出同理）
    lock2 = main.acquire_instance_lock(str(tmp_path / ".bot.lock"))
    assert lock2 is not None
    lock2.release()


# ---------- 状态持久化：token_map / 当日熔断基准 ----------

def test_state_roundtrip_keeps_token_map_and_day(tmp_path):
    cfg = _cfg()
    strat = ArbStrategy(cfg)
    strat.state.token_map["eth-15m:x"] = {"Up": "up-token", "Down": "down-token"}
    strat._day_date = time.strftime("%Y-%m-%d")
    strat._day_start_realized = d("-3.5")
    path = tmp_path / "arb_state.json"
    strat.save_state(str(path))
    strat2 = ArbStrategy.load(cfg, str(path))
    assert strat2.state.token_map["eth-15m:x"]["Up"] == "up-token"
    assert strat2._day_start_realized == d("-3.5")
