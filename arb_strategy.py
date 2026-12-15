"""套利策略桥：纸面套利模型（保守模型）→ 订单意图

决策逻辑直接复用 polymarket_arb_paper 的 simulator/fees 公式，
但成交不直接写账本，而是产出 (OrderIntent, info) 交给执行层：
- dry-run：执行器假设立即成交，回调 on_filled 写 Ledger（影子账本）
- live：SDK 返回成功后同样回调，Ledger 作为内部记账参考

保守模型流程（与纸面模型一致，另见 HOLD_TO_SETTLEMENT）：
1. 无挂单腿：盘口变化后出现扣费残余为正的机会 → 只先买第一腿（实盘侧选择见第 8 条）
2. 有挂单腿：盘口变化后优先补第二腿并合并。HOLD_TO_SETTLEMENT=false 时，补不上
   或以最优买价撤腿（taker 卖出）。HOLD_TO_SETTLEMENT=true 时：能补就补，补不上
   也不撤第一腿，持有库存直到官方结算/赎回；挂起超时不触发撤腿。
3. 骨架加的护栏：距窗口结束不足入场护栏秒数则不再开新仓。15 分钟（及其它）用
   ENTRY_GUARD_SEC（默认 120 秒）；5 分钟用 max(ENTRY_GUARD_SEC, ENTRY_GUARD_SEC_5M)，
   后者默认 180 秒，即结束前 3 分钟不再开第一腿。不是默认关闭 5 分钟盘。
   MAX_PENDING_LEGS 限制同时未完成的第一腿；已有未对冲库存的市场不再叠开。
4. HOLD_TO_SETTLEMENT=false 时：撤腿若因余额/授权不足被拒，保留挂单腿，等交易所
   快照出现可卖份额后再试，不得当作可开新第一腿。HOLD_TO_SETTLEMENT=true 时不做主动撤腿。
5. 第一腿 FAK 超填按实际成交份额补腿（或在未开启持有到结算时撤腿），不得再开一笔新的第一腿。
   第二腿 FAK 超填不得缩小已成交份额来配对；多出部分 = 本侧 − 对侧仍配对份额。
   链上 merge 失败时不得把整条对冲腿当成「超填余量」卖掉（fail-closed：保留对冲）。
   真正超额在 HOLD_TO_SETTLEMENT=false 时按撤腿规则卖掉；hold 模式下持有到结算。
6. 同一窗口第一腿已成交但第二腿未完成（超时、未补上、取消，或已开始/完成撤腿，
   含留下的单边库存）后，禁止再开新的第一腿；该禁止写入状态，重启后仍然有效。
7. HOLD_TO_SETTLEMENT=false 时：撤腿卖出不得差过含往返 taker 费的入场价保护
   （价格地板不低于 entry − UNWIND_MAX_SLIP，并上调以覆盖买入已付费与卖出将付费；
   缺费率日程则不撤）。买回不得差过 entry + 滑点。在该上限内按买盘从优到劣走档；
   盘口无法在上限内成交时本轮跳过、等更好报价，不得砸穿上限。
   HOLD_TO_SETTLEMENT=true 时关闭上述主动撤腿路径，单边库存等到官方结算。
8. 第一腿入场清单集中在 _try_open_first_leg / _select_first_leg：先按卖一挂单量选边
   （默认：Up 数量 ≤ Down 数量则买 Up，否则买 Down；REVERSE_FIRST_LEG=true 时取反，
   买更厚一侧，相等则买 Down），再检查该侧价格上限、同侧可撤出、对侧卖一挂单量。
   没有「更便宜一侧」回退。
   开仓前须通过持续性过滤：扣费净边缘（与 MIN_NET_EDGE 同一口径）必须连续
   达标 EDGE_PERSIST_SEC（至少两次观察）。EDGE_STABILITY_SEC=0 时关闭中间价/
   卖一稳定窗，不再要求 5 秒观察。闪现的边缘会重置计时。
   盘口样本只留在内存，不写入 arb_state.json。
"""
import json
import time
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path

from polymarket_arb_paper.books import Book
from polymarket_arb_paper.fees import (
    d, residual_after_fees, taker_fee, unwind_proceeds,
    floor_shares, ceil_shares, fee_aware_unwind_sell_floor,
)
from polymarket_arb_paper.ledger import Ledger, Position, _q
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.persist import atomic_write_text
from polymarket_arb_paper.simulator import (
    hash_pair, marks_from_books, max_tradeable_shares, position_budget,
)

from execution import (
    OrderIntent, Side, interpret_execution, is_definite_zero_fill_reason,
    order_intent_to_jsonable, unwind_sell_hard_floor, unwind_buy_hard_ceiling,
)
from risk import shanghai_today

# Inventory fail-closed reasons that a later complete position snapshot
# may lift, and only when that specific condition is gone.
UNATTRIBUTABLE_LIVE_INVENTORY_REASON = (
    "交易所现有未入账活仓无法安全归属到已知市场，不补进份额、不虚构成本"
)
# Unreadable/corrupt state stays latched until process end.
UNREADABLE_STATE_LOAD_REASON = (
    "状态文件损坏或无法解析，停机闭合，保留原文件，不从零空账继续"
)
UNREADABLE_STATE_RECOVER_REASON = (
    "状态文件损坏或无法解析，不按空账补进交易所库存，保留原文件"
)


def missing_official_cost_reason(key, side, added) -> str:
    return (
        f"交易所现有未入账库存 {key} {side} {added} 份，"
        f"没有可靠官方成本，不补进份额、不虚构成本"
    )


def cost_exceeds_cash_reason(key, side, added, cost) -> str:
    return (
        f"交易所现有未入账库存 {key} {side} {added} 份的官方成本 "
        f"{cost} 超过账本现金，不补进份额、不虚构成本"
    )


@dataclass
class PendingLeg:
    market_key: str
    filled_side: str      # "Up" / "Down"
    other_side: str
    shares: Decimal
    entry_price: Decimal
    entry_fee: Decimal
    opened_at: float
    token_id: str = ""
    # True for second-leg FAK overfill leftover: only unwind, never buy a matching leg.
    unwind_only: bool = False

    def as_dict(self):
        data = {
            "market_key": self.market_key,
            "filled_side": self.filled_side,
            "other_side": self.other_side,
            "shares": str(self.shares),
            "entry_price": str(self.entry_price),
            "entry_fee": str(self.entry_fee),
            "opened_at": self.opened_at,
            "token_id": self.token_id,
        }
        if self.unwind_only:
            data["unwind_only"] = True
        return data


@dataclass
class BookSample:
    """One observed Up/Down book, used only for first-leg persistence/stability.

    Sampled per market.key() on every on_books tick, including unchanged
    pair hashes (a still-qualified book must keep counting). pair_hash is
    the existing hash_pair value. Stale books are already skipped by main
    before on_books, so timestamps here use the strategy clock (now_ts).
    """
    ts: float
    pair_hash: str
    up_mid: Decimal | None
    down_mid: Decimal | None
    edge_ok: bool
    up_ask: Decimal | None = None
    down_ask: Decimal | None = None
    # Cumulative ask depth at or below best ask + 0.01 slip buffer, per side.
    up_ask_depth: Decimal | None = None
    down_ask_depth: Decimal | None = None


@dataclass
class ArbState:
    last_hash: dict[str, str] = field(default_factory=dict)
    pending: dict[str, PendingLeg] = field(default_factory=dict)
    # market_key -> {"Up": token_id, "Down": token_id} for exchange reconcile
    token_map: dict[str, dict[str, str]] = field(default_factory=dict)


class ArbStrategy:
    # After a fill, wait this long before treating exchange inventory as authoritative.
    # Chain/allowance lag is normal; shrinking too early caused phantom-leg mistakes.
    RECONCILE_GRACE_SEC = 60
    # 撤腿分步滑点：先贴近买一，再 0.01 / 0.02 / 0.05 / 代码上限；再与环境变量取更小值。
    # 代码上限 0.08，避免更高的 .env 值一次性生效，同时让 UNWIND_MAX_SLIP=0.08 真正可用。
    UNWIND_SLIP_CODE_CAP = Decimal("0.08")
    # 价差仍在且能补腿时的硬等待上限（秒），避免无限等。
    PENDING_WAIT_HARD_CAP_SEC = 30.0
    # 开仓时从扣费残余里预扣的第二腿滑点（每股），小恒量，不调低 MIN_NET_EDGE。
    SECOND_LEG_SLIP_BUFFER = Decimal("0.01")
    # 第一腿卖一默认上限。0.72 这类已明显偏贵的一侧，即使合价过关也不得作为第一腿。
    # 0.60 是干净的整数阈值，低于 0.72，且仍允许常见的便宜/中价第一腿。
    FIRST_LEG_MAX_PRICE_DEFAULT = Decimal("0.60")
    # 两侧卖一深度之比达到该倍数，才视为「明显更薄」并仍先买薄腿；否则买更便宜一侧。
    FIRST_LEG_THIN_RATIO_DEFAULT = Decimal("1.5")
    # 第二腿在滑点缓冲内的累计深度，须至少覆盖拟开份额的该倍数。
    SECOND_LEG_DEPTH_MULT_DEFAULT = Decimal("1.5")
    # 仅 5 分钟盘：结束前少于此秒数不再开第一腿（与 ENTRY_GUARD_SEC 取更严者）。
    ENTRY_GUARD_SEC_5M_DEFAULT = 180
    # 扣费净边缘必须连续达标的秒数。闪现或中断后重新计时。默认 2.5（2~3 秒之间）。
    EDGE_PERSIST_SEC_DEFAULT = 2.5
    # 开仓前观察两腿中间价和卖一的秒数。默认 5。设为 0 则关闭该稳定窗（不再要求 5 秒观察）。
    EDGE_STABILITY_SEC_DEFAULT = 5.0
    # 该观察窗内，每腿中间价或卖一允许的最大波幅。默认 0.01。任一超限则不开。
    EDGE_STABILITY_MAX_MOVE_DEFAULT = Decimal("0.01")
    # 持续性过滤至少需要几次盘口观察（含当前这次）。一次闪现不够。
    EDGE_PERSIST_MIN_SAMPLES = 2
    # 样本间隔（或最后一次到现在）超过该秒数视为中断。默认 8：
    # 正常 WebSocket 间隔和 2 秒 REST 兜底不会被当成空档；30 秒 REST
    # 校对、断线重连或跳过过期盘口的空洞会打断持续/稳定计时。
    EDGE_SAMPLE_GAP_SEC_DEFAULT = 8.0
    # 内存里的盘口样本最多保留多久，略长于两个观察窗。
    BOOK_SAMPLE_KEEP_SEC = 30.0
    # 入场拒绝：每市场每原因大约 60 秒一条明细，另外每 60 秒一条汇总。仅白名单市场。
    ENTRY_REJECT_LOG_INTERVAL_SEC = 60.0
    ENTRY_REJECT_SUMMARY_LABELS = (
        ("net_edge", "净边缘不足"),
        ("entry_guard", "时间保护"),
        ("persist", "边缘未持续"),
        ("stability", "盘口不稳"),
        ("price_cap", "第一腿超价"),
        ("unwind", "撤不出"),
        ("depth", "深度不足"),
        ("shares", "可开份额为0"),
        ("missing_asks", "缺卖一"),
        ("not_accepting", "未接受订单"),
        ("pricing", "定价不合规"),
        ("daily_loss", "日亏熔断"),
        ("fail_closed", "停机闭合"),
        ("max_pending", "挂单已满"),
        ("open_first_leg", "已有未对冲"),
        ("hedge_fail", "对冲失败禁止"),
    )
    SIZE_REASON_ZH = {
        "missing_ask": "缺卖一",
        "displayed_size_below_min_order": "盘口深度低于最小下单量",
        "no_cash": "现金不足",
        "size_fraction_cannot_cover_min_order": "仓位比例不足以覆盖最小下单",
        "invalid_prices": "价格无效",
        "both_legs_cannot_meet_min_buy_notional": "两腿无法同时满足约1美元最小名义",
        "cash_cannot_cover_min_plus_fees": "现金不足以覆盖最小下单加费用",
    }

    def __init__(self, cfg, ledger: Ledger | None = None, state_path: str = "arb_state.json"):
        self.cfg = cfg
        self.ledger = ledger or Ledger(name="conservative", cash=d(cfg.starting_cash),
                                       starting_cash=d(cfg.starting_cash))
        self.state = ArbState()
        self._marks: dict = {}
        self.state_path = state_path
        # Markets whose first leg was submitted but is not yet a booked pending
        # leg. Blocks stacking another first leg on the next book tick.
        self._first_leg_submitted: set[str] = set()
        # Unknown place attempts (network result unknown), JSON-safe, persisted.
        self._unknown_submissions_state: dict[str, dict] = {}
        self._recent_fill_ts: dict[str, float] = {}
        self._exchange_sizes: dict[str, Decimal] = {}
        self._exchange_prices: dict[str, Decimal] = {}
        self._exchange_values: dict[str, Decimal] = {}
        self._have_exchange_snapshot: bool = False
        self._exchange_cash: Decimal | None = None
        # True only after reconcile received a concrete exchange cash figure.
        # Live available_cash fail-closes while this is False.
        self._have_exchange_cash: bool = False
        # Optional live position client (LiveExecutor). Dry-run leaves this None
        # and keeps ledger-only merge/redeem. Live must bind before merge credits.
        self._position_ops = None
        # Markets already shadow-settled (redeem or expire). Prevents re-granting
        # official leftovers after a restart.
        self.settled_keys: set[str] = set()
        # market_key -> shares already credited by a ledger-only (shadow) merge
        # while official inventory may still show both legs.
        self._shadow_merged: dict[str, Decimal] = {}
        # 当日亏损锚点（Asia/Shanghai 日初已实现）；优先来自 risk_state
        self._day_date: str = ""
        self._day_start_realized: Decimal | None = None
        self._day_halt_announced: bool = False
        self.risk = None
        # 撤腿因余额/授权不足被拒后，等到该时间戳（与 on_books 的 now_ts 同一时钟）再试。
        self._balance_blocked_until: dict[str, float] = {}
        # FAK 撤腿/补腿被拒（无对手盘等）后的短冷却，避免同一盘口连发上百次空枪。
        self._exec_retry_after: dict[str, float] = {}
        self._want_reconcile: bool = False
        # Markets where a first leg filled but the hedge was not completed.
        # Blocks a new first leg on the same market key/window across restarts.
        self.hedge_failed_keys: set[str] = set()
        # market_key -> recent BookSamples. In-memory only; not saved to arb_state.json.
        # After a restart the filters fail closed until both windows are full again.
        self._book_samples: dict[str, list[BookSample]] = {}
        # First-leg reject logs. In-memory only; not written to arb_state.json.
        self._entry_reject_last_log: dict[tuple[str, str], float] = {}
        self._entry_reject_counts: dict[str, int] = {}
        self._entry_reject_summary_ts: float | None = None
        # Global entry halt: missing official fill cost, incomplete open-order
        # snapshot, or other fail-closed inventory uncertainty. Reasons are
        # tracked so a later successful open-order snapshot can lift only
        # the snapshot-unknown halt, not one set for another cause.
        # Recoverable inventory reasons are also keyed so a later complete
        # position snapshot can lift only the ones whose condition is gone.
        self._fail_closed_reason: str | None = None
        self._fail_closed_reasons: set[str] = set()
        # (kind, market_key, side) -> exact reason text actually recorded.
        # kind is "missing_cost" or "cost_exceeds_cash".
        self._inventory_fail_closed_reasons: dict[tuple[str, str, str], str] = {}
        # After unbooked live official inventory is seen without a reliable
        # cost, do not buy another second leg. Unwinds of booked inventory
        # may still run under existing timeout / cap rules. Reasons are
        # tracked so a later successful open-order snapshot can lift only
        # the snapshot-unknown block, not one set for another cause.
        self._block_new_second_legs: bool = False
        self._block_new_second_legs_reasons: set[str] = set()
        # Unconfirmed live fills that have not been booked yet. Reserved cash
        # reduces available cash for new entries; it is not a realized loss
        # and is not subtracted from ledger.cash, so
        # cash + inventory cost = starting_cash + realized still holds.
        self._cash_reservations: dict[str, Decimal] = {}
        self._reserved_cash: Decimal = Decimal("0")
        # True when arb_state.json existed but could not be parsed. Do not
        # overwrite the damaged file, and do not trade as a fresh empty book.
        self._state_unreadable: bool = False
        # Unconfirmed live fills (official USDC amount not yet known), owned by
        # Runtime and mirrored here so they survive a restart via arb_state.json.
        # Items are JSON-safe dicts (intent serialized as a plain dict).
        self._unconfirmed_fills_state: list[dict] = []
        # Original open time of the pending leg per market, kept independently
        # of state.pending so that a pending leg rebuilt from leftover inventory
        # after a restart keeps the original unwind/hard-cap clock instead of
        # restarting it from the restart time. Persisted as "leg_opened_at".
        self._leg_opened_at: dict[str, float] = {}
        # Live merge/redeem lifecycle, persisted in arb_state.json:
        # "merge:<market_key>" / "redeem:<market_key>" -> {op, market_key,
        # status: submitted|confirming|confirmed|failed|unknown,
        # transaction_id, transaction_hash, shares, booked, ...}
        self._chain_ops: dict[str, dict] = {}
        # Fills received for an already settled market (manual review).
        self._late_fill_recovery: list[dict] = []
        # In-memory transaction handles from this process (never persisted).
        self._chain_handles: dict[str, object] = {}
        # When True (set by the async runtime), live merge/redeem network calls
        # are queued here instead of executed inline, so the event loop is not
        # blocked. The runtime executes them in a worker thread.
        self._defer_chain_ops: bool = False
        self._deferred_chain_jobs: list[dict] = []
        # Durable-persist hook (Runtime binds persister.flush_sync).
        self._persist_hook = None
        # chain op keys currently being submitted/waited in a worker thread.
        self._chain_inflight: set[str] = set()
        # market_key -> (up_price, down_price) once the official result is 1/0.
        # In memory only; filled from reconcile/settlement resolution lookups.
        self._official_resolutions: dict[str, tuple] = {}
        self._resolved_merge_skip_logged: set[tuple[str, str]] = set()

    # ---------- 工具 ----------
    def token_for(self, market: Market, side: str) -> str:
        return market.up_token if side == "Up" else market.down_token

    # ---------- 18:30 配置读取（带默认值，兼容旧测试的简化 cfg）----------
    def _min_net_edge(self) -> Decimal:
        return d(getattr(self.cfg, "min_net_edge", 0.02) or 0)

    def _pending_timeout(self) -> float:
        return float(getattr(self.cfg, "pending_timeout_sec", 20) or 0)

    def _hold_to_settlement(self) -> bool:
        """True: complete second leg when possible; never unwind; hold to official settlement."""
        return bool(getattr(self.cfg, "hold_to_settlement", False))

    def _reverse_first_leg(self) -> bool:
        """True: flip the size-based first-leg side (thicker first; equal size -> Down)."""
        return bool(getattr(self.cfg, "reverse_first_leg", False))

    def _unwind_slip_cap(self) -> Decimal:
        env = getattr(self.cfg, "unwind_max_slip", 0.05)
        if env is None:
            env = 0.05
        return min(self.UNWIND_SLIP_CODE_CAP, d(env))

    def _unwind_entry_floor(
        self,
        entry_price,
        *,
        shares=None,
        entry_fee=None,
        market: Market | None = None,
        tick=None,
    ):
        """Sell floor relative to entry, including round-trip taker fees when known.

        Without a usable fee schedule the floor is None (fail closed): do not
        unwind as if the rate were 0. Fees raise the floor above entry-slip;
        they never relax the price-only slip cap.
        """
        slip = self._unwind_slip_cap()
        missing = bool(market is not None and getattr(market, "fee_schedule_missing", False))
        if market is not None or shares is not None or entry_fee is not None:
            rate = getattr(market, "fee_rate", None) if market is not None else None
            exp = getattr(market, "fee_exponent", Decimal("1")) if market is not None else Decimal("1")
            tick_sz = tick
            if tick_sz is None and market is not None:
                tick_sz = getattr(market, "tick_size", None) or Decimal("0.01")
            if tick_sz is None:
                tick_sz = Decimal("0.01")
            if missing or rate is None:
                return None
            return fee_aware_unwind_sell_floor(
                entry_price,
                slip,
                shares if shares is not None else Decimal("0"),
                entry_fee if entry_fee is not None else Decimal("0"),
                rate,
                exp if exp is not None else Decimal("1"),
                fee_schedule_missing=False,
                tick=tick_sz,
            )
        # Legacy price-only path for callers that have not attached fee context.
        return unwind_sell_hard_floor(entry_price, slip)

    def _unwind_entry_ceiling(self, entry_price) -> Decimal:
        """Buy-back ceiling relative to the entry price."""
        return unwind_buy_hard_ceiling(entry_price, self._unwind_slip_cap())

    def _pending_hard_cap(self) -> float:
        return float(self.PENDING_WAIT_HARD_CAP_SEC)

    def _second_leg_slip_buffer(self) -> Decimal:
        return self.SECOND_LEG_SLIP_BUFFER

    def _first_leg_max_price(self) -> Decimal:
        raw = getattr(self.cfg, "first_leg_max_price", self.FIRST_LEG_MAX_PRICE_DEFAULT)
        try:
            val = d(raw)
        except Exception:
            val = self.FIRST_LEG_MAX_PRICE_DEFAULT
        # 0 或负数表示关闭价格上限；未配置时用 0.60。
        return val

    def _first_leg_thin_ratio(self) -> Decimal:
        raw = getattr(self.cfg, "first_leg_thin_ratio", self.FIRST_LEG_THIN_RATIO_DEFAULT)
        try:
            val = d(raw)
        except Exception:
            val = self.FIRST_LEG_THIN_RATIO_DEFAULT
        if val <= 1:
            return Decimal("1")
        return val

    def _second_leg_depth_mult(self) -> Decimal:
        raw = getattr(self.cfg, "second_leg_depth_mult", self.SECOND_LEG_DEPTH_MULT_DEFAULT)
        try:
            val = d(raw)
        except Exception:
            val = self.SECOND_LEG_DEPTH_MULT_DEFAULT
        if val <= 0:
            return Decimal("0")
        return val

    def _entry_guard_sec(self, market: Market) -> int:
        """Seconds that must remain before a new first leg may open.

        15-minute and other windows use ENTRY_GUARD_SEC (default 120).
        5-minute windows use the stricter of that value and ENTRY_GUARD_SEC_5M
        (default 180), so a 5m book with ~3 minutes left is blocked while a
        15m book with the same time left may still open.
        """
        base = int(getattr(self.cfg, "entry_guard_sec", 120) or 0)
        tf = str(getattr(market, "tf", "") or "").lower()
        if tf != "5m":
            return base
        raw = getattr(self.cfg, "entry_guard_sec_5m", self.ENTRY_GUARD_SEC_5M_DEFAULT)
        try:
            five = int(raw)
        except (TypeError, ValueError):
            five = self.ENTRY_GUARD_SEC_5M_DEFAULT
        return max(base, five)

    def _min_pair_shares(self, market: Market, up_px: Decimal, down_px: Decimal) -> Decimal:
        need = d(market.min_order_size)
        for px in (up_px, down_px):
            if px > 0:
                n = ceil_shares(Decimal("1") / px)
                if n > need:
                    need = n
        return need

    def _edge_clears(self, market: Market, shares: Decimal, up_px: Decimal, down_px: Decimal):
        """Return the fee quote if residual and MIN_NET_EDGE clear, else None."""
        if shares <= 0:
            return None
        quote = residual_after_fees(shares, up_px, down_px, market.fee_rate, market.fee_exponent)
        if quote["residual"] <= 0:
            return None
        buffered = quote["residual"] - self._second_leg_slip_buffer() * shares
        if buffered < self._min_net_edge() * shares:
            return None
        return quote

    def _edge_persist_sec(self) -> float:
        raw = getattr(self.cfg, "edge_persist_sec", self.EDGE_PERSIST_SEC_DEFAULT)
        try:
            val = float(raw)
        except (TypeError, ValueError):
            val = self.EDGE_PERSIST_SEC_DEFAULT
        if val <= 0:
            return float(self.EDGE_PERSIST_SEC_DEFAULT)
        return val

    def _edge_stability_sec(self) -> float:
        raw = getattr(self.cfg, "edge_stability_sec", self.EDGE_STABILITY_SEC_DEFAULT)
        try:
            val = float(raw)
        except (TypeError, ValueError):
            val = self.EDGE_STABILITY_SEC_DEFAULT
        # 0 disables the mid/best-ask stability window. Negative or invalid
        # values still fall back to the default; they do not disable it.
        if val < 0:
            return float(self.EDGE_STABILITY_SEC_DEFAULT)
        return val

    def _stability_enabled(self) -> bool:
        return self._edge_stability_sec() > 0

    def _edge_stability_max_move(self) -> Decimal:
        raw = getattr(self.cfg, "edge_stability_max_move", self.EDGE_STABILITY_MAX_MOVE_DEFAULT)
        try:
            val = d(raw)
        except Exception:
            val = self.EDGE_STABILITY_MAX_MOVE_DEFAULT
        if val < 0:
            return self.EDGE_STABILITY_MAX_MOVE_DEFAULT
        return val

    def _edge_sample_gap_sec(self) -> float:
        raw = getattr(self.cfg, "edge_sample_gap_sec", self.EDGE_SAMPLE_GAP_SEC_DEFAULT)
        try:
            val = float(raw)
        except (TypeError, ValueError):
            val = self.EDGE_SAMPLE_GAP_SEC_DEFAULT
        if val <= 0:
            return float(self.EDGE_SAMPLE_GAP_SEC_DEFAULT)
        return val

    def _sample_gap_exceeded(self, later_ts: float, earlier_ts: float) -> bool:
        """True if the interval is strictly longer than EDGE_SAMPLE_GAP_SEC."""
        return (float(later_ts) - float(earlier_ts)) > self._edge_sample_gap_sec() + 1e-12

    def _continuous_samples_from_now(self, key: str, now_ts: float) -> list[BookSample]:
        """Samples reaching back from now_ts with no gap above the threshold.

        A hole between consecutive samples, or between the last sample and
        now, cuts the streak. Points before the gap are excluded. Oldest first.
        """
        series = [s for s in self._book_samples.get(key, []) if s.ts <= float(now_ts) + 1e-12]
        if not series:
            return []
        if self._sample_gap_exceeded(now_ts, series[-1].ts):
            return []
        streak: list[BookSample] = []
        prev_ts = float(now_ts)
        for s in reversed(series):
            if self._sample_gap_exceeded(prev_ts, s.ts):
                break
            streak.append(s)
            prev_ts = s.ts
        streak.reverse()
        return streak

    def _book_mid(self, book: Book) -> Decimal | None:
        """Mid = (best bid + best ask) / 2. Missing either side → None (fail closed)."""
        ba = book.best_ask()
        bb = book.best_bid()
        if not ba or not bb:
            return None
        return (ba[0] + bb[0]) / 2

    def _book_ask(self, book: Book) -> Decimal | None:
        """Best ask, or None if missing (fail closed for ask-stability)."""
        ba = book.best_ask()
        if not ba:
            return None
        return ba[0]

    def _snapshot_edge_ok(self, market: Market, up: Book, down: Book) -> bool:
        """Whether this snapshot's post-fee residual clears MIN_NET_EDGE after the slip buffer."""
        ua, da = up.best_ask(), down.best_ask()
        if not ua or not da:
            return False
        budget = self._budget()
        shares, _reason = max_tradeable_shares(
            up, down, market, self.available_cash(), budget=budget, cost_mode="both_legs"
        )
        if shares <= 0:
            return False
        return self._edge_clears(market, shares, ua[0], da[0]) is not None

    def _ask_depth_within_buffer(self, book: Book) -> Decimal | None:
        """Cumulative ask depth at or below best ask + second-leg slip buffer."""
        ask = book.best_ask()
        if not ask:
            return None
        return book.ask_depth_at_or_below(ask[0] + self._second_leg_slip_buffer())

    def _record_book_sample(self, market: Market, up: Book, down: Book, now_ts: float) -> None:
        """Append (or replace) a sample for this market key and prune old ones."""
        key = market.key()
        sample = BookSample(
            ts=float(now_ts),
            pair_hash=hash_pair(up, down),
            up_mid=self._book_mid(up),
            down_mid=self._book_mid(down),
            edge_ok=self._snapshot_edge_ok(market, up, down),
            up_ask=self._book_ask(up),
            down_ask=self._book_ask(down),
            up_ask_depth=self._ask_depth_within_buffer(up),
            down_ask_depth=self._ask_depth_within_buffer(down),
        )
        series = self._book_samples.setdefault(key, [])
        if series and series[-1].ts == sample.ts and series[-1].pair_hash == sample.pair_hash:
            series[-1] = sample
        else:
            series.append(sample)
        cutoff = float(now_ts) - self.BOOK_SAMPLE_KEEP_SEC
        self._book_samples[key] = [s for s in series if s.ts >= cutoff]

    def seed_book_history(
        self, market: Market, up: Book, down: Book, now_ts: float,
        *, span: float | None = None, step: float = 1.0,
    ) -> None:
        """Record in-memory samples covering the stability window, without opening.

        Tests that exercise other entry gates call this first. Samples are not
        written to arb_state.json. The tick at now_ts itself is left for on_books.
        """
        window = self._edge_stability_sec() if span is None else float(span)
        t = float(now_ts) - window
        # Include the start of the window, stop just before now_ts.
        while t < float(now_ts) - 1e-12:
            self._record_book_sample(market, up, down, t)
            t += step

    def _edge_has_persisted(self, key: str, now_ts: float) -> bool:
        """True iff the MIN_NET_EDGE residual has stayed qualified long enough.

        Walk backward from now_ts along the continuous (no-gap) streak; any
        unqualified sample or a sampling gap longer than EDGE_SAMPLE_GAP_SEC
        breaks the streak and the timer restarts. Need both elapsed time
        >= EDGE_PERSIST_SEC and at least two book observations in the streak.
        """
        persist = self._edge_persist_sec()
        continuous = self._continuous_samples_from_now(key, now_ts)
        if not continuous:
            return False
        streak: list[BookSample] = []
        for s in reversed(continuous):
            if not s.edge_ok:
                break
            streak.append(s)
        if len(streak) < self.EDGE_PERSIST_MIN_SAMPLES:
            return False
        oldest = streak[-1].ts
        return (float(now_ts) - oldest) + 1e-12 >= persist

    def _stability_sample_window(self, key: str, now_ts: float) -> list[BookSample] | None:
        """Covering continuous samples used to measure mid/ask move, or None.

        Fail closed when this market key has not been observed continuously
        for EDGE_STABILITY_SEC (startup, new window, a sampling gap, or not
        enough time left before expiry to finish the window). Points before
        a gap do not count toward the 5s window.

        The points used to measure the move must actually cover the window.
        A sample at or before (now - lookback) is included even if it is
        slightly older than the trailing 5s slice — a gap of exactly
        EDGE_SAMPLE_GAP_SEC is still continuous. That stops two points 8s
        apart from passing with move=0 just because the earlier print fell
        outside the trailing slice, leaving only the current point in-window.
        At least two points are required.
        """
        lookback = self._edge_stability_sec()
        continuous = self._continuous_samples_from_now(key, now_ts)
        if not continuous:
            return None
        earliest = continuous[0].ts
        if float(now_ts) - earliest + 1e-12 < lookback:
            return None
        cover_ts = float(now_ts) - lookback
        covering = [s for s in continuous if s.ts <= cover_ts + 1e-12]
        if not covering:
            return None
        start = covering[-1]
        window = [s for s in continuous if s.ts + 1e-12 >= start.ts]
        if len(window) < 2:
            return None
        return window

    def _window_move_ok(self, window: list[BookSample], attrs: tuple[str, ...]) -> bool:
        max_move = self._edge_stability_max_move()
        for attr in attrs:
            vals = [getattr(s, attr) for s in window]
            if any(v is None for v in vals):
                return False
            if max(vals) - min(vals) > max_move:
                return False
        return True

    def _mids_are_stable(self, key: str, now_ts: float) -> bool:
        """True iff both mids moved by at most the cap over a covered lookback."""
        window = self._stability_sample_window(key, now_ts)
        if not window:
            return False
        return self._window_move_ok(window, ("up_mid", "down_mid"))

    def _asks_are_stable(self, key: str, now_ts: float) -> bool:
        """True iff both best asks moved by at most the cap over a covered lookback.

        Same covering-sample rule as mid stability. A missing ask fails closed.
        """
        window = self._stability_sample_window(key, now_ts)
        if not window:
            return False
        return self._window_move_ok(window, ("up_ask", "down_ask"))

    def _min_window_second_leg_depth(self, key: str, other_side: str, now_ts: float) -> Decimal | None:
        """Minimum opposite-side buffer depth over the stability window, or None.

        Missing depth on any covering sample fails closed. The current tick
        is included once on_books has recorded it.
        """
        window = self._stability_sample_window(key, now_ts)
        if not window:
            return None
        attr = "up_ask_depth" if other_side == "Up" else "down_ask_depth"
        depths = [getattr(s, attr, None) for s in window]
        if any(v is None for v in depths):
            return None
        return min(depths)

    def _persistence_and_stability_ok(self, key: str, now_ts: float) -> bool:
        if not self._edge_has_persisted(key, now_ts):
            return False
        if not self._stability_enabled():
            return True
        return self._mids_are_stable(key, now_ts) and self._asks_are_stable(key, now_ts)

    def _feasible_first_leg_shares(
        self, market: Market, side: str, shares: Decimal, up: Book, down: Book,
        now_ts: float | None = None,
    ) -> Decimal:
        """Size for this side that clears cap, unwind and opposite displayed depth; else 0."""
        book = up if side == "Up" else down
        other = down if side == "Up" else up
        ask = book.best_ask()
        other_ask = other.best_ask()
        if not ask or not other_ask:
            return Decimal("0")
        px, _sz = ask
        cap = self._first_leg_max_price()
        if cap > 0 and px > cap:
            return Decimal("0")
        if getattr(market, "fee_schedule_missing", False):
            return Decimal("0")
        sized = floor_shares(shares)
        est_fee = taker_fee(sized, px, market.fee_rate, market.fee_exponent)
        floor = self._unwind_entry_floor(
            px, shares=sized, entry_fee=est_fee, market=market,
            tick=getattr(market, "tick_size", None),
        )
        if floor is None:
            return Decimal("0")
        unwindable = book.bid_depth_at_or_above(floor)
        sized = min(sized, floor_shares(unwindable))
        ua, da = up.best_ask(), down.best_ask()
        need = self._min_pair_shares(market, ua[0], da[0])
        if sized < need:
            return Decimal("0")
        if self._edge_clears(market, sized, ua[0], da[0]) is None:
            return Decimal("0")
        # Opposite displayed best-ask size must cover intended shares times
        # SECOND_LEG_DEPTH_MULT. Do not shrink the first leg to fit a thin
        # opposite book; fail the side instead.
        mult = self._second_leg_depth_mult()
        required = sized if mult <= 0 else sized * mult
        if other_ask[1] < required:
            return Decimal("0")
        # Window depth stays pass/fail only while the stability window is on.
        if now_ts is not None and self._stability_enabled():
            other_side = "Down" if side == "Up" else "Up"
            window_depth = self._min_window_second_leg_depth(market.key(), other_side, now_ts)
            if window_depth is None:
                return Decimal("0")
            if window_depth < required:
                return Decimal("0")
        return sized

    def _pick_first_leg_side(self, up: Book, down: Book, eligible: dict[str, Decimal] | None = None) -> str:
        """Size-based first-leg side: thinner first by default, thicker when reversed.

        Default (REVERSE_FIRST_LEG false/absent): if Up size <= Down size, buy
        Up; otherwise buy Down. When REVERSE_FIRST_LEG is true, buy the opposite
        side (thicker first; equal size -> Down). There is no thin-ratio gate
        and no cheaper-side fallback. Eligibility (price cap, unwind, opposite
        depth) is applied to this chosen side after the pick; a failed chosen
        side does not fall back to the other. `eligible` is accepted for
        call-site compatibility but ignored.
        """
        ua, da = up.best_ask(), down.best_ask()
        if not ua or not da:
            raise ValueError("missing best ask for first-leg side pick")
        if ua[1] <= da[1]:
            side = "Up"
        else:
            side = "Down"
        if self._reverse_first_leg():
            return "Down" if side == "Up" else "Up"
        return side

    def _select_first_leg(
        self, market: Market, up: Book, down: Book, shares: Decimal,
        now_ts: float | None = None,
    ) -> tuple[str, str, Decimal, Decimal, Decimal] | None:
        """Pick the size-rule side (or its reverse), then apply cap / unwind / depth.

        Default buys the thinner side (tie Up). REVERSE_FIRST_LEG buys the
        thicker side (tie Down). Returns (filled_side, other_side, price, fee,
        shares) or None. If the size-chosen side fails those guards, do not
        fall back.
        """
        ua, da = up.best_ask(), down.best_ask()
        if not ua or not da:
            return None
        filled = self._pick_first_leg_side(up, down)
        sized = self._feasible_first_leg_shares(
            market, filled, shares, up, down, now_ts=now_ts,
        )
        if sized <= 0:
            return None
        quote = self._edge_clears(market, sized, ua[0], da[0])
        if quote is None:
            return None
        other = "Down" if filled == "Up" else "Up"
        px = ua[0] if filled == "Up" else da[0]
        fee = quote["fee_up"] if filled == "Up" else quote["fee_down"]
        return filled, other, px, fee, sized


    @staticmethod
    def _fmt_entry_num(value, places: int = 4) -> str:
        """Compact decimal for reject logs; no scientific notation."""
        try:
            q = Decimal("1").scaleb(-places)
            s = f"{d(value).quantize(q):f}"
        except Exception:
            return str(value)
        if "." in s:
            s = s.rstrip("0").rstrip(".")
        return s or "0"

    def _reject_first_leg(self, market: Market, now_ts: float, code: str, detail: str):
        """Log a first-leg reject for allowlisted markets and return no intents."""
        self._note_entry_reject(market, now_ts, code, detail)
        return []

    def _note_entry_reject(self, market: Market, now_ts: float, code: str, detail: str) -> None:
        """Count a reject; print a rate-limited per-market line. Allowlist skips stay silent."""
        if not self._market_allowed(market):
            return
        key = market.key()
        self._entry_reject_counts[code] = self._entry_reject_counts.get(code, 0) + 1
        if self._entry_reject_summary_ts is None:
            self._entry_reject_summary_ts = float(now_ts)
        last = self._entry_reject_last_log.get((key, code), None)
        interval = float(self.ENTRY_REJECT_LOG_INTERVAL_SEC)
        if last is None or float(now_ts) - last >= interval:
            text = str(detail or "").strip() or code
            print(f"[入场] {key} {text}")
            self._entry_reject_last_log[(key, code)] = float(now_ts)
        self._maybe_log_entry_reject_summary(now_ts)

    def _maybe_log_entry_reject_summary(self, now_ts: float) -> None:
        """Print a 60s reason tally for allowlisted markets, then reset the window."""
        started = self._entry_reject_summary_ts
        if started is None or not self._entry_reject_counts:
            return
        if float(now_ts) - float(started) < float(self.ENTRY_REJECT_LOG_INTERVAL_SEC):
            return
        labels = dict(self.ENTRY_REJECT_SUMMARY_LABELS)
        parts: list[str] = []
        seen: set[str] = set()
        for code, label in self.ENTRY_REJECT_SUMMARY_LABELS:
            n = self._entry_reject_counts.get(code, 0)
            if n:
                parts.append(f"{label} {n}")
                seen.add(code)
        for code, n in sorted(self._entry_reject_counts.items()):
            if n and code not in seen:
                parts.append(f"{labels.get(code, code)} {n}")
        if parts:
            print(f"[入场] 近60秒拒绝：{'，'.join(parts)}")
        self._entry_reject_counts.clear()
        self._entry_reject_summary_ts = None

    def _pricing_reject_detail(self, market: Market) -> str:
        if getattr(market, "complement_ok", True) is False:
            return "定价不合规：非官方涨跌互补盘"
        if getattr(market, "fee_schedule_missing", False):
            return "定价不合规：缺费率表"
        return "定价不合规"

    def _daily_loss_reject_detail(self) -> str:
        limit = getattr(self.cfg, "daily_loss_limit", 0) or 0
        start = self._day_start_realized
        if start is None:
            return f"日亏熔断：当日亏损已达上限 {self._fmt_entry_num(limit)}"
        loss = start - self.ledger.realized_pnl
        return (
            f"日亏熔断：当日已实现亏损 {self._fmt_entry_num(loss)}，"
            f"上限 {self._fmt_entry_num(limit)}"
        )

    def _fail_closed_reject_detail(self) -> str:
        reasons = getattr(self, "_fail_closed_reasons", None)
        if isinstance(reasons, set) and reasons:
            text = "；".join(sorted(str(r) for r in reasons if str(r).strip()))
            if text:
                return f"停机闭合：{text}"
        reason = self.fail_closed_reason()
        if reason:
            return f"停机闭合：{reason}"
        return "停机闭合"

    def _shares_reject_detail(self, reason: str) -> str:
        zh = self.SIZE_REASON_ZH.get(reason, reason or "未知原因")
        return f"可开份额为 0（{zh}）"

    def _net_edge_reject_detail(self, market: Market, shares: Decimal, up_px: Decimal, down_px: Decimal) -> str:
        quote = residual_after_fees(shares, up_px, down_px, market.fee_rate, market.fee_exponent)
        residual = quote["residual"]
        buffered = residual - self._second_leg_slip_buffer() * shares
        required = self._min_net_edge() * shares
        if shares > 0:
            per_share = buffered / shares
            need = self._min_net_edge()
            return (
                f"净边缘不足：缓冲后每股 {self._fmt_entry_num(per_share)}，"
                f"要求 {self._fmt_entry_num(need)}"
                f"（份额 {self._fmt_entry_num(shares)}，缓冲前残余 {self._fmt_entry_num(residual)}）"
            )
        return (
            f"净边缘不足：缓冲后残余 {self._fmt_entry_num(buffered)}，"
            f"要求 {self._fmt_entry_num(required)}"
        )

    def _persist_stability_reject(self, key: str, now_ts: float) -> tuple[str, str]:
        """Return (code, detail) for a failed persistence/stability check. Persist first."""
        if not self._edge_has_persisted(key, now_ts):
            persist = self._edge_persist_sec()
            need_n = self.EDGE_PERSIST_MIN_SAMPLES
            continuous = self._continuous_samples_from_now(key, now_ts)
            streak: list[BookSample] = []
            for s in reversed(continuous):
                if not s.edge_ok:
                    break
                streak.append(s)
            if not streak:
                return (
                    "persist",
                    f"边缘未持续：当前未达标或观察中断，需连续 {self._fmt_entry_num(persist, 1)} 秒"
                    f"且至少 {need_n} 次观察",
                )
            held = float(now_ts) - float(streak[-1].ts)
            return (
                "persist",
                f"边缘未持续：已连续达标 {held:.1f} 秒（样本 {len(streak)}），"
                f"需 {self._fmt_entry_num(persist, 1)} 秒且至少 {need_n} 次观察",
            )
        if not self._stability_enabled():
            return "persist", "边缘未持续"
        lookback = self._edge_stability_sec()
        window = self._stability_sample_window(key, now_ts)
        if not window:
            continuous = self._continuous_samples_from_now(key, now_ts)
            covered = (float(now_ts) - float(continuous[0].ts)) if continuous else 0.0
            return (
                "stability",
                f"盘口不稳：连续观察 {covered:.1f} 秒，不足 {self._fmt_entry_num(lookback, 1)} 秒",
            )
        max_move = self._edge_stability_max_move()
        problems: list[str] = []
        for attr, label in (
            ("up_mid", "Up中间价"),
            ("down_mid", "Down中间价"),
            ("up_ask", "Up卖一"),
            ("down_ask", "Down卖一"),
        ):
            vals = [getattr(s, attr) for s in window]
            if any(v is None for v in vals):
                problems.append(f"{label}缺失")
                continue
            move = max(vals) - min(vals)
            if move > max_move:
                problems.append(
                    f"{label}波幅 {self._fmt_entry_num(move)} > {self._fmt_entry_num(max_move)}"
                )
        if problems:
            return "stability", f"盘口不稳：{'，'.join(problems)}"
        return "stability", "盘口不稳"

    def _first_leg_side_reject(self, market: Market, side: str, shares: Decimal,
                               up: Book, down: Book, now_ts: float | None) -> tuple[str, str] | None:
        """Why this side would be dropped by the first-leg filters; logging only."""
        book = up if side == "Up" else down
        other = down if side == "Up" else up
        ask = book.best_ask()
        other_ask = other.best_ask()
        if not ask or not other_ask:
            return "missing_asks", f"{side}缺卖一"
        px, _sz = ask
        cap = self._first_leg_max_price()
        if cap > 0 and px > cap:
            return (
                "price_cap",
                f"{side}卖一 {self._fmt_entry_num(px)}，超过上限 {self._fmt_entry_num(cap)}",
            )
        if getattr(market, "fee_schedule_missing", False):
            return ("unwind", f"{side}撤不出：缺少费率日程，fail-closed")
        ua, da = up.best_ask(), down.best_ask()
        need = self._min_pair_shares(market, ua[0], da[0])
        probe = floor_shares(shares)
        est_fee = taker_fee(probe, px, market.fee_rate, market.fee_exponent)
        floor = self._unwind_entry_floor(
            px, shares=probe, entry_fee=est_fee, market=market,
            tick=getattr(market, "tick_size", None),
        )
        if floor is None:
            return ("unwind", f"{side}撤不出：无法计算含费下限")
        unwindable = book.bid_depth_at_or_above(floor)
        unwind_shares = floor_shares(unwindable)
        if unwind_shares < need:
            return (
                "unwind",
                f"{side}撤不出：入场 {self._fmt_entry_num(px)} 含费下限 {self._fmt_entry_num(floor)}，"
                f"可撤 {self._fmt_entry_num(unwindable)} 份，至少需 {self._fmt_entry_num(need)} 份",
            )
        sized = min(floor_shares(shares), unwind_shares)
        if self._edge_clears(market, sized, ua[0], da[0]) is None:
            return "net_edge", f"{side}缩小后净边缘不足"
        mult = self._second_leg_depth_mult()
        required = sized if mult <= 0 else sized * mult
        if other_ask[1] < required:
            return (
                "depth",
                f"{side}深度不足：对侧卖一挂单 {self._fmt_entry_num(other_ask[1])} 份，"
                f"需至少 {self._fmt_entry_num(required)} 份（{self._fmt_entry_num(mult)} 倍）",
            )
        if now_ts is not None and self._stability_enabled():
            other_side = "Down" if side == "Up" else "Up"
            window_depth = self._min_window_second_leg_depth(market.key(), other_side, now_ts)
            if window_depth is None:
                return "depth", f"{side}观察窗内对侧深度缺失"
            if window_depth < required:
                return (
                    "depth",
                    f"{side}观察窗内对侧深度 {self._fmt_entry_num(window_depth)} 份，"
                    f"需至少 {self._fmt_entry_num(required)} 份",
                )
        return None

    def _select_first_leg_reject(self, market: Market, up: Book, down: Book,
                                 shares: Decimal, now_ts: float) -> tuple[str, str]:
        """Reason the size-chosen first-leg side was rejected; logging only."""
        ua, da = up.best_ask(), down.best_ask()
        if not ua or not da:
            return "missing_asks", "缺卖一"
        filled = self._pick_first_leg_side(up, down)
        found = self._first_leg_side_reject(market, filled, shares, up, down, now_ts)
        rule = "按卖一数量反向选中" if self._reverse_first_leg() else "按卖一数量选中"
        if found is None:
            return "price_cap", f"第一腿选中 {filled} 后不满足价格上限、可撤出或深度要求"
        code, detail = found
        return code, f"第一腿{rule} {filled} 被拒：{detail}"

    def _try_open_first_leg(
        self, market: Market, up: Book, down: Book, now_ts: int,
    ) -> list[tuple[OrderIntent, dict]]:
        """First-leg entry checklist. Read this when changing entry rules.

        1. Market must be accepting orders, complement-priced, and allowlisted.
        2. Daily-loss halt and other fail-closed halts block new entries only.
           Completing an already-booked second leg may still run. Unwind of
           booked inventory still runs only when HOLD_TO_SETTLEMENT is false;
           when true, held inventory is not force-unwound by the halt.
        3. Time guard: 5-minute windows use max(ENTRY_GUARD_SEC,
           ENTRY_GUARD_SEC_5M) (defaults 120 and 180). Other windows use
           ENTRY_GUARD_SEC (default 120). 5-minute markets are not disabled.
        4. Do not stack a first leg: MAX_PENDING_LEGS, an already-open first
           leg / unhedged inventory, or a recorded hedge failure on this window.
        5. Size by both-leg cost, cash and SIZE_FRACTION. Both legs must meet
           the ~$1 minimum notional. Residual after fees must be positive, then
           residual minus 0.01/share second-leg slip buffer must clear MIN_NET_EDGE.
        6. Side selection compares displayed best-ask sizes. Default: if Up
           size <= Down size, buy Up, else buy Down. REVERSE_FIRST_LEG=true
           flips that (thicker first; equal size -> Down). Then only that
           side is filtered:
           - best ask may not exceed FIRST_LEG_MAX_PRICE (0 means uncapped);
           - same-side bids must absorb the size we would send at prices
             >= entry - UNWIND_MAX_SLIP; size may shrink to what is unwindable;
             if the best bid is already worse than entry by UNWIND_MAX_SLIP,
             skip rather than selling through;
           - the opposite displayed best-ask size must be at least
             SECOND_LEG_DEPTH_MULT times that intended size (pass/fail, no
             shrink). If the chosen side fails, do not fall back to the other.
        7. Persistence: the same post-fee residual (minus the 0.01 slip buffer)
           must have stayed qualified continuously for EDGE_PERSIST_SEC
           across at least two book observations. A one-flash
           edge is not enough; if it disappears and returns, or a sampling gap
           longer than EDGE_SAMPLE_GAP_SEC (default 8) appears, the timer
           restarts. 30s REST-only spacing and reconnect/stale-skip holes
           are gaps; normal WebSocket ticks and 2s REST fallback polls are not.
        8. Stability: if EDGE_STABILITY_SEC is 0, this mid/best-ask window is
           off and is not required. When the window is on, over a continuous
           observation that actually covers EDGE_STABILITY_SEC, both legs'
           mid prices and both legs' best asks may each move by at most
           EDGE_STABILITY_MAX_MOVE. Mid or ask over the cap blocks entry.
           The covering-window opposite-depth check also runs only when
           the stability window is on.
        9. There is no cheaper-side fallback and no FIRST_LEG_THIN_RATIO gate.
        10. Submit a FAK buy for the chosen side only.
        """
        if not market.accepting_orders:
            return self._reject_first_leg(market, now_ts, "not_accepting", "未接受订单")
        if not self.market_pricing_ok(market):
            return self._reject_first_leg(market, now_ts, "pricing", self._pricing_reject_detail(market))
        if not self._market_allowed(market):
            return []
        if self._daily_loss_halted():
            return self._reject_first_leg(market, now_ts, "daily_loss", self._daily_loss_reject_detail())
        if self.trading_fail_closed():
            return self._reject_first_leg(market, now_ts, "fail_closed", self._fail_closed_reject_detail())
        remain = market.end_unix - now_ts
        guard = self._entry_guard_sec(market)
        if remain < guard:
            return self._reject_first_leg(
                market, now_ts, "entry_guard",
                f"时间保护：距结束还剩 {int(remain)} 秒，需至少 {int(guard)} 秒",
            )
        if self.cfg.max_pending_legs > 0 and len(self.markets_with_open_first_leg_risk()) >= self.cfg.max_pending_legs:
            n_risk = len(self.markets_with_open_first_leg_risk())
            return self._reject_first_leg(
                market, now_ts, "max_pending",
                f"挂单已满：已有未完成第一腿风险的市场 {n_risk} 个，上限 {self.cfg.max_pending_legs}",
            )
        key = market.key()
        if self.has_open_first_leg_risk(key):
            return self._reject_first_leg(market, now_ts, "open_first_leg", "已有未对冲仓，不再叠开第一腿")
        if self.entry_blocked_after_hedge_fail(key):
            return self._reject_first_leg(market, now_ts, "hedge_fail", "对冲失败后本窗口不再开第一腿")

        budget = self._budget()
        shares, size_reason = max_tradeable_shares(
            up, down, market, self.available_cash(), budget=budget, cost_mode="both_legs"
        )
        if shares <= 0:
            return self._reject_first_leg(market, now_ts, "shares", self._shares_reject_detail(size_reason))
        ua, da = up.best_ask(), down.best_ask()
        if not ua or not da:
            return self._reject_first_leg(market, now_ts, "missing_asks", "缺卖一")
        if self._edge_clears(market, shares, ua[0], da[0]) is None:
            return self._reject_first_leg(
                market, now_ts, "net_edge",
                self._net_edge_reject_detail(market, shares, ua[0], da[0]),
            )
        if not self._persistence_and_stability_ok(key, now_ts):
            code, detail = self._persist_stability_reject(key, now_ts)
            return self._reject_first_leg(market, now_ts, code, detail)

        chosen = self._select_first_leg(market, up, down, shares, now_ts=now_ts)
        if chosen is None:
            code, detail = self._select_first_leg_reject(market, up, down, shares, now_ts)
            return self._reject_first_leg(market, now_ts, code, detail)
        filled, other, px, fee, shares = chosen
        quote = residual_after_fees(shares, ua[0], da[0], market.fee_rate, market.fee_exponent)

        self.state.token_map[key] = {
            "Up": market.up_token,
            "Down": market.down_token,
            "condition_id": str(market.condition_id),
        }
        intent = OrderIntent(
            token_id=self.token_for(market, filled),
            side=Side.BUY,
            price=float(px),
            size=float(shares),
            market_question=market.title,
            reason=f"arb 第一腿 {filled} @ {px}，观察残余={quote['residual']}（FAK）",
            kind="first_leg",
            fak=True,
            max_price=float(px),
        )
        info = {"kind": "first_leg", "market_key": key, "filled_side": filled,
                "other_side": other, "shares": str(shares), "price": str(px), "fee": str(fee)}
        return [(intent, info)]

    def bind_risk(self, risk) -> None:
        """Attach RiskManager so the day-loss anchor lives in risk_state."""
        self.risk = risk
        if risk is None:
            return
        today = shanghai_today()
        if getattr(risk, "date", None) == today and risk.day_start_realized is not None:
            self._day_date = today
            self._day_start_realized = d(risk.day_start_realized)

    def bind_position_ops(self, ops) -> None:
        """Attach LiveExecutor (or test double) for official merge/redeem calls."""
        self._position_ops = ops


    def _market_allowed(self, market: Market) -> bool:
        raw = getattr(self.cfg, "market_allowlist", "") or ""
        if isinstance(raw, str):
            allowed = {x.strip().lower() for x in raw.split(",") if x.strip()}
        else:
            allowed = {str(x).strip().lower() for x in raw if str(x).strip()}
        if not allowed:
            return True
        return str(getattr(market, "asset", "")).lower() in allowed

    def market_allowed(self, market: Market) -> bool:
        """Public allowlist check used to gate first-leg entry."""
        return self._market_allowed(market)

    def _pop_pending(self, key: str) -> None:
        self.state.pending.pop(key, None)
        self._balance_blocked_until.pop(key, None)
        self._exec_retry_after.pop(key, None)

    def request_reconcile(self) -> None:
        """请主循环尽快拉一次交易所快照（例如撤腿报余额不足之后）。"""
        self._want_reconcile = True

    def consume_reconcile_request(self) -> bool:
        wanted = bool(self._want_reconcile)
        self._want_reconcile = False
        return wanted

    @staticmethod
    def _is_allowance_insufficient(reason: str | None) -> bool:
        """True only for allowance-only rejects (not mixed balance messages)."""
        text = str(reason or "").lower()
        if not text:
            return False
        has_allowance = (
            "allowance" in text or "授权不足" in text or "授权不够" in text
        )
        has_balance = (
            "balance" in text or "余额" in text or "fund" in text
        )
        return bool(has_allowance and not has_balance)

    @staticmethod
    def _is_balance_insufficient(reason: str | None) -> bool:
        """True for balance-shortage rejects, including mixed balance/allowance text.

        Allowance-only rejects are handled by _is_allowance_insufficient and
        must not enter the balance-snapshot wait / clear path.
        """
        if ArbStrategy._is_allowance_insufficient(reason):
            return False
        text = str(reason or "").lower()
        if "not enough balance" in text or "balance is not enough" in text:
            return True
        if "not enough balance / allowance" in text:
            return True
        if "insufficient balance" in text or "insufficient funds" in text:
            return True
        if "余额不足" in text:
            return True
        return False

    UNWIND_BALANCE_WAIT_SEC = 3.0
    # After a FAK unwind/second-leg miss (no match), wait this long before retrying.
    EXEC_RETRY_COOLDOWN_SEC = 2.0

    def _balance_wait_open(self, key: str, now_ts: float, token_id: str = "", shares=None) -> bool:
        """True 表示此刻不要再发撤腿/补腿，先等快照或短等待。"""
        until = self._balance_blocked_until.get(key)
        if until is None:
            return False
        if token_id and self._exchange_sizes:
            real = self._exchange_sizes.get(token_id)
            if real is not None and real > 0 and (shares is None or real >= shares):
                self._balance_blocked_until.pop(key, None)
                return False
        if float(now_ts) < float(until):
            return True
        # 等待已过仍允许再试，避免没有快照时一直卡住。
        return False

    def ensure_loss_anchor(self) -> Decimal:
        """Asia/Shanghai day-start realized. Never retake current realized on the same day."""
        today = shanghai_today()
        current = self.ledger.realized_pnl
        risk = getattr(self, "risk", None)

        if risk is not None:
            if self._day_date == today and self._day_start_realized is not None:
                # Seed risk_state if this process already has a same-day arb_state anchor
                # and risk has not stored one yet (and it is not a true new-day roll).
                if (
                    getattr(risk, "date", None) == today
                    and risk.day_start_realized is None
                    and not getattr(risk, "_need_new_day_anchor", False)
                ):
                    risk.day_start_realized = float(self._day_start_realized)
                    risk._save()
                    return self._day_start_realized
            base = risk.ensure_day_anchor(current)
            self._day_date = today
            self._day_start_realized = d(base)
            return self._day_start_realized

        if self._day_date == today and self._day_start_realized is not None:
            return self._day_start_realized
        if self._day_date and self._day_date != today:
            self._day_date = today
            self._day_start_realized = current
            self._day_halt_announced = False
            return self._day_start_realized
        self._day_date = today
        if self._day_start_realized is None:
            self._day_start_realized = Decimal("0")
        self._day_halt_announced = False
        return self._day_start_realized

    def daily_realized_loss(self) -> Decimal:
        return self.ensure_loss_anchor() - self.ledger.realized_pnl

    def _daily_loss_halted(self) -> bool:
        limit = float(getattr(self.cfg, "daily_loss_limit", 0) or 0)
        if limit <= 0:
            return False
        loss = self.daily_realized_loss()
        halted = loss >= d(limit)
        if halted and not self._day_halt_announced:
            self._day_halt_announced = True
            print(f"[策略] 当日实现亏损已达上限 {limit} USDC（日初已实现 {self._day_start_realized}，"
                  f"当前 {self.ledger.realized_pnl}），今天不再开新仓（补腿/撤腿不受影响）")
        return halted

    def fail_closed(self, reason: str) -> None:
        """Stop new first legs. Hedge/unwind of already-booked inventory may still run."""
        text_reason = str(reason or "").strip()
        if not text_reason:
            return
        reasons = getattr(self, "_fail_closed_reasons", None)
        if not isinstance(reasons, set):
            self._fail_closed_reasons = set()
            reasons = self._fail_closed_reasons
        already = text_reason in reasons
        reasons.add(text_reason)
        if already:
            if self._fail_closed_reason is None:
                self._fail_closed_reason = text_reason
            return
        if self._fail_closed_reason is None:
            self._fail_closed_reason = text_reason
            print(f"[策略] 停机闭合，不再开第一腿：{text_reason}")
        elif text_reason not in self._fail_closed_reason:
            # Keep the first reason, but record an additional cause.
            self._fail_closed_reason = f"{self._fail_closed_reason}；{text_reason}"
            print(f"[策略] 停机闭合补充原因：{text_reason}")

    def block_new_second_legs(self, reason: str = "") -> None:
        """Stop buying a second leg; booked-inventory unwinds may still run."""
        text_reason = str(reason or "")
        self._block_new_second_legs_reasons.add(text_reason)
        if self._block_new_second_legs:
            return
        self._block_new_second_legs = True
        extra = f"（{reason}）" if reason else ""
        print(f"[策略] 停机闭合后不再发第二腿{extra}")

    def clear_fail_closed(self, reason: str) -> None:
        """Lift this reason only. Other recorded reasons keep fail_closed.

        An empty reason cannot clear. A halt recorded with a different
        text also stays, because that entry is not this reason.
        """
        text_reason = str(reason or "").strip()
        if not text_reason:
            return
        reasons = getattr(self, "_fail_closed_reasons", None)
        if not isinstance(reasons, set):
            return
        if text_reason not in reasons:
            return
        reasons.discard(text_reason)
        if reasons:
            parts = [
                part for part in str(self._fail_closed_reason or "").split("；")
                if part in reasons
            ]
            for leftover in reasons:
                if leftover not in parts:
                    parts.append(leftover)
            self._fail_closed_reason = "；".join(parts)
            print(
                f"[策略] 已解除停机闭合原因：{text_reason}；"
                f"仍因其他原因停机闭合：{self._fail_closed_reason}"
            )
        else:
            self._fail_closed_reason = None
            print(f"[策略] 已解除停机闭合原因：{text_reason}，可按原规则再开第一腿")

    def clear_second_leg_block(self, reason: str) -> None:
        """Lift this reason only. Other recorded reasons keep the block.

        An empty reason cannot clear the block. A block recorded with an
        empty reason also stays, because that entry is not this reason.
        """
        text_reason = str(reason or "").strip()
        if not text_reason:
            return
        reasons = getattr(self, "_block_new_second_legs_reasons", None)
        if not isinstance(reasons, set):
            return
        reasons.discard(text_reason)
        if self._block_new_second_legs and not reasons:
            self._block_new_second_legs = False

    def trading_fail_closed(self) -> bool:
        reasons = getattr(self, "_fail_closed_reasons", None)
        if isinstance(reasons, set) and reasons:
            return True
        return bool(self._fail_closed_reason)

    def fail_closed_reason(self) -> str | None:
        return self._fail_closed_reason

    def may_persist_state(self) -> bool:
        """False when the existing state file is damaged and must be kept as-is."""
        return not self._state_unreadable

    def available_cash(self) -> Decimal:
        """Cash available for new buys: ledger minus reservations, capped by exchange.

        Dry-run uses the shadow ledger only. Live takes
        min(ledger_available, exchange_available) and fail-closes (returns 0)
        when exchange cash is unknown — never falls back to ledger-only.
        Exchange cash is a budget ceiling; it never overwrites ledger.cash.
        """
        reserved = self._reserved_cash if self._reserved_cash > 0 else Decimal("0")
        ledger_avail = self.ledger.cash - reserved
        if ledger_avail < 0:
            ledger_avail = Decimal("0")
        if bool(getattr(self.cfg, "dry_run", False)):
            return _q(ledger_avail)
        if not self._have_exchange_cash or self._exchange_cash is None:
            return Decimal("0")
        exchange_avail = self._exchange_cash - reserved
        if exchange_avail < 0:
            exchange_avail = Decimal("0")
        capped = ledger_avail if ledger_avail <= exchange_avail else exchange_avail
        return _q(capped)

    def reserve_cash(self, reservation_id: str, amount) -> None:
        """Lock a conservative USDC amount until the official fill is booked or dropped."""
        rid = str(reservation_id or "")
        if not rid:
            return
        try:
            amount = d(amount)
        except Exception:
            return
        if amount <= 0:
            return
        prev = self._cash_reservations.get(rid, Decimal("0"))
        if amount <= prev:
            return
        self._reserved_cash = _q(self._reserved_cash + (amount - prev))
        self._cash_reservations[rid] = amount

    def release_cash_reservation(self, reservation_id: str) -> Decimal:
        """Drop a reservation and return the amount that was locked (0 if none)."""
        rid = str(reservation_id or "")
        if not rid:
            return Decimal("0")
        amt = self._cash_reservations.pop(rid, Decimal("0"))
        if amt:
            left = self._reserved_cash - amt
            self._reserved_cash = _q(left) if left > 0 else Decimal("0")
        return amt

    @staticmethod
    def market_pricing_ok(market: Market) -> bool:
        """Skip markets the paper collector would also refuse to fill.

        complement_ok=False means outcomes are not the official Up/Down pair.
        fee_schedule_missing means fee_rate was forced to 0 and residual would
        be too optimistic.
        """
        if getattr(market, "complement_ok", True) is False:
            return False
        if getattr(market, "fee_schedule_missing", False):
            return False
        return True

    def set_marks(self, marks: dict | None) -> None:
        """Inventory marks keyed by market, as produced by marks_from_books."""
        self._marks = marks or {}

    def update_marks_for(self, key: str, up: Book | None, down: Book | None) -> None:
        pair = marks_from_books({key: {"Up": up, "Down": down}})
        self._marks.update(pair)

    def _budget(self, marks: dict | None = None) -> Decimal:
        """单次开仓预算：size_fraction × 按买价计价的权益，不超过可用现金（纸面同一规则）"""
        equity = self.equity(marks)
        return position_budget(self.available_cash(), equity, d(self.cfg.size_fraction))

    def equity(self, marks: dict | None = None) -> Decimal:
        used = self._marks if marks is None else marks
        return self.ledger.mark_equity(used or {})

    def _condition_id_for(self, key: str, market: Market | None = None) -> str | None:
        if market is not None:
            cid = getattr(market, "condition_id", None)
            if cid:
                return str(cid)
        tm = self.state.token_map.get(key) or {}
        cid = tm.get("condition_id")
        return str(cid) if cid else None

    def _remember_condition_id(self, key: str, market: Market | None = None, condition_id: str | None = None) -> None:
        cid = condition_id or (getattr(market, "condition_id", None) if market is not None else None)
        if not key or not cid:
            return
        tm = self.state.token_map.setdefault(key, {})
        tm["condition_id"] = str(cid)
        if market is not None:
            tm.setdefault("Up", market.up_token)
            tm.setdefault("Down", market.down_token)

    def _book_merge_success(self, key: str, shares) -> dict:
        """Credit ledger cash after a successful (or dry-run) complement merge."""
        shares = d(shares)
        credit = self.ledger.merge(key, shares)
        self._note_shadow_merge(key, shares)
        p = self.state.pending.get(key)
        if p is not None:
            if p.shares > shares:
                remain = p.shares - shares
                p.entry_fee = p.entry_fee * remain / p.shares
                p.shares = remain
            else:
                self._pop_pending(key)
        return {
            "kind": "merge",
            "market_key": key,
            "shares": str(shares),
            "credit": str(credit),
        }

    # ---------- 链上 merge/redeem 生命周期（防重复提交）----------
    _CHAIN_UNRESOLVED = ("submitted", "confirming", "unknown")

    @staticmethod
    def _chain_op_key(op: str, key: str) -> str:
        return f"{op}:{key}"

    def _persist_chain_state_now(self) -> bool:
        """Durably write arb_state.json now (chain tx submitted / status change).

        Returns True only when the write really happened. A damaged state file
        (_state_unreadable) makes save_state skip the write silently, which
        counts as not persisted.
        """
        if self._state_unreadable:
            print("[链上] 状态文件损坏或无法解析，链上交易状态无法落盘")
            return False
        hook = self._persist_hook
        try:
            if callable(hook):
                hook()
            else:
                self.save_state()
        except Exception as e:  # noqa: BLE001
            print(f"[链上] 链上交易状态写入失败: {e}")
            return False
        if self._state_unreadable:
            return False
        return True

    def _chain_record(self, op: str, key: str) -> dict | None:
        return self._chain_ops.get(self._chain_op_key(op, key))

    def _set_chain_record(self, op: str, key: str, **fields) -> dict:
        ck = self._chain_op_key(op, key)
        rec = self._chain_ops.get(ck)
        if rec is None:
            rec = {"op": op, "market_key": key, "status": "submitted", "booked": False}
            self._chain_ops[ck] = rec
        rec.update(fields)
        rec["updated_at"] = time.time()
        return rec

    def _query_chain_record(self, rec: dict) -> str:
        """Ask the executor for the earlier tx status. Never submits."""
        ops = self._position_ops
        query = getattr(ops, "query_position_tx", None) if ops is not None else None
        if not callable(query):
            return "unknown"
        ck = self._chain_op_key(str(rec.get("op")), str(rec.get("market_key")))
        handle = self._chain_handles.get(ck)
        try:
            res = query(
                transaction_id=rec.get("transaction_id"),
                transaction_hash=rec.get("transaction_hash"),
                handle=handle,
            )
        except Exception:  # noqa: BLE001
            return "unknown"
        if isinstance(res, dict):
            status = str(res.get("status") or "unknown")
        else:
            status = str(res or "unknown")
        if status not in ("confirmed", "failed", "pending", "unknown"):
            status = "unknown"
        return status

    def prior_chain_op_needs_query(self, op: str, key: str) -> bool:
        """Event-loop side: does the earlier record need a network status query?"""
        rec = self._chain_record(op, key)
        if rec is None:
            return False
        return str(rec.get("status") or "") not in ("confirmed", "failed")

    def query_prior_chain_op_network(self, op: str, key: str) -> str:
        """Worker-thread side: network status query only. Does not mutate or persist."""
        rec = self._chain_record(op, key)
        if rec is None:
            return "unknown"
        return self._query_chain_record(dict(rec))

    def apply_prior_chain_query(self, op: str, key: str, q: str) -> str:
        """Event-loop side: apply a queried status, persist, and decide."""
        rec = self._chain_record(op, key)
        if rec is None:
            return "clear"
        status = str(rec.get("status") or "")
        if status == "confirmed":
            return "confirmed" if not rec.get("booked") else "clear"
        if status == "failed":
            return "clear"
        return self._apply_prior_query_result(op, key, rec, q)

    def _apply_prior_query_result(self, op: str, key: str, rec: dict, q: str) -> str:
        label = "merge" if op == "merge" else "redeem"
        if q == "confirmed":
            rec["status"] = "confirmed"
            self._persist_chain_state_now()
            print(f"[链上] {key} 上一笔 {label} 已确认成功")
            return "confirmed"
        if q == "failed":
            rec["status"] = "failed"
            self._persist_chain_state_now()
            print(f"[链上] {key} 上一笔 {label} 已确认失败，可以重新提交")
            return "clear"
        rec["status"] = "confirming" if q == "pending" else "unknown"
        print(
            f"[链上] {key} 上一笔 {label} 结果仍不明确（{q}），本轮不再提交 {label}，"
            f"等待下次查询"
        )
        return "blocked"

    # ---- split chain job: event loop persists, worker thread only does network ----
    def chain_submit_mode(self) -> str:
        ops = self._position_ops
        if ops is not None and callable(getattr(ops, "submit_position_tx", None)):
            return "split"
        return "legacy"

    def chain_submit_network(self, job: dict):
        """Worker thread: submit only. No strategy state, no persistence."""
        op = str(job.get("op"))
        submit = getattr(self._position_ops, "submit_position_tx")
        try:
            return submit(
                op, condition_id=job.get("condition_id"),
                shares=job.get("shares"), metadata=job.get("metadata"),
            )
        except Exception as e:  # noqa: BLE001
            return {"submitted": False, "error": str(e)}

    def chain_legacy_network(self, job: dict):
        """Worker thread: legacy combined submit+wait. No state, no persistence."""
        op = str(job.get("op"))
        fn_name = "merge_positions" if op == "merge" else "redeem_positions"
        fn = getattr(self._position_ops, fn_name, None) if self._position_ops is not None else None
        if not callable(fn):
            return {"ok": False, "status": "failed", "error": f"missing {fn_name}", "not_sent": True}
        try:
            if op == "merge":
                return fn(condition_id=job.get("condition_id"), shares=job.get("shares"),
                          metadata=job.get("metadata"))
            return fn(condition_id=job.get("condition_id"), metadata=job.get("metadata"))
        except Exception as e:  # noqa: BLE001
            return {"ok": False, "status": "unknown", "error": str(e)}

    def record_chain_submit_result(self, job: dict, sub) -> tuple[dict | None, object]:
        """Event loop: record the submit outcome durably.

        Returns (final_result, handle). final_result is not None when the job
        ends here (not submitted / unknown / persist failure); otherwise the
        caller waits on handle in a worker thread.
        """
        op = str(job.get("op"))
        key = str(job.get("market_key"))
        ck = self._chain_op_key(op, key)
        if not isinstance(sub, dict) or not sub.get("submitted"):
            err = str((sub or {}).get("error") or "") if isinstance(sub, dict) else ""
            if isinstance(sub, dict) and sub.get("not_sent"):
                self._set_chain_record(op, key, status="failed", error=err)
                self._persist_chain_state_now()
                return {"status": "failed", "error": err}, None
            self._set_chain_record(op, key, status="unknown", error=err)
            self._persist_chain_state_now()
            return {"status": "unknown", "error": err}, None
        handle = sub.get("handle")
        if handle is not None:
            self._chain_handles[ck] = handle
        self._set_chain_record(
            op, key, status="confirming",
            transaction_id=sub.get("transaction_id"),
            transaction_hash=sub.get("transaction_hash"),
        )
        if not self._persist_chain_state_now():
            return self._chain_persist_failed_after_submit(op, key), None
        return None, handle

    def chain_wait_network(self, handle, shares_hint=None):
        """Worker thread: wait/query only. No strategy state, no persistence."""
        wait = getattr(self._position_ops, "wait_position_tx", None)
        try:
            return wait(handle, shares_hint=shares_hint) if callable(wait) else None
        except Exception as e:  # noqa: BLE001
            return {"ok": False, "status": "unknown", "error": str(e)}

    def _resolve_prior_chain_op(self, op: str, key: str) -> str:
        """Before a new submit: settle the fate of an earlier unresolved tx.

        Returns "clear" (may submit), "confirmed" (earlier tx confirmed, caller
        books), or "blocked" (still unresolved -> do not submit again).
        """
        rec = self._chain_record(op, key)
        if rec is None:
            return "clear"
        status = str(rec.get("status") or "")
        if status == "confirmed":
            return "confirmed" if not rec.get("booked") else "clear"
        if status == "failed":
            return "clear"
        q = self._query_chain_record(rec)
        label = "merge" if op == "merge" else "redeem"
        if q == "confirmed":
            rec["status"] = "confirmed"
            self._persist_chain_state_now()
            print(f"[链上] {key} 上一笔 {label} 已确认成功")
            return "confirmed"
        if q == "failed":
            rec["status"] = "failed"
            self._persist_chain_state_now()
            print(f"[链上] {key} 上一笔 {label} 已确认失败，可以重新提交")
            return "clear"
        rec["status"] = "confirming" if q == "pending" else "unknown"
        print(
            f"[链上] {key} 上一笔 {label} 结果仍不明确（{q}），本轮不再提交 {label}，"
            f"等待下次查询"
        )
        return "blocked"

    def _live_chain_call(self, op: str, key: str, *, condition_id: str, shares=None,
                         metadata: str | None = None) -> dict:
        """Submit (if allowed) and wait for a live merge/redeem with persistence.

        Returns {"status": confirmed|failed|unknown|blocked|deferred, ...}.
        - deferred: queued for the async runtime (executed in a worker thread).
        - blocked: an earlier tx is unresolved and could not be confirmed.
        Ledger booking is the caller's job and only on confirmed.
        """
        if self._chain_op_key(op, key) in self._chain_inflight:
            # A worker thread is submitting/waiting this tx right now.
            return {"status": "blocked"}
        prior = self._resolve_prior_chain_op(op, key)
        if prior == "confirmed":
            rec = self._chain_record(op, key) or {}
            return {"status": "confirmed", "from_prior": True, "shares": rec.get("shares")}
        if prior == "blocked":
            return {"status": "blocked"}
        if self._defer_chain_ops:
            self._deferred_chain_jobs.append({
                "op": op, "market_key": key, "condition_id": condition_id,
                "shares": None if shares is None else str(shares), "metadata": metadata,
            })
            return {"status": "deferred"}
        return self.execute_chain_job({
            "op": op, "market_key": key, "condition_id": condition_id,
            "shares": None if shares is None else str(shares), "metadata": metadata,
        })

    def prepare_chain_submission(self, job: dict) -> dict | None:
        """Record 'submitted' durably before the network submit.

        Returns the record, or None when the pre-submit write failed. In that
        case the in-memory record is restored to what it was before, so this
        process is not left blocked on a tx that was never sent.
        """
        op = str(job.get("op"))
        key = str(job.get("market_key"))
        ck = self._chain_op_key(op, key)
        prev = self._chain_ops.get(ck)
        prev_copy = dict(prev) if isinstance(prev, dict) else None
        rec = self._set_chain_record(
            op, key, status="submitted", shares=job.get("shares"),
            transaction_id=None, transaction_hash=None, booked=False,
        )
        if not self._persist_chain_state_now():
            if prev_copy is None:
                self._chain_ops.pop(ck, None)
            else:
                self._chain_ops[ck] = prev_copy
            label = "merge" if op == "merge" else "redeem"
            print(
                f"[链上] {key} 提交前 {label} 状态未能落盘，本次不提交网络交易，"
                f"已恢复内存记录，等待下次重试"
            )
            return None
        return rec

    def _chain_persist_failed_after_submit(self, op: str, key: str) -> dict:
        """A tx may already be on the network but its status was not persisted."""
        self._set_chain_record(op, key, status="unknown")
        self._persist_chain_state_now()
        label = "merge" if op == "merge" else "redeem"
        print(
            f"[链上] {key} {label} 已提交但状态写入失败，记为 unknown，"
            f"后续不再提交，等待查询上一笔交易"
        )
        return {"status": "unknown", "error": "chain state persist failed after submit"}

    def execute_chain_job(self, job: dict) -> dict:
        """Synchronous submit + wait. Call from a worker thread when offloading."""
        op = str(job.get("op"))
        key = str(job.get("market_key"))
        ops = self._position_ops
        submit = getattr(ops, "submit_position_tx", None) if ops is not None else None
        ck = self._chain_op_key(op, key)
        if callable(submit):
            if self.prepare_chain_submission(job) is None:
                return {"status": "blocked", "error": "chain state persist failed before submit"}
            try:
                sub = submit(
                    op, condition_id=job.get("condition_id"),
                    shares=job.get("shares"), metadata=job.get("metadata"),
                )
            except Exception as e:  # noqa: BLE001
                sub = {"submitted": False, "error": str(e)}
            if not isinstance(sub, dict) or not sub.get("submitted"):
                err = str((sub or {}).get("error") or "") if isinstance(sub, dict) else ""
                if isinstance(sub, dict) and sub.get("not_sent"):
                    # Definitely not sent (missing id / SDK method / zero amount).
                    self._set_chain_record(op, key, status="failed", error=err)
                    self._persist_chain_state_now()
                    return {"status": "failed", "error": err}
                self._set_chain_record(op, key, status="unknown", error=err)
                self._persist_chain_state_now()
                return {"status": "unknown", "error": err}
            handle = sub.get("handle")
            if handle is not None:
                self._chain_handles[ck] = handle
            self._set_chain_record(
                op, key, status="confirming",
                transaction_id=sub.get("transaction_id"),
                transaction_hash=sub.get("transaction_hash"),
            )
            if not self._persist_chain_state_now():
                # Submitted: the tx id is known but not durable. Do not wait
                # and book; leave it unknown for a later status query.
                return self._chain_persist_failed_after_submit(op, key)
            wait = getattr(ops, "wait_position_tx", None)
            try:
                res = wait(handle, shares_hint=sub.get("shares")) if callable(wait) else None
            except Exception as e:  # noqa: BLE001
                res = {"ok": False, "status": "unknown", "error": str(e)}
            return self._finish_chain_wait(op, key, res)
        # Legacy ops exposing only merge_positions/redeem_positions (tests).
        fn_name = "merge_positions" if op == "merge" else "redeem_positions"
        fn = getattr(ops, fn_name, None) if ops is not None else None
        if not callable(fn):
            return {"status": "failed", "error": f"missing {fn_name}", "not_sent": True}
        if self.prepare_chain_submission(job) is None:
            return {"status": "blocked", "error": "chain state persist failed before submit"}
        try:
            if op == "merge":
                res = fn(condition_id=job.get("condition_id"), shares=job.get("shares"),
                         metadata=job.get("metadata"))
            else:
                res = fn(condition_id=job.get("condition_id"), metadata=job.get("metadata"))
        except Exception as e:  # noqa: BLE001
            res = {"ok": False, "status": "unknown", "error": str(e)}
        return self._finish_chain_wait(op, key, res)

    def _finish_chain_wait(self, op: str, key: str, res) -> dict:
        if not isinstance(res, dict):
            res = {"ok": False, "status": "unknown", "error": "non-dict chain result"}
        out = dict(res)
        if res.get("ok"):
            status = "confirmed"
        else:
            status = str(res.get("status") or "")
            if status not in ("failed", "unknown", "pending"):
                # Legacy callers return ok=False for both explicit failure and
                # ambiguous errors; without a tx id we cannot query later, so
                # keep legacy behaviour only when nothing was recorded.
                status = "failed" if not (res.get("transaction_id") or res.get("transaction_hash")) else "unknown"
            if status == "pending":
                status = "confirming"
        fields = {"status": status}
        if res.get("transaction_id"):
            fields["transaction_id"] = res.get("transaction_id")
        if res.get("transaction_hash"):
            fields["transaction_hash"] = res.get("transaction_hash")
        if res.get("shares") is not None and op == "merge":
            fields["result_shares"] = str(res.get("shares"))
        self._set_chain_record(op, key, **fields)
        if not self._persist_chain_state_now() and status != "failed":
            # The tx was sent (submitted record was persisted before submit).
            # Its final status is not durable: do not book, keep it unknown
            # and let a later query settle it.
            self._chain_persist_failed_after_submit(op, key)
            out["status"] = "unknown"
            return out
        out["status"] = status
        return out

    def mark_chain_booked(self, op: str, key: str) -> None:
        rec = self._chain_record(op, key)
        if rec is not None:
            rec["booked"] = True

    def merge_paired_inventory(self, market_key: str | None = None) -> list[dict]:
        """Merge complementary inventory: dry-run books locally; live merges on-chain first.

        Live (DRY_RUN=false): call the official SDK merge, then credit ledger
        cash only for the amount that succeeded. On failure, keep both legs and
        do not pretend cash returned (fail-closed). Dry-run keeps the previous
        ledger-only path.
        """
        if market_key is None:
            keys = list(self.ledger.positions)
        else:
            keys = [market_key]
        events: list[dict] = []
        dry = bool(getattr(self.cfg, "dry_run", False))
        for key in keys:
            pos = self.ledger.positions.get(key)
            if pos is None or pos.is_flat():
                continue
            shares = pos.up if pos.up <= pos.down else pos.down
            if shares <= 0:
                continue
            if dry:
                ev = self._book_merge_success(key, shares)
                ev["kind"] = "bookkeeping_merge"
                events.append(ev)
                print(
                    f"[策略] 记账合并 {key} {shares} 份，现金+{ev['credit']}"
                    f"（dry-run 影子账本）"
                )
                continue
            ops = self._position_ops
            merge_fn = getattr(ops, "merge_positions", None) if ops is not None else None
            if not callable(merge_fn):
                print(
                    f"[策略] {key} 有配对库存 {shares} 份，但未绑定实盘 merge 接口，"
                    f"本轮不记账合并（fail-closed，不虚增现金）"
                )
                continue
            if self.market_officially_resolved(key):
                # Resolved market: paired shares settle by redeem, never merge.
                note = (key, "merge-skip-resolved")
                if note not in self._resolved_merge_skip_logged:
                    self._resolved_merge_skip_logged.add(note)
                    print(f"[策略] {key} 官方结果已是 1/0，不再提交 merge，等待结算/赎回")
                continue
            condition_id = self._condition_id_for(key)
            if not condition_id:
                print(
                    f"[策略] {key} 缺少 condition_id，无法向交易所 merge，"
                    f"本轮不记账合并（fail-closed）"
                )
                continue
            result = self._live_chain_call(
                "merge", key, condition_id=condition_id, shares=shares,
                metadata=f"arb merge {key}",
            )
            status = str(result.get("status") or "")
            if status in ("deferred", "blocked"):
                continue
            if status != "confirmed":
                err = str(result.get("error") or "")
                extra = f"：{err}" if err else ""
                print(
                    f"[策略] {key} 交易所 merge 未确认成功（{status or 'failed'}）{extra}，"
                    f"保留未合并份额，不虚增现金"
                )
                continue
            merged = shares
            raw_shares = result.get("shares")
            if raw_shares is not None:
                try:
                    got = d(raw_shares)
                except Exception:
                    got = shares
                else:
                    if got > 0:
                        merged = got if got <= shares else shares
            if merged <= 0:
                print(f"[策略] {key} merge 回报份额无效，不记账")
                continue
            ev = self._book_merge_success(key, merged)
            ev["kind"] = "live_merge"
            self.mark_chain_booked("merge", key)
            events.append(ev)
            print(
                f"[策略] 交易所 merge 成功 {key} {merged} 份，现金+{ev['credit']}"
            )
        return events

    @staticmethod
    def _position_is_unhedged(pos) -> bool:
        """未对冲库存：任一侧份额或成本不为 0（不只看 pending 字典）。"""
        if pos is None:
            return False
        return (
            pos.up != 0 or pos.down != 0
            or pos.up_cost != 0 or pos.down_cost != 0
        )

    def has_unhedged_inventory(self, market_key: str) -> bool:
        return self._position_is_unhedged(self.ledger.positions.get(market_key))

    def markets_with_open_first_leg_risk(self) -> set[str]:
        keys = set(self._first_leg_submitted)
        keys.update(self.state.pending)
        for key, pos in self.ledger.positions.items():
            if self._position_is_unhedged(pos):
                keys.add(key)
        return keys

    def has_open_first_leg_risk(self, market_key: str) -> bool:
        """True if this market already has pending, unhedged inventory, or a submitted first leg."""
        if market_key in self._first_leg_submitted:
            return True
        if market_key in self.state.pending:
            return True
        if self.has_unhedged_inventory(market_key):
            return True
        return False

    def note_first_leg_submitted(self, market_key: str) -> None:
        self._first_leg_submitted.add(market_key)

    def clear_first_leg_submitted(self, market_key: str) -> None:
        self._first_leg_submitted.discard(market_key)

    def maybe_release_first_leg_submitted(
        self,
        market_key: str,
        *,
        has_in_flight_order: bool,
        has_unconfirmed: bool,
    ) -> bool:
        """Clear a stale first-leg lock only with official flat evidence.

        Never called unconditionally from _pop_pending. Requires:
        - market still in _first_leg_submitted
        - no pending leg
        - no unconfirmed fills / in-flight / unknown / submitting (caller flags)
        - no unhedged ledger inventory
        - a complete exchange snapshot confirming the market is flat (or has no
          official tokens / zero official size)
        """
        key = str(market_key or "")
        if not key or key not in self._first_leg_submitted:
            return False
        if key in self.state.pending:
            return False
        if has_in_flight_order or has_unconfirmed:
            return False
        if self.has_unhedged_inventory(key):
            return False
        if not self._have_exchange_snapshot:
            return False
        # Official flat: both sides 0 or unknown-token treated as 0 only when
        # the snapshot is present and the position side sizes are not positive.
        pos = self.ledger.positions.get(key)
        if pos is not None and not pos.is_flat():
            return False
        up = self._official_held(key, "Up")
        down = self._official_held(key, "Down")
        # None means no token mapping; treat as 0. Positive official size blocks.
        if up is not None and up > 0:
            return False
        if down is not None and down > 0:
            return False
        self._first_leg_submitted.discard(key)
        return True

    def note_unknown_submission(self, market_key: str, item: dict) -> None:
        """Persist an unknown place attempt into arb_state for restart recovery.

        Stores a JSON-safe OrderIntent (at least token_id/side/price/size/kind/fak)
        plus info needed to re-register fills tracking after restart.
        """
        key = str(market_key or "")
        if not key:
            return
        store = getattr(self, "_unknown_submissions_state", None)
        if store is None:
            store = {}
            self._unknown_submissions_state = store
        item = item or {}
        info = item.get("info") if isinstance(item.get("info"), dict) else {}
        info_safe = {
            str(k): v for k, v in info.items()
            if isinstance(v, (str, int, float, bool, type(None)))
        }
        intent = item.get("intent")
        intent_row = None
        if isinstance(intent, dict):
            intent_row = dict(intent)
        else:
            intent_row = order_intent_to_jsonable(intent)
        kind = info_safe.get("kind") or (intent_row or {}).get("kind") or item.get("kind")
        row = {
            "reason": str(item.get("reason") or ""),
            "ts": item.get("ts"),
            "order_id": item.get("order_id"),
            "kind": kind,
            "info": info_safe,
            "intent": intent_row,
        }
        store[key] = row
        if str(kind or "") == "first_leg":
            self.note_first_leg_submitted(key)

    def clear_unknown_submission(self, market_key: str) -> None:
        store = getattr(self, "_unknown_submissions_state", None)
        if isinstance(store, dict):
            store.pop(str(market_key or ""), None)

    def note_hedge_failed(self, market_key: str, reason: str = "", *, silent: bool = False) -> None:
        """Block a new first leg on this market window after a failed hedge."""
        if not market_key:
            return
        already = market_key in self.hedge_failed_keys
        self.hedge_failed_keys.add(market_key)
        if not already and not silent:
            extra = f"（{reason}）" if reason else ""
            print(f"[策略] {market_key} 对冲失败，本窗口不再开新的第一腿{extra}")

    def entry_blocked_after_hedge_fail(self, market_key: str) -> bool:
        return bool(market_key) and market_key in self.hedge_failed_keys

    @staticmethod
    def _first_leg_definitely_not_live(reason: str | None) -> bool:
        if reason is None:
            return True
        text = str(reason)
        if not text.strip():
            return True
        if "风控拦截" in text or text.startswith("PRE_CHECK"):
            return True
        if is_definite_zero_fill_reason(text):
            return True
        try:
            from order_guard import classify_hard_reject
        except Exception:
            return False
        return classify_hard_reject(text) is not None

    # ---------- 主入口：每张盘口变化时调用 ----------
    def on_books(self, market: Market, up: Book, down: Book, now_ts: int) -> list[tuple[OrderIntent, dict]]:
        key = market.key()
        self.update_marks_for(key, up, down)
        self.merge_paired_inventory(key)
        pair = hash_pair(up, down)
        # Always sample, even when the pair hash is unchanged: persistence and
        # mid stability are clock-based and need repeated observations.
        self._record_book_sample(market, up, down, now_ts)
        pending = self.state.pending.get(key)

        if pending is not None:
            # 盘口没变时：软超时（第二腿暂时补不上）或硬上限到了才重新评估。
            # HOLD_TO_SETTLEMENT=false 时，第二腿超填余量须按撤腿规则尽快卖，
            # 不能因为盘口没变就跳过；hold 模式下超填余量也持有到结算，不必强行重评。
            timeout = self._pending_timeout()
            hard = self._pending_hard_cap()
            age = now_ts - pending.opened_at
            same_book = self.state.last_hash.get(key) == pair
            due = (timeout > 0 and age >= timeout) or (age >= hard)
            force_recheck = pending.unwind_only and not self._hold_to_settlement()
            if same_book and not due and not force_recheck:
                result = []
            else:
                self.state.last_hash[key] = pair
                result = self._complete_or_unwind(
                    market, up, down, pending, now_ts, timer_only=same_book,
                )
            self._maybe_log_entry_reject_summary(now_ts)
            return result

        # 无挂单腿：即使 pair hash 未变也要继续评估，因为持续/稳定过滤靠时间推移。
        # 已提交的第一腿仍由 has_open_first_leg_risk 挡住，不会因此叠单。
        self.state.last_hash[key] = pair
        result = self._try_open_first_leg(market, up, down, now_ts)
        self._maybe_log_entry_reject_summary(now_ts)
        return result

    def _second_leg_depth_ok(self, other_book: Book, shares: Decimal) -> bool:
        """True iff opposite asks within the 0.01 slip buffer cover shares times the depth multiple.

        Same cumulative-depth rule as first-leg entry (ask_depth_at_or_below
        best ask + SECOND_LEG_SLIP_BUFFER, times SECOND_LEG_DEPTH_MULT).
        Unlike entry, the hedge size is not shrunk: insufficient depth means
        do not send a second leg that would walk past the buffer.
        """
        ask = other_book.best_ask()
        if not ask or shares <= 0:
            return False
        cap = ask[0] + self._second_leg_slip_buffer()
        depth = other_book.ask_depth_at_or_below(cap)
        mult = self._second_leg_depth_mult()
        need = shares if mult <= 0 else shares * mult
        return depth >= need

    def _second_leg_limit_px(self, other_book: Book, shares: Decimal) -> Decimal | None:
        """Executable ask price that can fill `shares` without walking past the slip buffer.

        If the best ask already covers the remaining shares, return that ask.
        Otherwise walk later levels up to best ask + 0.01 and use the worst
        price needed to accumulate `shares`. None if even `shares` (without
        the depth cushion) is not fillable inside the buffer.

        This is the current-book executable price, not the FAK order cap.
        `_second_leg_fak_max_px` may raise the submitted FAK max above this
        price up to the lock-profit / $1-per-share ceiling.
        """
        ask = other_book.best_ask()
        if not ask or shares <= 0:
            return None
        if ask[1] >= shares:
            return ask[0]
        cap = ask[0] + self._second_leg_slip_buffer()
        filled = Decimal("0")
        worst = ask[0]
        for px in sorted(other_book.asks):
            if px > cap:
                break
            sz = other_book.asks[px]
            if sz <= 0:
                continue
            filled += sz
            worst = px
            if filled >= shares:
                return worst
        return None

    def _second_leg_fak_max_px(
        self,
        executable_px: Decimal,
        shares: Decimal,
        entry_price: Decimal,
        entry_fee: Decimal,
        market: Market,
    ) -> Decimal:
        """Raise FAK max above the executable ask without buying away the lock.

        Returns the highest tick at or above ``executable_px`` where locked
        residual after official taker fees is still strictly greater than 0
        and combined Yes+No cost plus fees does not exceed $1 per share
        (total cost <= shares). Never below ``executable_px``. When there is
        no room above the executable price, returns that price unchanged.
        """
        shares = d(shares)
        px0 = d(executable_px)
        if shares <= 0:
            return px0

        tick = d(getattr(market, "tick_size", None) or "0.01")
        if tick <= 0 or tick >= 1:
            tick = Decimal("0.01")

        entry_cost = shares * d(entry_price) + d(entry_fee)
        rate = d(market.fee_rate)
        exp = d(getattr(market, "fee_exponent", Decimal("1")) or Decimal("1"))

        def _ok(px: Decimal) -> bool:
            if px <= 0 or px >= 1:
                return False
            fee = taker_fee(shares, px, rate, exp)
            total = entry_cost + shares * px + fee
            residual = shares - total
            return residual > 0 and total <= shares

        # Caller only completes when residual at the executable price is > 0;
        # if somehow it is not, do not invent a higher cap.
        if not _ok(px0):
            return px0

        best = px0
        cand = px0 + tick
        while cand <= Decimal("0.99"):
            if not _ok(cand):
                break
            best = cand
            cand += tick
        return best

    def _walk_unwind_bids(self, book: Book, shares: Decimal, floor: Decimal):
        """Walk bids from best to worst at prices >= floor until shares are filled.

        Returns (filled_size, worst_price, levels) where levels is a list of
        (price, size) actually used. Does not take size below the floor or
        beyond displayed depth. filled_size may be less than shares.
        """
        remaining = d(shares)
        floor = d(floor)
        filled = Decimal("0")
        worst = None
        levels: list[tuple[Decimal, Decimal]] = []
        if remaining <= 0:
            return Decimal("0"), None, levels
        for px in sorted(book.bids.keys(), reverse=True):
            if px < floor:
                break
            sz = book.bids[px]
            if sz is None or sz <= 0:
                continue
            take = sz if sz <= remaining else remaining
            if take <= 0:
                continue
            levels.append((px, take))
            filled += take
            worst = px
            remaining -= take
            if remaining <= 0:
                break
        return filled, worst, levels

    # ---------- 补腿或撤腿（移植自纸面模型 _complete_or_unwind）----------
    def _complete_or_unwind(self, market: Market, up: Book, down: Book,
                            p: PendingLeg, now_ts: int = 0,
                            timer_only: bool = False) -> list[tuple[OrderIntent, dict]]:
        other_book = down if p.filled_side == "Up" else up
        held_book = up if p.filled_side == "Up" else down
        other_ask = other_book.best_ask()
        held_bid = held_book.best_bid()
        # 补腿/撤腿必须用挂单腿的实际成交份额（含第一腿 FAK 超填），不是当初意图数量。
        if self._balance_wait_open(p.market_key, now_ts, p.token_id, p.shares):
            return []
        retry_after = self._exec_retry_after.get(p.market_key)
        if retry_after is not None and float(now_ts) < float(retry_after):
            return []
        shares = p.shares
        entry_cost = shares * p.entry_price + p.entry_fee

        can_complete = False
        complete_residual = None
        fee_other = None
        complete_px = None
        executable_px = None
        unwind_only = bool(getattr(p, "unwind_only", False))
        # 与开仓同一口径：0.01 滑点缓冲内的累计深度须覆盖份额 × SECOND_LEG_DEPTH_MULT。
        # 不再只看卖一这一层是否 >= 剩余份额；深度在后面几档但未超出缓冲时仍可补腿。
        if (not unwind_only and other_ask and self._second_leg_depth_ok(other_book, shares)
                and market.accepting_orders
                and self.market_pricing_ok(market)):
            executable_px = self._second_leg_limit_px(other_book, shares)
            if executable_px is not None:
                # Raise FAK max above the current executable ask when residual
                # room remains, so a one-tick ask move before arrival can still
                # match. Cap is the last tick with residual > 0 and total
                # Yes+No cost+fees <= $1/share. If cash cannot cover that
                # raised cap, fall back to the executable ask so a still-
                # profitable hedge is not refused (and unwound) solely for
                # lacking tick-buffer cash.
                raised_px = self._second_leg_fak_max_px(
                    executable_px, shares, p.entry_price, p.entry_fee, market,
                )
                fee_raised = taker_fee(shares, raised_px, market.fee_rate, market.fee_exponent)
                if raised_px > executable_px and (shares * raised_px + fee_raised) <= self.available_cash():
                    complete_px = raised_px
                    fee_other = fee_raised
                else:
                    complete_px = executable_px
                    fee_other = taker_fee(
                        shares, complete_px, market.fee_rate, market.fee_exponent,
                    )
                complete_residual = shares - (entry_cost + shares * complete_px + fee_other)
                can_complete = True
        # Fail-closed after unbooked official inventory, or official already
        # holds the other side that is not on the book: do not buy another
        # second leg. If the books would otherwise complete, hold this tick
        # instead of treating it as "cannot complete" and immediately
        # unwinding the booked first leg (that would leave an official
        # one-sided hedge). Same when official already holds the other side.
        if self._second_leg_blocked(p):
            if can_complete or self._official_has_unbooked_other_side(p):
                return []
            can_complete = False

        unwind_pnl = None
        unwind_info = None
        unwind_size = Decimal("0")
        unwind_limit = None
        if held_bid and held_bid[1] > 0:
            hard = self._unwind_entry_floor(
                p.entry_price, shares=shares, entry_fee=p.entry_fee, market=market,
            )
            if hard is not None and held_bid[0] >= hard:
                walked, worst, levels = self._walk_unwind_bids(held_book, shares, hard)
                if walked > 0 and worst is not None:
                    fee_total = Decimal("0")
                    proceeds_total = Decimal("0")
                    for px, take in levels:
                        rec = unwind_proceeds(take, px, market.fee_rate, market.fee_exponent)
                        fee_total += rec["fee"]
                        proceeds_total += rec["proceeds"]
                    unwind_size = walked
                    unwind_limit = worst
                    unwind_info = {
                        "proceeds": proceeds_total,
                        "fee": fee_total,
                        "bid": worst,
                    }
                    if unwind_size == shares:
                        unwind_pnl = proceeds_total - entry_cost

        # Second leg only when the locked residual after official taker fees
        # is strictly positive. A non-positive residual is a locked loss;
        # do not merge into a known loss. When HOLD_TO_SETTLEMENT is false and
        # a full unwind is available and better than a still-positive residual,
        # take the unwind. When HOLD_TO_SETTLEMENT is true, never prefer unwind:
        # complete whenever residual > 0, otherwise hold to official settlement.
        hold_settle = self._hold_to_settlement()
        should_complete = False
        if can_complete and complete_residual is not None and complete_residual > 0:
            if hold_settle or unwind_pnl is None:
                should_complete = True
            else:
                should_complete = complete_residual >= unwind_pnl

        # 按盘口决定何时撤：价差还在且能补则等到硬上限；第二腿暂时没有则等到
        # PENDING_TIMEOUT_SEC；价差消失或明显变差立刻撤，不等满软超时。
        # HOLD_TO_SETTLEMENT=true：永不强制撤腿；超时只是继续等补腿或持有到结算。
        timeout = self._pending_timeout()
        hard = self._pending_hard_cap()
        age = now_ts - p.opened_at
        if unwind_only:
            # Excess second-leg size is not a hedge.
            should_complete = False
            edge_alive = False
            no_second_leg = True
            clearly_worse = False
            # hold 模式下超填余量也不卖，等到结算；否则立即按撤腿规则卖。
            force_unwind = not hold_settle
        else:
            edge_alive = should_complete
            no_second_leg = not can_complete
            clearly_worse = (can_complete and not should_complete)
            if hold_settle:
                force_unwind = False
            elif edge_alive:
                force_unwind = age >= hard
            elif clearly_worse:
                force_unwind = True
            elif no_second_leg:
                force_unwind = timeout > 0 and age >= timeout
            else:
                force_unwind = True

        if force_unwind:
            should_complete = False
        elif timer_only and edge_alive:
            # 同一张盘口只是等到软超时，价差还在：不重复发第二腿，也不撤。
            return []

        cash_short = False
        if should_complete and complete_px is not None and fee_other is not None:
            # Cash must cover the walked complete_px, not just the best ask.
            # Fees are already computed from that same walked price.
            second_cost = shares * complete_px + fee_other
            if second_cost > self.available_cash():
                # Do not shrink the second leg; complement arb needs matched size.
                should_complete = False
                cash_short = True

        if should_complete and other_ask is not None and complete_px is not None:
            px = complete_px
            intent = OrderIntent(
                token_id=self.token_for(market, p.other_side),
                side=Side.BUY,
                price=float(px),
                size=float(shares),
                market_question=market.title,
                reason=f"arb 补第二腿 {p.other_side} @ {px}，锁定残余={complete_residual}（FAK）",
                kind="second_leg",
                fak=True,
                max_price=float(px),
                # USDC amount basis: current executable ask (walked if needed).
                # price / max_price stay the raised FAK cap; the amount is
                # size x this price so an unchanged book does not overfill.
                amount_price=float(executable_px) if executable_px is not None else None,
            )
            info = {"kind": "second_leg", "market_key": p.market_key,
                    "other_side": p.other_side, "shares": str(shares),
                    "price": str(px), "fee": str(fee_other)}
            return [(intent, info)]

        # HOLD_TO_SETTLEMENT: never emit an unwind. Keep pending / inventory
        # open and wait for a later second-leg opportunity or official settlement.
        # Pending timeout, cash short, worse-than-unwind residual, hard wait,
        # and second-leg overfill leftovers all hold rather than sell through.
        if hold_settle:
            return []

        if unwind_info is not None and unwind_size > 0:
            bid = held_bid[0]
            if unwind_only:
                why = "第二腿超填余量，按撤腿规则卖出"
            elif clearly_worse:
                why = "价差消失或补腿明显变差，立即撤腿"
            elif force_unwind and edge_alive:
                why = "挂单腿已到硬上限，强制撤腿"
            elif force_unwind:
                why = "挂单腿超过常规等待仍无法补腿，强制撤腿"
            else:
                why = "现金不够补齐第二腿" if cash_short else "补腿不可得或更差"
            # Mark the window as soon as we give up on completing the hedge,
            # even if this tick cannot place a cap-respecting unwind.
            self.note_hedge_failed(p.market_key, why)
            hard = self._unwind_entry_floor(
                p.entry_price, shares=unwind_size, entry_fee=p.entry_fee, market=market,
            )
            if hard is None:
                print(
                    f"[策略] {p.market_key} 缺少费率日程，本轮不撤腿（fail-closed，不按 0 费率撤）"
                )
                return []
            if unwind_limit is None or unwind_size <= 0 or bid < hard:
                # Best bid is already worse than fee-aware entry floor, or there
                # is no depth at or above the cap. Do not smash through it.
                print(
                    f"[策略] {p.market_key} 买一 {bid} 已低于入场价含费撤腿上限 {hard}，"
                    f"本轮不撤，等待更好报价，不砸穿滑点"
                )
                return []
            # Limit is the worst bid actually needed, never below the hard floor.
            floor = max(unwind_limit, hard)
            slip = bid - floor
            if slip < 0:
                slip = Decimal("0")
            # Scale entry_fee to the unwind size if partial.
            fee_for_size = p.entry_fee
            if p.shares > 0 and unwind_size != p.shares:
                fee_for_size = p.entry_fee * unwind_size / p.shares
            intent = OrderIntent(
                token_id=self.token_for(market, p.filled_side),
                side=Side.SELL,
                price=float(floor),
                size=float(unwind_size),
                market_question=market.title,
                reason=f"arb 撤腿 {p.filled_side} @ {bid} 下限 {floor} 滑点 {slip}（{why}，FAK）",
                kind="unwind",
                fak=True,
                min_price=float(floor),
                entry_price=float(p.entry_price),
                unwind_max_slip=float(self._unwind_slip_cap()),
                entry_fee=float(fee_for_size),
                fee_rate=float(market.fee_rate),
                fee_exponent=float(market.fee_exponent),
                fee_schedule_missing=bool(getattr(market, "fee_schedule_missing", False)),
                tick_size=float(getattr(market, "tick_size", 0.01) or 0.01),
            )
            info = {"kind": "unwind", "market_key": p.market_key,
                    "filled_side": p.filled_side, "shares": str(unwind_size),
                    "bid": str(bid), "fee": str(unwind_info["fee"]),
                    "min_price": str(floor), "slip": str(slip), "fak": True,
                    "entry_price": str(p.entry_price)}
            return [(intent, info)]

        if force_unwind or clearly_worse or cash_short:
            # Wanted to unwind but there is no usable bid: still block re-entry.
            self.note_hedge_failed(p.market_key, "无法补腿且暂无买价可撤")
        return []   # 无买价可撤，继续持有，等下一张盘口

    def _book_second_leg_overfill_remainder(
        self, key: str, side: str, fill_price, fill_fee, filled_shares, intent: OrderIntent,
    ) -> None:
        """Keep true second-leg FAK overfill leftover trackable and unwind-only.

        Excess is this side minus the still-paired opposite side on the ledger.
        On-chain merge may have failed (missing Relayer/Builder key, "No market
        found", balance lag, etc.); matched size must stay hedged and must NOT
        be marked unwind-only or sold as "超填余量". Only the unmatched excess
        is unwind-only. If nothing is excess, clear pending so we do not buy
        another second leg or unwind the hedge; merge_paired_inventory can retry.
        """
        pos = self.ledger.positions.get(key)
        if pos is None:
            return
        this = pos.up if side == "Up" else pos.down
        this_cost = pos.up_cost if side == "Up" else pos.down_cost
        other_shares = pos.down if side == "Up" else pos.up
        if this <= 0:
            return
        # True excess only: shares on `side` beyond what is still paired.
        leftover = this - other_shares if this > other_shares else d("0")
        if leftover <= 0:
            # Fully matched on the book (merge may still be pending on-chain).
            self._pop_pending(key)
            print(
                f"[策略] {key} 第二腿已与对侧配对（账本两侧均有），"
                f"不把对冲腿当成超填余量卖掉；等待 merge 重试或结算"
            )
            return
        leftover_cost = this_cost * leftover / this if this > 0 else d("0")
        other = "Down" if side == "Up" else "Up"
        entry_price = leftover_cost / leftover if leftover > 0 else d(fill_price)
        fee_alloc = d("0")
        filled_shares = d(filled_shares)
        if filled_shares > 0 and leftover <= filled_shares:
            fee_alloc = d(fill_fee) * leftover / filled_shares
        token_id = getattr(intent, "token_id", "") or ""
        self.state.pending[key] = PendingLeg(
            market_key=key,
            filled_side=side,
            other_side=other,
            shares=leftover,
            entry_price=entry_price,
            entry_fee=fee_alloc,
            opened_at=time.time(),
            token_id=token_id,
            unwind_only=True,
        )
        self.note_hedge_failed(key, "第二腿超填余量待撤", silent=True)
        paired = other_shares if other_shares > 0 else d("0")
        extra = f"（已配对 {paired} 份保留，不卖对冲腿）" if paired > 0 else ""
        print(
            f"[策略] {key} 第二腿超填余量 {leftover} 份留在账本{extra}，"
            f"按撤腿规则（入场价 {entry_price} − 滑点上限）尽力卖掉，不缩小已成交份额"
        )

    # ---------- 成交/拒绝回调 ----------
    def on_filled(self, info: dict, intent: OrderIntent, filled_size=None,
                  taking_amount=None, making_amount=None, fee_amount=None):
        kind = info["kind"]
        key = info["market_key"]
        self._recent_fill_ts[key] = time.time()
        intended = d(info["shares"])
        # 超填按实际成交份额入账；不得裁成意图数量，也不得再当作一笔新的第一腿。
        shares = d(filled_size) if filled_size is not None else intended
        if shares <= 0:
            return
        if key and key in self.settled_keys:
            # Late fill for a market that is already settled. Booking it as an
            # ordinary new position would leave inventory in a market that
            # settlement skips forever. Quarantine it for manual handling.
            self._quarantine_late_fill_after_settle(
                key, kind, info, intent, shares, taking_amount, making_amount,
            )
            return
        if intended > 0 and shares > intended:
            print(f"[策略] {key} {kind} 超填 {intended} → {shares}，按实际份额记账，不另开第一腿")
        fee_scale = (shares / intended) if intended > 0 else d("1")
        if fee_amount is None and info.get("fee_amount") is not None:
            fee_amount = info.get("fee_amount")

        if kind == "first_leg":
            taking_amount, making_amount = self._incremental_buy_amounts(
                key, info["filled_side"], shares, taking_amount, making_amount,
            )
            price, fee, shares, report_fee = self._actual_buy_fill(
                shares, d(info["price"]), d(info["fee"]) * fee_scale,
                taking_amount, making_amount, fee_amount=fee_amount,
            )
            self.ledger.buy(key, info["filled_side"], shares, price, fee)
            if report_fee > 0:
                self.ledger.note_fee(report_fee)
            pending_fee = fee + report_fee
            existing = self.state.pending.get(key)
            if existing is not None and existing.filled_side == info["filled_side"]:
                # Additional fill on the same first leg (live user-channel partials).
                total = existing.shares + shares
                if total > 0:
                    existing.entry_price = (existing.entry_price * existing.shares + price * shares) / total
                existing.entry_fee = existing.entry_fee + pending_fee
                existing.shares = total
            else:
                self.state.pending[key] = PendingLeg(
                    market_key=key, filled_side=info["filled_side"], other_side=info["other_side"],
                    shares=shares, entry_price=price, entry_fee=pending_fee, opened_at=time.time(),
                    token_id=intent.token_id,
                )
            self.clear_first_leg_submitted(key)
            self.merge_paired_inventory(key)
        elif kind == "second_leg":
            taking_amount, making_amount = self._incremental_buy_amounts(
                key, info["other_side"], shares, taking_amount, making_amount,
            )
            price, fee, shares, report_fee = self._actual_buy_fill(
                shares, d(info["price"]), d(info["fee"]) * fee_scale,
                taking_amount, making_amount, fee_amount=fee_amount,
            )
            self.ledger.buy(key, info["other_side"], shares, price, fee)
            if report_fee > 0:
                self.ledger.note_fee(report_fee)
            # Live merges via official SDK when bound; dry-run books locally.
            # Do not shrink the filled second-leg size to force a match.
            self.merge_paired_inventory(key)
            self.clear_first_leg_submitted(key)
            self._book_second_leg_overfill_remainder(
                key, info["other_side"], price, fee + report_fee, shares, intent,
            )
        elif kind == "unwind":
            self.note_hedge_failed(key, "撤腿成交", silent=True)
            bid, fee = d(info["bid"]), d(info["fee"]) * fee_scale
            side = info.get("filled_side") or ""
            order_id = info.get("order_id")
            taking_amount, making_amount = self._incremental_sell_amounts(
                key, side, shares, taking_amount, making_amount, order_id=order_id,
            )
            # Prefer the actual FAK average (taking USDC / making shares)
            # over the quoted bid. Booking the quote overstated cash on 20:25
            # fills that landed near the min_price floor.
            actual_price, actual_fee, actual_shares, report_fee = self._actual_unwind_fill(
                shares, bid, fee, taking_amount, making_amount, fee_amount=fee_amount,
            )
            # Making delta must match this sell size; never clip to remaining.
            if making_amount is not None:
                try:
                    made = d(making_amount)
                    if made > 0 and abs(made - actual_shares) > d("0.000000001"):
                        # _actual_unwind_fill may have replaced sold with making;
                        # ensure we book the increment shares, not a residual clip.
                        if abs(made - shares) <= d("0.000000001"):
                            actual_shares = shares
                            if taking_amount is not None and actual_shares > 0:
                                actual_price = d(taking_amount) / actual_shares
                                actual_fee = d("0")
                        else:
                            raise RuntimeError(
                                f"conservative: sell making {made} != shares {shares} "
                                f"for {key}; defer unconfirmed"
                            )
                except (TypeError, ValueError, ArithmeticError):
                    pass
            self.ledger.sell(key, info["filled_side"], actual_shares, actual_price, actual_fee)
            if report_fee > 0:
                self.ledger.note_fee(report_fee)
            if taking_amount is not None or making_amount is not None:
                self._note_sell_booked_amounts(
                    key, side, actual_shares,
                    taking_amount if taking_amount is not None else (actual_shares * actual_price),
                    order_id=order_id,
                )
            shares = actual_shares
            p = self.state.pending.get(key)
            if p is not None:
                if p.shares > shares:
                    remain = p.shares - shares
                    p.entry_fee = p.entry_fee * remain / p.shares
                    p.shares = remain
                else:
                    self._pop_pending(key)

    def _incremental_buy_amounts(self, key, side, shares, taking_amount, making_amount):
        """If official taking/making look like running totals, return this increment.

        Incremental callers (user-WS) pass taking ≈ filled_size and are left
        unchanged. A retry that passes a cumulative official taking equal to
        already-booked shares plus this filled_size is converted to a delta,
        so _actual_buy_fill does not treat the cumulative as this increment.
        Only used when this side's ledger shares are exactly the already-booked
        size of this same increment's prior fills (tight match). Mixed inventory
        from another order is left unchanged; the caller must still pass deltas.
        """
        if taking_amount is None or not key or side not in ("Up", "Down"):
            return taking_amount, making_amount
        pos = self.ledger.positions.get(key)
        if pos is None:
            return taking_amount, making_amount
        already_shares = pos.up if side == "Up" else pos.down
        already_cost = pos.up_cost if side == "Up" else pos.down_cost
        if already_shares <= 0:
            return taking_amount, making_amount
        try:
            got = d(shares)
            taken = d(taking_amount)
        except (TypeError, ValueError, ArithmeticError):
            return taking_amount, making_amount
        if got <= 0 or taken <= 0:
            return taking_amount, making_amount
        eps = d("0.000000001")
        # taking ≈ this increment's shares: already a delta.
        if abs(taken - got) <= eps:
            return taking_amount, making_amount
        expected = already_shares + got
        if abs(taken - expected) > max(eps, abs(expected) * d("1e-12")):
            return taking_amount, making_amount
        taking_delta = taken - already_shares
        making_delta = making_amount
        if making_amount is not None:
            try:
                paid = d(making_amount)
                delta_paid = paid - already_cost
            except (TypeError, ValueError, ArithmeticError):
                delta_paid = None
            else:
                making_delta = delta_paid if delta_paid > 0 else None
        return taking_delta, making_delta

    def _incremental_sell_amounts(self, key, side, shares, taking_amount, making_amount,
                                   order_id=None):
        """If official making/taking look like running totals, return this increment.

        For SELL/unwind: making = shares sold, taking = USDC received.
        Prefer that the caller (main) already converted cumulative → delta. When
        making ≈ shares, the whole input is treated as already-incremental and
        taking is NOT reduced by historical booked taking.

        Prior booked sell amounts are keyed by order_id when available (else
        market+side) so two concurrent sells on the same side do not collide.

        Returns (taking_delta, making_delta). Both None means use quoted bid.
        Unsafe cumulative inputs raise RuntimeError so the caller can defer
        unconfirmed instead of calling ledger.sell with cumulative values.
        """
        if making_amount is None and taking_amount is None:
            return None, None  # no official amounts; caller uses quote
        try:
            got = d(shares)
        except (TypeError, ValueError, ArithmeticError):
            return taking_amount, making_amount
        if got <= 0:
            return taking_amount, making_amount
        eps = d("0.000000001")
        store = getattr(self, "_sell_booked_amounts", None)
        if store is None:
            store = {}
            self._sell_booked_amounts = store
        oid = str(order_id or "").strip()
        sk = f"{key}|{side}|{oid}" if oid else f"{key}|{side}"
        prev = store.get(sk) or {}
        try:
            prev_m = d(prev["making"]) if prev.get("making") is not None else None
            prev_t = d(prev["taking"]) if prev.get("taking") is not None else None
        except (TypeError, ValueError, ArithmeticError, KeyError):
            prev_m, prev_t = None, None

        making_delta = making_amount
        taking_delta = taking_amount
        already_incremental = False
        if making_amount is not None:
            try:
                made = d(making_amount)
            except (TypeError, ValueError, ArithmeticError):
                return taking_amount, making_amount
            if made <= 0:
                return taking_amount, making_amount
            # Already a delta for this increment — do not subtract history.
            if abs(made - got) <= eps:
                making_delta = made
                already_incremental = True
            elif prev_m is not None and abs(made - (prev_m + got)) <= max(eps, abs(prev_m + got) * d("1e-12")):
                making_delta = made - prev_m
            elif made + eps < got:
                # Smaller than this increment: leave unchanged (caller decides).
                return taking_amount, making_amount
            else:
                raise RuntimeError(
                    f"conservative: unwind amounts not incremental for {key}; "
                    f"defer unconfirmed rather than sell cumulative"
                )
        if taking_amount is not None:
            try:
                taken = d(taking_amount)
            except (TypeError, ValueError, ArithmeticError):
                raise RuntimeError(
                    f"conservative: unwind taking not incremental for {key}; "
                    f"defer unconfirmed"
                )
            if taken <= 0:
                raise RuntimeError(
                    f"conservative: unwind taking not incremental for {key}; "
                    f"defer unconfirmed"
                )
            if already_incremental:
                # Input making matched shares: taking is also this increment.
                taking_delta = taken
            elif prev_t is not None and making_delta is not None and abs(d(making_delta) - got) <= eps:
                taking_delta = taken - prev_t
                if taking_delta <= 0:
                    raise RuntimeError(
                        f"conservative: unwind taking not incremental for {key}; "
                        f"defer unconfirmed"
                    )
            elif making_amount is not None and abs(d(making_amount) - got) <= eps:
                taking_delta = taken
            elif prev_t is None and making_amount is not None and abs(d(making_amount) - got) > eps:
                raise RuntimeError(
                    f"conservative: unwind amounts not incremental for {key}; "
                    f"defer unconfirmed rather than sell cumulative"
                )
        # Final consistency: making_delta must equal shares when both known.
        if making_delta is not None:
            try:
                if abs(d(making_delta) - got) > eps:
                    raise RuntimeError(
                        f"conservative: sell making {making_delta} != shares {shares} "
                        f"for {key}; defer unconfirmed"
                    )
            except (TypeError, ValueError, ArithmeticError):
                raise RuntimeError(
                    f"conservative: unwind amounts not incremental for {key}; "
                    f"defer unconfirmed rather than sell cumulative"
                )
        if taking_delta is not None:
            try:
                if d(taking_delta) <= 0:
                    raise RuntimeError(
                        f"conservative: unwind taking not incremental for {key}; "
                        f"defer unconfirmed"
                    )
            except (TypeError, ValueError, ArithmeticError):
                raise RuntimeError(
                    f"conservative: unwind taking not incremental for {key}; "
                    f"defer unconfirmed"
                )
        return taking_delta, making_delta

    def _note_sell_booked_amounts(self, key, side, making_delta, taking_delta,
                                  order_id=None) -> None:
        """Accumulate booked sell making/taking for incremental conversion."""
        if not key or side not in ("Up", "Down"):
            return
        store = getattr(self, "_sell_booked_amounts", None)
        if store is None:
            store = {}
            self._sell_booked_amounts = store
        oid = str(order_id or "").strip()
        sk = f"{key}|{side}|{oid}" if oid else f"{key}|{side}"
        prev = store.get(sk) or {}
        try:
            pm = d(prev["making"]) if prev.get("making") is not None else d("0")
            pt = d(prev["taking"]) if prev.get("taking") is not None else d("0")
        except (TypeError, ValueError, ArithmeticError, KeyError):
            pm, pt = d("0"), d("0")
        try:
            if making_delta is not None:
                pm = pm + d(making_delta)
            if taking_delta is not None:
                pt = pt + d(taking_delta)
        except (TypeError, ValueError, ArithmeticError):
            return
        store[sk] = {"making": pm, "taking": pt}

    @staticmethod
    def _reportable_buy_fee(got, quoted_price, quoted_fee, paid, fee_amount=None):
        """Fee to add to fees_paid when cash already booked the fee-inclusive paid.

        Prefer an official fee_amount. Else infer max(0, paid - shares*quote).
        If the fill beat the quote (inferred <= 0) but a quoted fee exists, use
        that quoted fee for reporting so fees_paid does not freeze at zero.
        """
        if fee_amount is not None:
            try:
                fee = d(fee_amount)
            except Exception:
                fee = d("0")
            if fee > 0:
                return fee if fee <= paid else paid
        try:
            notional = got * d(quoted_price)
            inferred = paid - notional
        except Exception:
            inferred = d("0")
        if inferred > 0:
            return _q(inferred) if inferred <= paid else paid
        try:
            qf = d(quoted_fee)
        except Exception:
            qf = d("0")
        if qf > 0:
            return qf if qf <= paid else paid
        return d("0")

    @staticmethod
    def _reportable_sell_fee(sold, quoted_bid, quoted_fee, proceeds, fee_amount=None):
        """Fee to report when sell proceeds are already net of fees."""
        if fee_amount is not None:
            try:
                fee = d(fee_amount)
            except Exception:
                fee = d("0")
            if fee > 0:
                return fee
        try:
            gross = sold * d(quoted_bid)
            inferred = gross - proceeds
        except Exception:
            inferred = d("0")
        if inferred > 0:
            return _q(inferred)
        try:
            qf = d(quoted_fee)
        except Exception:
            qf = d("0")
        return qf if qf > 0 else d("0")

    @staticmethod
    def _actual_buy_fill(shares, quoted_price, quoted_fee, taking_amount, making_amount,
                         fee_amount=None):
        """Return (price, fee_for_ledger, shares, fee_for_report) for a buy fill.

        When the exchange reports making_amount (USDC paid) and/or
        taking_amount (shares received), debit that amount with ledger fee=0
        so cash is not double-charged. A separate reportable fee is returned
        for fees_paid. Otherwise keep the quoted price and fee.
        Callers must pass this increment's amounts, not a running official
        total; on_filled converts a tightly matched cumulative via
        _incremental_buy_amounts first.
        """
        got = shares
        if taking_amount is not None:
            taken = d(taking_amount)
            if taken > 0:
                got = taken
        if making_amount is not None and got > 0:
            paid = d(making_amount)
            if paid > 0:
                report = ArbStrategy._reportable_buy_fee(
                    got, quoted_price, quoted_fee, paid, fee_amount=fee_amount,
                )
                # Fee-inclusive average keeps cash = paid when ledger fee is 0.
                return paid / got, d("0"), got, report
        return quoted_price, quoted_fee, got, d("0")

    @staticmethod
    def _actual_unwind_fill(shares, quoted_bid, quoted_fee, taking_amount, making_amount,
                            fee_amount=None):
        """Return (price, fee_for_ledger, shares, fee_for_report) for an unwind fill.

        When the exchange reports taking_amount (USDC received) and/or
        making_amount (shares sold), book that average with ledger fee=0 so
        proceeds stay net. A separate reportable fee updates fees_paid.
        """
        sold = shares
        if making_amount is not None:
            made = d(making_amount)
            if made > 0:
                sold = made
        if taking_amount is not None and sold > 0:
            proceeds = d(taking_amount)
            if proceeds > 0:
                report = ArbStrategy._reportable_sell_fee(
                    sold, quoted_bid, quoted_fee, proceeds, fee_amount=fee_amount,
                )
                return proceeds / sold, d("0"), sold, report
        return quoted_bid, quoted_fee, sold, d("0")

    def on_rejected(self, info: dict, intent: OrderIntent, reason: str | None = None,
                    now_ts: float | None = None):
        """执行失败/被风控拦截：第一腿没成交就什么都不记；补腿/撤腿保留挂单腿等下一轮。

        If a first leg may already be live at the exchange (ambiguous ack,
        no order id), keep the submitted lock so the next book tick cannot
        stack another first leg.

        撤腿/补腿报 not enough balance / allowance 时：不得删除 pending，也不得
        当成可以再开新的第一腿。先等短间隔，并尽快用交易所快照核对余额后再试。

        FAK 撤腿/补腿因无对手盘被拒时：短冷却后再试，避免同一窗口连发上百次空枪。
        重试的撤腿价格仍由当时盘口逐档遍历和含费 hard floor 决定。
        """
        print(f"[策略] 订单未成交（{info['kind']}），挂单腿状态不变，等待下一盘口")
        key = info.get("market_key") or ""
        ts = time.time() if now_ts is None else float(now_ts)
        if self._is_allowance_insufficient(reason):
            # Allowance-only: keep pending inventory, but do NOT enter the
            # balance-snapshot wait that clears when token size is visible.
            # RejectGuard already halted this key; runtime releases it only
            # with allowance-check or same-token success evidence.
            if key and info.get("kind") == "first_leg":
                self.clear_first_leg_submitted(key)
            if key and info.get("kind") in {"unwind", "second_leg"}:
                print(
                    f"[策略] {key} 因授权不足被拒，保留挂单腿并停手，"
                    f"不走余额快照恢复，等待授权恢复证据"
                )
            return
        if self._is_balance_insufficient(reason):
            # 保留挂单腿和库存，不当成幻影仓。
            if key and info.get("kind") == "first_leg":
                # A definite balance rejection means this first leg is
                # not live at the exchange. Release the submission lock so the
                # market (and its MAX_PENDING_LEGS slot) is not held forever.
                self.clear_first_leg_submitted(key)
            if key and info.get("kind") in {"unwind", "second_leg"}:
                self._balance_blocked_until[key] = ts + self.UNWIND_BALANCE_WAIT_SEC
                self.request_reconcile()
                print(
                    f"[策略] {key} 因余额不足被拒，保留挂单腿，"
                    f"等待交易所余额后再试，不开新的第一腿"
                )
            return
        if key and info.get("kind") in {"unwind", "second_leg"}:
            self._exec_retry_after[key] = ts + self.EXEC_RETRY_COOLDOWN_SEC
        if info.get("kind") == "first_leg":
            if key and self._first_leg_definitely_not_live(reason):
                self.clear_first_leg_submitted(key)

    def _orders_log_path(self, orders_path=None) -> Path:
        if orders_path is not None:
            return Path(orders_path)
        return Path(self.state_path).resolve().parent / "orders.jsonl"

    def _token_to_market_side(self, token_id: str, market: Market | None = None):
        tid = str(token_id or "")
        if not tid:
            return None
        if market is not None:
            if tid == str(market.up_token):
                return market.key(), "Up"
            if tid == str(market.down_token):
                return market.key(), "Down"
        for key, tm in self.state.token_map.items():
            if tid == str(tm.get("Up") or ""):
                return key, "Up"
            if tid == str(tm.get("Down") or ""):
                return key, "Down"
        return None

    def _order_net_shares(self, orders_path=None, market: Market | None = None) -> dict:
        """Net shares from official matched/filled rows in orders.jsonl."""
        path = self._orders_log_path(orders_path)
        nets: dict[tuple[str, str], Decimal] = {}
        if not path.is_file():
            return nets
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except OSError:
            return nets
        for line in lines:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(rec, dict) or rec.get("precheck"):
                continue
            token_id = rec.get("token_id") or ""
            mapped = self._token_to_market_side(str(token_id), market=market)
            if mapped is None:
                continue
            key, book_side = mapped
            side_raw = str(rec.get("side") or "BUY").upper()
            try:
                side = Side(side_raw)
            except ValueError:
                continue
            try:
                size = float(rec.get("size") or 0)
            except (TypeError, ValueError):
                size = 0.0
            try:
                price = float(rec.get("price") or 0)
            except (TypeError, ValueError):
                price = 0.0
            intent = OrderIntent(token_id=str(token_id), side=side, price=price, size=size)
            resp = rec.get("response") if isinstance(rec.get("response"), dict) else rec
            fill = interpret_execution(resp, intent)
            if not fill.filled or fill.filled_size <= 0:
                continue
            qty = d(str(fill.filled_size))
            if side == Side.SELL:
                qty = -qty
            nets[(key, book_side)] = nets.get((key, book_side), d("0")) + qty
        return nets

    def _note_shadow_merge(self, key: str, shares) -> None:
        """Remember a ledger-only complement merge so official lag is not re-granted."""
        if not key:
            return
        qty = d(shares)
        if qty <= 0:
            return
        self._shadow_merged[key] = self._shadow_merged.get(key, d("0")) + qty

    def _explained_merge_lag(self, key: str):
        """Official complementary inventory already credited by a shadow merge.

        Shrinks the stored credit when official no longer holds that pair.
        Does not clear the credit when either official leg is unknown, so a
        partial snapshot cannot hide genuine leftover or drop the lag guard.
        """
        credit = self._shadow_merged.get(key, d("0"))
        if credit <= 0:
            return d("0")
        if not self._have_exchange_snapshot:
            return credit
        official_up = self._official_held(key, "Up")
        official_down = self._official_held(key, "Down")
        if official_up is None or official_down is None:
            return credit
        pos = self.ledger.positions.get(key)
        held_up = pos.up if pos is not None else d("0")
        held_down = pos.down if pos is not None else d("0")
        official_pair = official_up if official_up <= official_down else official_down
        if official_pair < 0:
            official_pair = d("0")
        book_pair = held_up if held_up <= held_down else held_down
        if book_pair < 0:
            book_pair = d("0")
        unbooked_pair = official_pair - book_pair
        if unbooked_pair <= 0:
            self._shadow_merged.pop(key, None)
            return d("0")
        explained = unbooked_pair if unbooked_pair <= credit else credit
        self._shadow_merged[key] = explained
        return explained

    def _official_held(self, key: str, side: str):
        """Official current size for a book side, or None if no snapshot/token."""
        if not self._have_exchange_snapshot:
            return None
        tm = self.state.token_map.get(key) or {}
        token = tm.get(side)
        if not token:
            return None
        return self._exchange_sizes.get(str(token), d("0"))

    def _official_mark(self, key: str, side: str, field: str):
        store = self._exchange_prices if field == "price" else self._exchange_values
        tm = self.state.token_map.get(key) or {}
        token = tm.get(side)
        if not token:
            return None
        return store.get(str(token))

    def _quarantine_late_fill_after_settle(self, key, kind, info, intent, shares,
                                           taking_amount, making_amount) -> None:
        """Record a fill that arrived after the market was settled; do not book it."""
        side_obj = getattr(intent, "side", "")
        rec = {
            "market_key": str(key),
            "kind": str(kind or ""),
            "side": str(getattr(side_obj, "value", side_obj) or ""),
            "filled_side": str((info or {}).get("filled_side") or (info or {}).get("other_side") or ""),
            "shares": str(shares),
            "price": str(getattr(intent, "price", "")),
            "taking_amount": None if taking_amount is None else str(taking_amount),
            "making_amount": None if making_amount is None else str(making_amount),
            "status": "manual_review",
            "recorded_at": time.time(),
        }
        self._late_fill_recovery.append(rec)
        self.note_hedge_failed(key, "已结算市场收到迟到成交", silent=True)
        print(
            f"[恢复] {key} 已结算后又收到迟到成交（{kind} {shares} 份），未按普通新仓写入账本；"
            f"已记入 late_fill_recovery（manual_review），需要人工核对交易所持仓和成交后处理"
        )
        hook = getattr(self, "_persist_hook", None)
        if callable(hook):
            try:
                hook()
            except Exception as e:  # noqa: BLE001
                print(f"[恢复] 迟到成交记录写入失败: {e}")

    def _mark_settled(self, key: str) -> None:
        if key:
            self.settled_keys.add(key)

    def _should_grant_official(self, key: str, side: str, official, held,
                               resolutions=None, now_ts=None, in_flight_keys=None):
        """Shares of official current holdings the book may take in at zero cash.

        Never uses historical orders.jsonl. Does not grant settled leftover
        losers at price/value 0, and does not re-grant official winners onto a
        flat book (already shadow-settled, official may not have redeemed yet).
        """
        if official is None:
            return d("0")
        missing = official - held
        if missing <= 0:
            return d("0")
        lag = self._explained_merge_lag(key)
        if lag > 0:
            missing = missing - lag
            if missing <= 0:
                return d("0")
        if in_flight_keys and key in in_flight_keys:
            return d("0")
        if key in self.settled_keys:
            return d("0")
        if now_ts is not None and now_ts - self._recent_fill_ts.get(key, 0.0) < self.RECONCILE_GRACE_SEC:
            return d("0")
        price = self._official_mark(key, side, "price")
        value = self._official_mark(key, side, "value")
        if price is not None and price == 0:
            return d("0")
        if value is not None and value == 0 and official > 0:
            return d("0")
        winner = None
        if resolutions and key in resolutions and resolutions[key] is not None:
            rec = resolutions[key]
            if isinstance(rec, (tuple, list)) and len(rec) >= 2:
                winner = self._official_winner(rec[0], rec[1])
        if winner:
            if side != winner:
                return d("0")
            pos = self.ledger.positions.get(key)
            if pos is None or pos.is_flat():
                # Flat book + official settled winners: already credited, or we
                # would re-redeem after every restart while official still holds.
                return d("0")
        return missing

    def _is_settled_winner_side(self, key: str, side: str, resolutions=None) -> bool:
        """True when official resolution is 1/0 and this side is the winner."""
        if not resolutions or key not in resolutions or resolutions[key] is None:
            return False
        rec = resolutions[key]
        if not (isinstance(rec, (tuple, list)) and len(rec) >= 2):
            return False
        return self._official_winner(rec[0], rec[1]) == side

    def _lookup_official_cost(self, key: str, side: str, official_costs) -> Decimal | None:
        """Return a known official USDC cost for unbooked shares, or None.

        Accepts token_id keys or (market_key, side) tuple keys. Mark prices
        and token_values are not costs and must not be passed in.
        """
        if not official_costs:
            return None
        tm = self.state.token_map.get(key) or {}
        token = tm.get(side)
        candidates = ((key, side), token, f"{key}:{side}")
        for cand in candidates:
            if cand is None or cand == "":
                continue
            if cand in official_costs:
                try:
                    cost = d(official_costs[cand])
                except Exception:
                    return None
                if cost > 0:
                    return cost
                return None
        return None

    def _second_leg_blocked(self, p: PendingLeg) -> bool:
        """True when buying a second leg would risk doubling an official hedge."""
        if self._block_new_second_legs:
            return True
        return self._official_has_unbooked_other_side(p)

    def _official_has_unbooked_other_side(self, p: PendingLeg) -> bool:
        if not self._have_exchange_snapshot or p is None:
            return False
        official = self._official_held(p.market_key, p.other_side)
        if official is None or official <= 0:
            return False
        pos = self.ledger.positions.get(p.market_key)
        booked = d("0")
        if pos is not None:
            booked = pos.up if p.other_side == "Up" else pos.down
        return official > booked

    def _official_token_is_worthless(self, token: str) -> bool:
        """True for a settled leftover loser (price or mark value is 0)."""
        price = self._exchange_prices.get(str(token))
        value = self._exchange_values.get(str(token))
        if price is not None and price == 0:
            return True
        if value is not None and value == 0:
            return True
        return False

    def _iter_known_markets(self, markets=None):
        if not markets:
            return
        if isinstance(markets, dict):
            items = markets.values()
        else:
            items = markets
        for market in items:
            if market is None or not hasattr(market, "key"):
                continue
            yield market

    def _adopt_unmapped_official_inventory(self, markets=None) -> list[str]:
        """Map official live inventory into token_map, or fail closed if it cannot be attributed.

        Zero-value settled leftover losers are not treated as live inventory.
        Token ids are not logged.
        """
        msgs: list[str] = []
        if not self._have_exchange_snapshot:
            return msgs
        known_by_token: dict[str, tuple[str, str, object | None]] = {}
        for key, tm in self.state.token_map.items():
            for side in ("Up", "Down"):
                tok = tm.get(side)
                if tok:
                    known_by_token[str(tok)] = (key, side, None)
        pending_maps: dict[str, dict[str, str]] = {}
        for market in self._iter_known_markets(markets):
            key = market.key()
            up = getattr(market, "up_token", None)
            down = getattr(market, "down_token", None)
            if up:
                known_by_token.setdefault(str(up), (key, "Up", market))
            if down:
                known_by_token.setdefault(str(down), (key, "Down", market))
            if up or down:
                pending_maps[key] = {
                    "Up": str(up or ""),
                    "Down": str(down or ""),
                    "condition_id": str(getattr(market, "condition_id", "") or ""),
                }

        unattributable = 0
        for token, size in list(self._exchange_sizes.items()):
            if size is None or size <= 0:
                continue
            token_s = str(token)
            if self._official_token_is_worthless(token_s):
                continue
            found = known_by_token.get(token_s)
            if found is None:
                unattributable += 1
                continue
            key, _side, market = found
            if key in self.state.token_map:
                continue
            mapped = pending_maps.get(key)
            if mapped is None and market is not None:
                mapped = {
                    "Up": str(getattr(market, "up_token", "") or ""),
                    "Down": str(getattr(market, "down_token", "") or ""),
                    "condition_id": str(getattr(market, "condition_id", "") or ""),
                }
            if mapped and (mapped.get("Up") or mapped.get("Down")):
                self.state.token_map[key] = mapped

        if unattributable:
            reason = UNATTRIBUTABLE_LIVE_INVENTORY_REASON
            self.fail_closed(reason)
            self.block_new_second_legs(reason)
            msgs.append(f"[策略] {reason}")
        else:
            # A complete snapshot with no remaining unattributable live
            # inventory lifts only this reason and its matching second-leg
            # block. Other fail_closed causes stay.
            self.clear_fail_closed(UNATTRIBUTABLE_LIVE_INVENTORY_REASON)
            self.clear_second_leg_block(UNATTRIBUTABLE_LIVE_INVENTORY_REASON)
        return msgs

    def _record_inventory_fail_closed(self, kind: str, key: str, side: str,
                                      reason: str) -> None:
        """Record one inventory fail-closed reason, replacing a prior text for the same item."""
        ident = (str(kind), str(key), str(side))
        reasons = getattr(self, "_inventory_fail_closed_reasons", None)
        if not isinstance(reasons, dict):
            self._inventory_fail_closed_reasons = {}
            reasons = self._inventory_fail_closed_reasons
        old = reasons.get(ident)
        if old and old != reason:
            self.clear_fail_closed(old)
            self.clear_second_leg_block(old)
        reasons[ident] = reason
        self.fail_closed(reason)
        self.block_new_second_legs(reason)

    def _has_live_unbooked_inventory(self, key: str, side: str,
                                    resolutions=None) -> bool:
        """True when official still shows live unbooked shares on this side.

        Worthless leftovers, merge-lag already explained, and settled
        winners left on a flat book are not live unbooked inventory. If
        there is no complete snapshot, the condition is not shown to be gone.
        """
        if not self._have_exchange_snapshot:
            return True
        official = self._official_held(key, side)
        if official is None or official <= 0:
            return False
        tm = self.state.token_map.get(key) or {}
        token = tm.get(side)
        if token and self._official_token_is_worthless(str(token)):
            return False
        pos = self.ledger.positions.get(key)
        held = d("0")
        if pos is not None:
            held = pos.up if side == "Up" else pos.down
        missing = official - held
        lag = self._explained_merge_lag(key)
        if lag > 0:
            missing = missing - lag
        if missing <= 0:
            return False
        if resolutions and key in resolutions and resolutions[key] is not None:
            rec = resolutions[key]
            if isinstance(rec, (tuple, list)) and len(rec) >= 2:
                winner = self._official_winner(rec[0], rec[1])
                if winner and side != winner:
                    return False
                if winner and side == winner and (pos is None or pos.is_flat()):
                    return False
        return True

    def _clear_resolved_inventory_fail_closed(self, official_costs=None,
                                              resolutions=None) -> None:
        """Lift only inventory reasons whose specific condition is gone.

        missing_cost clears when that inventory is no longer live-unbooked,
        including after a successful grant, or when this pass recorded
        cost_exceeds_cash for the same (key, side). A known official cost
        alone is not enough while the shares are still live-unbooked
        (for example when grant is skipped for grace, in-flight orders,
        or settled_keys). cost_exceeds_cash clears only when that
        inventory is no longer live-unbooked, including after a
        successful grant. Unrelated fail_closed reasons are left in place.
        """
        reasons = getattr(self, "_inventory_fail_closed_reasons", None)
        if not isinstance(reasons, dict) or not reasons:
            return
        if not self._have_exchange_snapshot:
            return
        for ident, reason in list(reasons.items()):
            if not isinstance(ident, tuple) or len(ident) != 3:
                continue
            kind, key, side = ident
            still_unbooked = self._has_live_unbooked_inventory(
                key, side, resolutions=resolutions,
            )
            if kind == "missing_cost":
                if still_unbooked:
                    # Cost known is not enough; only lift if this pass
                    # re-classified the same item as a cash short.
                    cash_short = ("cost_exceeds_cash", str(key), str(side)) in reasons
                    if not cash_short:
                        continue
            elif still_unbooked:
                continue
            self.clear_fail_closed(reason)
            self.clear_second_leg_block(reason)
            reasons.pop(ident, None)

    def recover_unbooked_shares(self, key: str, side: str, market: Market | None = None,
                                orders_path=None, resolutions=None, now_ts=None,
                                in_flight_keys=None) -> Decimal:
        """Official current holdings the shadow book is missing, if they may be granted."""
        official = self._official_held(key, side)
        pos = self.ledger.positions.get(key)
        held = d("0")
        if pos is not None:
            held = pos.up if side == "Up" else pos.down
        return self._should_grant_official(
            key, side, official, held,
            resolutions=resolutions, now_ts=now_ts, in_flight_keys=in_flight_keys,
        )

    def recover_unbooked_inventory(self, orders_path=None, resolutions=None,
                                   now_ts=None, in_flight_keys=None,
                                   official_costs=None, markets=None) -> list[str]:
        """Grant official current holdings the shadow book is missing.

        Settled official winners (1/0) are still taken in at zero extra cash
        so a later redeem can credit ~$1/share. Live unbooked inventory is
        only granted when an official cost is known, and cash is debited by
        that cost (never a second time for shares already on the book). If
        the cost is unknown, do not grant, do not invent a cost, and fail
        closed. A startup with no official snapshot is a no-op. Does not
        replay historical orders.jsonl.
        """
        msgs: list[str] = []
        if not self._have_exchange_snapshot:
            return msgs
        if self._state_unreadable:
            reason = UNREADABLE_STATE_RECOVER_REASON
            self.fail_closed(reason)
            self.block_new_second_legs(reason)
            msgs.append(f"[策略] {reason}")
            return msgs
        # Official live inventory whose tokens are not yet in token_map must
        # still be visible: register known markets, or fail closed if a live
        # official holding cannot be safely attributed.
        msgs.extend(self._adopt_unmapped_official_inventory(markets=markets))
        keys = set(self.ledger.positions)
        keys.update(self.state.token_map)
        keys.update(self._shadow_merged)
        # Sync lag credits first, including markets already flat on the book,
        # so an official merge that has now landed can drop the guard.
        for key in list(keys):
            self._explained_merge_lag(key)
        for key in keys:
            for side in ("Up", "Down"):
                added = self.recover_unbooked_shares(
                    key, side, orders_path=orders_path, resolutions=resolutions,
                    now_ts=now_ts, in_flight_keys=in_flight_keys,
                )
                if added <= 0:
                    continue
                if self._is_settled_winner_side(key, side, resolutions):
                    self.ledger.grant_shares(key, side, added)
                    msg = (
                        f"[策略] 按交易所现有持仓补入未入账库存 {key} {side} {added} 份"
                        f"（不重复扣现金，不按历史订单补记）"
                    )
                    print(msg)
                    msgs.append(msg)
                    continue
                cost = self._lookup_official_cost(key, side, official_costs)
                # Official costs from the trade history are for the full
                # remaining official holding. Only debit the unbooked slice
                # so already-booked shares are not charged again.
                official_held = self._official_held(key, side)
                if (cost is not None and official_held is not None
                        and official_held > 0 and added < official_held):
                    cost = _q(cost * added / official_held)
                if cost is None or cost <= 0:
                    reason = missing_official_cost_reason(key, side, added)
                    self._record_inventory_fail_closed("missing_cost", key, side, reason)
                    msgs.append(f"[策略] {reason}")
                    continue
                if cost > self.ledger.cash:
                    reason = cost_exceeds_cash_reason(key, side, added, cost)
                    self._record_inventory_fail_closed(
                        "cost_exceeds_cash", key, side, reason,
                    )
                    msgs.append(f"[策略] {reason}")
                    continue
                self.ledger.cash = _q(self.ledger.cash - cost)
                self.ledger.grant_shares(key, side, added, cost=cost)
                msg = (
                    f"[策略] 按交易所现有持仓补入未入账库存 {key} {side} {added} 份"
                    f"（按官方成本扣现金 {cost}，不按历史订单补记）"
                )
                print(msg)
                msgs.append(msg)
        self._clear_resolved_inventory_fail_closed(
            official_costs=official_costs, resolutions=resolutions,
        )
        return msgs

    # ---------- 窗口结算（dry-run 本地兑付；实盘先官方 redeem 再记账）----------
    def settle_market(self, market: Market) -> list[dict]:
        key = market.key()
        self._remember_condition_id(key, market)
        pos = self.ledger.positions.get(key)
        if pos is None or pos.is_flat():
            self._pop_pending(key)
            return []
        up_held = pos.up != 0 or pos.up_cost != 0
        down_held = pos.down != 0 or pos.down_cost != 0
        if up_held ^ down_held:
            self.note_hedge_failed(key, "结算时仍是单边库存")
        prices = market.outcome_prices
        if not prices or len(prices) < 2:
            return []
        try:
            up_p, down_p = d(prices[0]), d(prices[1])
        except Exception:
            return []
        winner = self._official_winner(up_p, down_p)
        if winner:
            # Only grant a complementary winner when official holdings still
            # show those shares. Do not mint one from historical orders.jsonl.
            recovered = self.recover_unbooked_shares(key, winner, market=market)
            if recovered > 0:
                self.ledger.grant_shares(key, winner, recovered)
                print(
                    f"[结算] {key} 按交易所现有持仓补入未入账赢家 {winner} {recovered} 份"
                    f"（不重复扣现金）"
                )
            pos = self.ledger.positions.get(key)
            win_shares = (pos.up if winner == "Up" else pos.down) if pos else d("0")
            lose_shares = (pos.down if winner == "Up" else pos.up) if pos else d("0")
            # Dry-run never places these orders on the exchange and never gets
            # an exchange snapshot, so the paper book is settled only from this
            # market's official 1/0 result. Live keeps waiting for reconcile.
            if (win_shares <= 0 and lose_shares > 0 and not self._have_exchange_snapshot
                    and not bool(getattr(self.cfg, "dry_run", False))):
                print(
                    f"[结算] {key} 只持有输家，尚未与交易所对账，暂不按 0 核销"
                )
                return []
            if not bool(getattr(self.cfg, "dry_run", False)) and win_shares > 0:
                # Live: if official still holds redeemable winners, redeem on-chain
                # before crediting ledger cash. If official is already flat, the
                # exchange auto-redeemed — bookkeeping-only apply_resolution is OK.
                need_chain = True
                if self._have_exchange_snapshot:
                    official_up = self._official_held(key, "Up")
                    official_down = self._official_held(key, "Down")
                    if official_up is not None and official_down is not None:
                        if official_up <= 0 and official_down <= 0:
                            need_chain = False
                if need_chain:
                    ops = self._position_ops
                    redeem_fn = getattr(ops, "redeem_positions", None) if ops is not None else None
                    condition_id = self._condition_id_for(key, market)
                    if not callable(redeem_fn) or not condition_id:
                        print(
                            f"[结算] {key} 需要官方 redeem，但缺少接口或 condition_id，"
                            f"本轮不兑付赢家（fail-closed）"
                        )
                        # Still expire confirmed losers at 0; do not invent winner cash.
                        if lose_shares > 0:
                            loser = "Down" if winner == "Up" else "Up"
                            self.ledger.write_off_losing(key, loser, lose_shares)
                            ev = {
                                "action": "expire_losing_zero",
                                "side": loser,
                                "shares": str(lose_shares),
                                "credit": "0",
                                "cash_after": str(self.ledger.cash),
                            }
                            print(f"[结算] {key}: {ev}")
                            return [ev]
                        return []
                    result = self._live_chain_call(
                        "redeem", key, condition_id=condition_id,
                        metadata=f"arb redeem {key}",
                    )
                    chain_status = str(result.get("status") or "")
                    if chain_status in ("deferred", "blocked", "unknown", "confirming"):
                        # Outcome not known: do not book the winner and do not
                        # write off the loser; re-check the earlier tx next round.
                        print(
                            f"[结算] {key} 官方 redeem 结果未确认（{chain_status}），"
                            f"本轮不兑付、不核销，等待查询上一笔交易"
                        )
                        return []
                    if chain_status != "confirmed":
                        err = ""
                        if isinstance(result, dict):
                            err = str(result.get("error") or "")
                        extra = f"：{err}" if err else ""
                        print(
                            f"[结算] {key} 官方 redeem 失败{extra}，不假装已兑付赢家"
                        )
                        if lose_shares > 0:
                            loser = "Down" if winner == "Up" else "Up"
                            self.ledger.write_off_losing(key, loser, lose_shares)
                            ev = {
                                "action": "expire_losing_zero",
                                "side": loser,
                                "shares": str(lose_shares),
                                "credit": "0",
                                "cash_after": str(self.ledger.cash),
                            }
                            print(f"[结算] {key}: {ev}")
                            return [ev]
                        return []
                    print(f"[结算] {key} 官方 redeem 成功，开始记账")
        events = self.ledger.apply_resolution(key, up_p, down_p)
        if events:
            self.mark_chain_booked("redeem", key)
        # Only clear pending after a real 1/0 settlement. Intermediate
        # outcomePrices that are not exactly 1/0 must be retried later.
        if events:
            self._pop_pending(key)
            self._mark_settled(key)
        for ev in events:
            print(f"[结算] {key}: {ev}")
        return events


    @staticmethod
    def _official_winner(up_p, down_p) -> str | None:
        try:
            up_p, down_p = d(up_p), d(down_p)
        except Exception:
            return None
        if up_p + down_p != d("1"):
            return None
        if up_p == d("1") and down_p == d("0"):
            return "Up"
        if down_p == d("1") and up_p == d("0"):
            return "Down"
        return None

    # ---------- official 1/0 results and stuck no-id chain unknowns ----------
    def note_official_resolutions(self, resolutions) -> None:
        """Remember markets whose official result is exactly 1/0."""
        if not isinstance(resolutions, dict):
            return
        for key, rec in resolutions.items():
            if isinstance(rec, (tuple, list)) and len(rec) >= 2:
                if self._official_winner(rec[0], rec[1]):
                    self._official_resolutions[str(key)] = (rec[0], rec[1])

    def market_officially_resolved(self, key: str) -> bool:
        return str(key) in self._official_resolutions

    def chain_resolution_keys_missing(self) -> list[str]:
        """Ledger/chain-op market keys with no known official 1/0 result yet."""
        keys: set[str] = set(self.ledger.positions)
        for rec in self._chain_ops.values():
            if isinstance(rec, dict) and rec.get("market_key"):
                keys.add(str(rec["market_key"]))
        return sorted(k for k in keys if k not in self._official_resolutions)

    @staticmethod
    def chain_record_has_tx_ref(rec: dict) -> bool:
        return bool(rec.get("transaction_id") or rec.get("transaction_hash"))

    @staticmethod
    def _is_local_not_sent_error(err) -> bool:
        text = str(err or "")
        return any(m in text for m in (
            "Gasless transactions require a Builder API Key or Relayer API Key",
            "EOA wallets do not use the relayer in this SDK version",
            "EOA wallets are not supported by the relayer in this SDK version",
        ))

    def resolve_stuck_chain_unknowns(self, resolutions=None, now_ts: float | None = None,
                                     in_flight_keys=None) -> list[str]:
        """Clear no-id/no-hash unknown merge/redeem locks only on redeem evidence.

        After the official result is 1/0, a no-id unknown is cleared only when
        the exchange snapshot shows the winning side gone and the losing side
        still held (the auto-redeem pattern). The ledger's remaining winner
        shares are credited at $1 (never an official redeem size) and the
        loser is written off at 0. Both sides still held, both sides gone, or
        missing evidence keep the lock. Records with a transaction id/hash are
        query-only and never touched here. A no-id unknown whose stored error
        is a local SDK refusal (nothing was sent) becomes failed.
        """
        msgs: list[str] = []
        now_ts = time.time() if now_ts is None else now_ts
        self.note_official_resolutions(resolutions)
        if bool(getattr(self.cfg, "dry_run", False)):
            return msgs
        changed = False
        for ck, rec in list(self._chain_ops.items()):
            if not isinstance(rec, dict):
                continue
            op = str(rec.get("op") or "")
            key = str(rec.get("market_key") or "")
            if op not in ("merge", "redeem") or not key:
                continue
            status = str(rec.get("status") or "")
            local_failed = (
                status == "failed" and not rec.get("booked")
                and self._is_local_not_sent_error(rec.get("error"))
            )
            if status != "unknown" and not local_failed:
                continue
            if self.chain_record_has_tx_ref(rec):
                continue
            if ck in self._chain_inflight:
                continue
            res = self._official_resolutions.get(key)
            if status == "unknown" and self._is_local_not_sent_error(rec.get("error")) and (
                res is None or not self._have_exchange_snapshot
            ):
                rec["status"] = "failed"
                rec["not_sent"] = True
                rec["updated_at"] = time.time()
                changed = True
                msgs.append(f"[链上] {key} 上一笔 {op} 是本地拒绝（未发出），unknown 改为 failed")
                continue
            if res is None:
                continue
            winner = self._official_winner(res[0], res[1])
            if not winner:
                continue
            if not self._have_exchange_snapshot:
                continue
            if in_flight_keys and key in in_flight_keys:
                continue
            if now_ts - self._recent_fill_ts.get(key, 0.0) < self.RECONCILE_GRACE_SEC:
                continue
            tm = self.state.token_map.get(key) or {}
            if not tm.get("Up") or not tm.get("Down"):
                continue
            real_up = self._exchange_sizes.get(str(tm["Up"]), d("0"))
            real_down = self._exchange_sizes.get(str(tm["Down"]), d("0"))
            loser = "Down" if winner == "Up" else "Up"
            win_real = real_up if winner == "Up" else real_down
            lose_real = real_down if winner == "Up" else real_up
            local_refusal = status == "unknown" and self._is_local_not_sent_error(rec.get("error"))
            if win_real > 0 and lose_real > 0:
                if local_refusal:
                    rec["status"] = "failed"
                    rec["not_sent"] = True
                    rec["updated_at"] = time.time()
                    changed = True
                    msgs.append(f"[链上] {key} 上一笔 {op} 是本地拒绝（未发出），unknown 改为 failed")
                    continue
                note = (key, "both-held")
                if note not in self._resolved_merge_skip_logged:
                    self._resolved_merge_skip_logged.add(note)
                    msgs.append(
                        f"[链上] {key} 无编号 unknown {op}：官方已 1/0，但交易所两侧仍有份额，"
                        f"保持锁定，不重发"
                    )
                continue
            if not (win_real <= 0 and lose_real > 0):
                # Both sides gone or anything else: evidence incomplete.
                if local_refusal:
                    rec["status"] = "failed"
                    rec["not_sent"] = True
                    rec["updated_at"] = time.time()
                    changed = True
                    msgs.append(f"[链上] {key} 上一笔 {op} 是本地拒绝（未发出），unknown 改为 failed")
                continue
            pos = self.ledger.positions.get(key)
            events = []
            if pos is not None and not pos.is_flat():
                win_shares = pos.up if winner == "Up" else pos.down
                lose_shares = pos.down if winner == "Up" else pos.up
                if win_shares > 0:
                    events = self.ledger.apply_resolution(key, res[0], res[1])
                elif lose_shares > 0:
                    # No ledger winner shares: write the loser off at 0 only,
                    # never invent winner cash.
                    self.ledger.write_off_losing(key, loser, lose_shares)
                    events = [{"action": "expire_losing_zero", "side": loser,
                               "shares": str(lose_shares), "credit": "0"}]
            self._chain_ops.pop(ck, None)
            self._chain_handles.pop(ck, None)
            changed = True
            left = self.ledger.positions.get(key)
            if left is None or left.is_flat():
                self._pop_pending(key)
                self._mark_settled(key)
            msgs.append(
                f"[链上] {key} 无编号 unknown {op}：官方 {winner} 赢，交易所赢家已离开、"
                f"输家仍在，按赎回处理，解除锁定并按账本剩余份额记账 {events}"
            )
        if changed:
            self._persist_chain_state_now()
        return msgs

    def reconcile_with_exchange(self, token_sizes: dict[str, float] | None,
                                exchange_cash: float | None = None,
                                now_ts: float | None = None,
                                resolutions: dict | None = None,
                                token_prices: dict | None = None,
                                token_values: dict | None = None,
                                in_flight_keys=None,
                                official_costs=None, markets=None) -> list[str]:
        """Align the shadow ledger with an exchange inventory snapshot.

        This must not treat every "ledger shares > exchange shares" gap as a
        losing write-off at price 0. Official 1/0 settlement credits $1 per
        winning share via redeem / apply_resolution. A paired disappearance
        of Up and Down is booked as a complement merge. If official prices
        are not yet 1/0, one-sided gaps are left in place and reported;
        cash is never overwritten with the exchange balance.

        `token_sizes` should be a complete token_id -> size map for the
        markets in token_map; a missing token is treated as size 0.
        `resolutions` is an optional market_key -> (up_price, down_price).
        Missing official holdings are granted from the snapshot, never from
        historical orders.jsonl.
        """
        now_ts = time.time() if now_ts is None else now_ts
        msgs: list[str] = []
        resolutions = resolutions or {}
        if token_sizes is not None:
            self._have_exchange_snapshot = True
            self._exchange_sizes = {str(t): d(s) for t, s in token_sizes.items()}
            self._exchange_prices = {str(t): d(v) for t, v in (token_prices or {}).items() if v is not None}
            self._exchange_values = {str(t): d(v) for t, v in (token_values or {}).items() if v is not None}
            # First take in official shares the book is missing (live inventory
            # or official winners while the book still has a position).
            for rec_msg in self.recover_unbooked_inventory(
                resolutions=resolutions, now_ts=now_ts, in_flight_keys=in_flight_keys,
                official_costs=official_costs, markets=markets,
            ):
                msgs.append(rec_msg)
            for key, pos in list(self.ledger.positions.items()):
                tm = self.state.token_map.get(key)
                if not tm:
                    msgs.append(f"[对账] {key} 没有 token_map，跳过，以免误核销")
                    continue
                if now_ts - self._recent_fill_ts.get(key, 0.0) < self.RECONCILE_GRACE_SEC:
                    msgs.append(f"[对账] {key} 在成交宽限期内，不对账收缩")
                    continue
                held_up, held_down = pos.up, pos.down
                real_up = self._exchange_sizes.get(str(tm.get("Up", "")), d("0"))
                real_down = self._exchange_sizes.get(str(tm.get("Down", "")), d("0"))
                diff_up = held_up - real_up
                diff_down = held_down - real_down
                if diff_up <= 0 and diff_down <= 0:
                    continue

                winner = None
                if key in resolutions and resolutions[key] is not None:
                    rec = resolutions[key]
                    if isinstance(rec, (tuple, list)) and len(rec) >= 2:
                        winner = self._official_winner(rec[0], rec[1])

                if winner:
                    up_p, down_p = resolutions[key][0], resolutions[key][1]
                    # Typical auto-redeem: both tokens have left the exchange.
                    # apply_resolution credits $1 per winning share and writes
                    # off losers at 0. Do not call write_off_losing on winners.
                    if real_up <= 0 and real_down <= 0:
                        events = self.ledger.apply_resolution(key, up_p, down_p)
                        if events:
                            self._mark_settled(key)
                            for ev in events:
                                msgs.append(f"[对账] {key} 官方结算: {ev}")
                        else:
                            msgs.append(f"[对账] {key} 官方价格已是 1/0，但结算没有事件")
                        continue
                    if winner == "Up" and diff_down > 0 and diff_up <= 0 and pos.down > 0:
                        take = diff_down if diff_down <= pos.down else pos.down
                        self.ledger.write_off_losing(key, "Down", take)
                        msgs.append(f"[对账] {key} Down 官方为 0，核销输家 {take} 份")
                        continue
                    if winner == "Down" and diff_up > 0 and diff_down <= 0 and pos.up > 0:
                        take = diff_up if diff_up <= pos.up else pos.up
                        self.ledger.write_off_losing(key, "Up", take)
                        msgs.append(f"[对账] {key} Up 官方为 0，核销输家 {take} 份")
                        continue
                    # Winner shares missing while the other side still sits on
                    # the exchange: Ledger.redeem would also wipe the loser,
                    # so wait rather than invent a partial redeem.
                    msgs.append(
                        f"[对账] {key} 官方已是 1/0，但交易所仍有残余份额，"
                        f"暂不全额兑付，以免误清（Up {held_up}->{real_up}, Down {held_down}->{real_down}）"
                    )
                    continue

                if diff_up > 0 and diff_down > 0:
                    paired = diff_up if diff_up <= diff_down else diff_down
                    pos = self.ledger.positions.get(key)
                    if pos is not None:
                        cap = pos.up if pos.up <= pos.down else pos.down
                        if paired > cap:
                            paired = cap
                        if paired > 0:
                            credit = self.ledger.merge(key, paired)
                            msgs.append(
                                f"[对账] {key} 两侧同时减少 {paired} 份，按配对合并，现金+{credit}"
                            )
                    # Any leftover one-sided gap waits for official 1/0 prices.
                    pos = self.ledger.positions.get(key)
                    if pos and (pos.up > real_up or pos.down > real_down):
                        msgs.append(
                            f"[对账] {key} 仍有单边差额，官方结果未到 1/0，暂不核销"
                        )
                    continue

                msgs.append(
                    f"[对账] {key} 账本多于交易所（Up {held_up}->{real_up}, "
                    f"Down {held_down}->{real_down}），官方结果未到 1/0，暂不核销，等待结算"
                )

            for key, pending in list(self.state.pending.items()):
                last = max(pending.opened_at, self._recent_fill_ts.get(key, 0.0))
                if now_ts - last < self.RECONCILE_GRACE_SEC:
                    continue
                pos = self.ledger.positions.get(key)
                if pos is not None and not pos.is_flat():
                    # Inventory is still on the book; a zero exchange size is
                    # not enough to call this a phantom leg.
                    continue
                real = self._exchange_sizes.get(str(pending.token_id))
                if real is None or real <= 0:
                    self._pop_pending(key)
                    msgs.append(f"[对账] {key} 账本已平且交易所无份额，移除空挂单腿")
                elif real < pending.shares:
                    msgs.append(f"[对账] {key} 挂单腿 {pending.shares} → 交易所实际 {real}")
                    pending.shares = real

        if exchange_cash is not None:
            self._exchange_cash = d(exchange_cash)
            self._have_exchange_cash = True
            msgs.append(
                f"[对账] 交易所可用现金 {float(exchange_cash):.2f}"
                f"（账本现金 {self.ledger.cash}，预算取较小值，不对账本现金做覆盖）"
            )
        elif token_sizes is not None:
            # A complete inventory snapshot that omitted cash means we cannot
            # trust the previous exchange figure for live budgeting.
            self._have_exchange_cash = False
            self._exchange_cash = None
            msgs.append("[对账] 本次快照无交易所现金，实盘开仓预算 fail-closed，直至下次拉到余额")
        # Official holdings may have been granted into the book as one-sided
        # inventory without a pending leg; route them into the pending path.
        msgs.extend(self.restore_pending_for_one_sided_inventory(reason="对账后"))
        if token_sizes is not None:
            msgs.extend(self.resolve_stuck_chain_unknowns(
                resolutions=resolutions, now_ts=now_ts, in_flight_keys=in_flight_keys,
            ))
        else:
            self.note_official_resolutions(resolutions)
        return msgs

    @staticmethod
    def _json_safe_unconfirmed(items) -> list[dict]:
        """Serialize unconfirmed fill items; OrderIntent -> plain dict."""
        from dataclasses import asdict, is_dataclass

        out: list[dict] = []
        for item in items or []:
            if not isinstance(item, dict):
                continue
            row = {}
            for k, v in item.items():
                if k == "intent" and v is not None and is_dataclass(v):
                    data = asdict(v)
                    side = data.get("side")
                    data["side"] = str(getattr(side, "value", side) or "BUY")
                    row[k] = data
                else:
                    row[k] = v
            out.append(row)
        return out

    def _restore_runtime_locks(self, data: dict) -> None:
        """Restore first-leg submission locks, cash reservations and chain ops."""
        for k in (data.get("first_leg_submitted") or []):
            if k:
                self._first_leg_submitted.add(str(k))
        raw_unknown = data.get("unknown_submissions") or {}
        restored_unknown: dict[str, dict] = {}
        if isinstance(raw_unknown, dict):
            for k, v in raw_unknown.items():
                if k and isinstance(v, dict):
                    restored_unknown[str(k)] = dict(v)
                    if str(v.get("kind") or "") == "first_leg":
                        self._first_leg_submitted.add(str(k))
        self._unknown_submissions_state = restored_unknown
        reservations: dict[str, Decimal] = {}
        raw = data.get("cash_reservations") or {}
        if isinstance(raw, dict):
            for rid, amount in raw.items():
                try:
                    amt = d(amount)
                except Exception:
                    continue
                if rid and amt > 0:
                    reservations[str(rid)] = amt
        self._cash_reservations = reservations
        self._reserved_cash = _q(sum(reservations.values(), Decimal("0")))
        saved_reserved = data.get("reserved_cash")
        if saved_reserved is not None:
            try:
                saved = d(saved_reserved)
            except Exception:
                saved = None
            # Never under-reserve: if the saved total exceeds the itemized sum
            # (e.g. a partially written map), keep the larger figure.
            if saved is not None and saved > self._reserved_cash:
                self._reserved_cash = _q(saved)
        ops = data.get("chain_ops") or {}
        if isinstance(ops, dict):
            self._chain_ops = {
                str(k): dict(v) for k, v in ops.items() if isinstance(v, dict)
            }
        fills = data.get("unconfirmed_fills") or []
        if isinstance(fills, list):
            self._unconfirmed_fills_state = [dict(x) for x in fills if isinstance(x, dict)]
        # Persist fail-closed / second-leg block across restarts so a risk-write
        # failure after a successful on_filled cannot reopen trading.
        raw_fc = data.get("fail_closed_reasons")
        restored_fc: set[str] = set()
        if isinstance(raw_fc, list):
            for r in raw_fc:
                text = str(r or "").strip()
                if text:
                    restored_fc.add(text)
        single_fc = data.get("fail_closed_reason")
        if single_fc is not None:
            text = str(single_fc or "").strip()
            if text:
                # May be a joined string ("a；b"); keep as one reason entry too.
                restored_fc.add(text)
                for part in text.split("；"):
                    p = part.strip()
                    if p:
                        restored_fc.add(p)
        if restored_fc:
            self._fail_closed_reasons = set(restored_fc)
            # Prefer the saved joined string when present.
            if single_fc is not None and str(single_fc).strip():
                self._fail_closed_reason = str(single_fc).strip()
            else:
                self._fail_closed_reason = "；".join(sorted(restored_fc))
            print(f"[恢复] 重启恢复停机闭合：{self._fail_closed_reason}")
        raw_block = data.get("block_new_second_legs_reasons")
        restored_block: set[str] = set()
        if isinstance(raw_block, list):
            for r in raw_block:
                restored_block.add(str(r) if r is not None else "")
        if data.get("block_new_second_legs") or restored_block:
            self._block_new_second_legs_reasons = set(restored_block) or {""}
            self._block_new_second_legs = True
            print("[恢复] 重启恢复第二腿封锁")
        opened = data.get("leg_opened_at") or {}
        if isinstance(opened, dict):
            restored_opened: dict[str, float] = {}
            for k, v in opened.items():
                try:
                    ts = float(v)
                except (TypeError, ValueError):
                    continue
                if ts > 0:
                    restored_opened[str(k)] = ts
            self._leg_opened_at = restored_opened

    def _pending_opened_at_snapshot(self) -> dict[str, float]:
        """Open times to persist: remembered ones, overridden by live pending legs.

        Entries are dropped once the market holds no inventory and has no
        pending leg, so the map cannot grow without bound.
        """
        out: dict[str, float] = {}
        for k, ts in self._leg_opened_at.items():
            pos = self.ledger.positions.get(k)
            if k in self.state.pending or (pos is not None and (pos.up > 0 or pos.down > 0)):
                out[str(k)] = float(ts)
        for k, p in self.state.pending.items():
            try:
                out[str(k)] = float(p.opened_at)
            except (TypeError, ValueError):
                continue
        self._leg_opened_at = dict(out)
        return out

    def _restored_opened_at(self, key: str) -> tuple[float, bool]:
        """Original opened_at for a rebuilt pending leg, or now if none was saved."""
        saved = self._leg_opened_at.get(key)
        if saved is not None:
            try:
                val = float(saved)
            except (TypeError, ValueError):
                val = 0.0
            if val > 0:
                return val, True
        return time.time(), False

    def restore_pending_for_one_sided_inventory(self, reason: str = "") -> list[str]:
        """Rebuild pending legs for leftover unhedged ledger inventory.

        Strictly one-sided: a market qualifies when exactly one side holds
        shares and there is no pending leg, and the market is not settled. The
        pending shares equal the held shares; entry cost is the booked side
        cost (price = cost / shares, fee 0), so the combined Yes+No cost check
        in _complete_or_unwind (locked residual must be > 0) uses the real
        cost. If the booked cost is missing (<= 0), the pending is unwind-only
        so no second leg is bought against an unknown cost.

        Both sides held but unequal (e.g. 5 vs 2 after a second-leg overfill
        whose unwind-only pending was lost): only the unmatched excess
        (max - min) is restored, on the larger side, marked unwind-only so the
        paired part is never sold as excess and no second leg is bought. The
        paired quantity is left untouched on the ledger.

        opened_at: reuse the persisted original open time ("leg_opened_at")
        when the state file has one; otherwise fall back to now.
        """
        restored: list[str] = []
        for key, pos in list(self.ledger.positions.items()):
            if key in self.state.pending or key in self.settled_keys:
                continue
            up_held = pos.up > 0
            down_held = pos.down > 0
            excess_only = False
            if up_held and down_held:
                if pos.up == pos.down:
                    continue
                excess_only = True
                up_bigger = pos.up > pos.down
                side = "Up" if up_bigger else "Down"
                other = "Down" if up_bigger else "Up"
                held = pos.up if up_bigger else pos.down
                shares = abs(pos.up - pos.down)
                cost = pos.up_cost if up_bigger else pos.down_cost
            elif up_held != down_held:
                side = "Up" if up_held else "Down"
                other = "Down" if up_held else "Up"
                held = pos.up if up_held else pos.down
                shares = held
                cost = pos.up_cost if up_held else pos.down_cost
            else:
                continue
            if shares <= 0 or held <= 0:
                continue
            tm = self.state.token_map.get(key) or {}
            token_id = str(tm.get(side) or "")
            unknown_cost = cost is None or cost <= 0
            # Average cost per share of the held side; the excess carries the
            # same per-share cost (same allocation as the live overfill path).
            entry_price = (cost / held) if not unknown_cost else d("0")
            opened_at, from_saved = self._restored_opened_at(key)
            self.state.pending[key] = PendingLeg(
                market_key=key,
                filled_side=side,
                other_side=other,
                shares=shares,
                entry_price=entry_price,
                entry_fee=d("0"),
                opened_at=opened_at,
                token_id=token_id,
                unwind_only=bool(unknown_cost or excess_only),
            )
            self._leg_opened_at[key] = opened_at
            clock = "沿用原来的开仓时间" if from_saved else "没有保存的开仓时间，从现在开始计时"
            if excess_only:
                self.note_hedge_failed(key, "两侧不等库存的未配对余量恢复为只撤腿挂单", silent=True)
                paired = min(pos.up, pos.down)
                msg = (
                    f"[策略] {key} {reason}发现两侧库存不等 Up {pos.up} / Down {pos.down} "
                    f"但没有挂单腿，已把未配对余量 {side} {shares} 份恢复为只撤腿的挂单腿"
                    f"（已配对 {paired} 份保留不动，不补第二腿；{clock}）"
                )
            else:
                self.note_hedge_failed(key, "单边库存恢复为挂单腿", silent=True)
                extra = "（成本未知，只允许按撤腿规则处理，不补第二腿）" if unknown_cost else ""
                msg = (
                    f"[策略] {key} {reason}发现单边库存 {side} {shares} 份但没有挂单腿，"
                    f"已恢复为挂单腿，后续按补腿/撤腿规则处理{extra}（{clock}）"
                )
            print(msg)
            restored.append(msg)
        return restored

    # ---------- 状态持久化（重启不丢挂单腿和账本）----------
    def state_dict(self) -> dict:
        pre = getattr(self, "_pre_serialize_hook", None)
        if callable(pre):
            try:
                pre()
            except Exception:  # noqa: BLE001
                pass
        return {
            "last_hash": dict(self.state.last_hash),
            "pending": {k: v.as_dict() for k, v in self.state.pending.items()},
            "token_map": {k: dict(v) for k, v in self.state.token_map.items()},
            "settled_keys": sorted(self.settled_keys),
            "hedge_failed_keys": sorted(self.hedge_failed_keys),
            "shadow_merged": {k: str(v) for k, v in self._shadow_merged.items() if v > 0},
            "loss_anchor_date": self._day_date,
            "day_start_realized": None if self._day_start_realized is None else str(self._day_start_realized),
            "first_leg_submitted": sorted(self._first_leg_submitted),
            "unknown_submissions": {
                str(k): dict(v) for k, v in getattr(self, "_unknown_submissions_state", {}).items()
            },
            "cash_reservations": {
                str(k): str(v) for k, v in self._cash_reservations.items() if v > 0
            },
            "reserved_cash": str(self._reserved_cash if self._reserved_cash > 0 else Decimal("0")),
            "unconfirmed_fills": self._json_safe_unconfirmed(self._unconfirmed_fills_state),
            "chain_ops": {k: dict(v) for k, v in self._chain_ops.items()},
            "late_fill_recovery": [dict(r) for r in self._late_fill_recovery],
            "leg_opened_at": self._pending_opened_at_snapshot(),
            "fail_closed_reasons": sorted(
                str(r) for r in (getattr(self, "_fail_closed_reasons", None) or set()) if str(r).strip()
            ),
            "fail_closed_reason": self._fail_closed_reason,
            "block_new_second_legs": bool(getattr(self, "_block_new_second_legs", False)),
            "block_new_second_legs_reasons": sorted(
                str(r) for r in (getattr(self, "_block_new_second_legs_reasons", None) or set())
                if str(r).strip() or r == ""
            ),
            "ledger": {
                "cash": str(self.ledger.cash),
                "starting_cash": str(self.ledger.starting_cash),
                "positions": {k: {"up": str(p.up), "down": str(p.down),
                                   "up_cost": str(getattr(p, "up_cost", 0)),
                                   "down_cost": str(getattr(p, "down_cost", 0))}
                              for k, p in self.ledger.positions.items()},
                "realized_pnl": str(self.ledger.realized_pnl),
                "fees_paid": str(self.ledger.fees_paid),
                "n_trades": self.ledger.n_trades,
                "n_merges": self.ledger.n_merges,
                "n_unwinds": self.ledger.n_unwinds,
                "n_redeems": self.ledger.n_redeems,
            },
        }

    def important_state(self) -> dict:
        """Ledger + pending legs that must not be lost. Excludes last_hash."""
        data = self.state_dict()
        return {"pending": data["pending"], "ledger": data["ledger"],
                "token_map": data.get("token_map", {}),
                "settled_keys": data.get("settled_keys", []),
                "hedge_failed_keys": data.get("hedge_failed_keys", []),
                "shadow_merged": data.get("shadow_merged", {}),
                "loss_anchor_date": data.get("loss_anchor_date"),
                "day_start_realized": data.get("day_start_realized"),
                "first_leg_submitted": data.get("first_leg_submitted", []),
                "unknown_submissions": data.get("unknown_submissions", {}),
                "cash_reservations": data.get("cash_reservations", {}),
                "unconfirmed_fills": data.get("unconfirmed_fills", []),
                "chain_ops": data.get("chain_ops", {}),
                "leg_opened_at": data.get("leg_opened_at", {}),
                "fail_closed_reasons": data.get("fail_closed_reasons", []),
                "fail_closed_reason": data.get("fail_closed_reason"),
                "block_new_second_legs": data.get("block_new_second_legs", False),
                "block_new_second_legs_reasons": data.get("block_new_second_legs_reasons", [])}

    def save_state(self, path: str | None = None):
        """Atomically write arb_state.json (temp file + rename)."""
        if self._state_unreadable:
            print("[策略] 状态文件损坏或无法解析，拒绝覆盖，保留原文件")
            return
        dest = Path(path or self.state_path)
        atomic_write_text(dest, json.dumps(self.state_dict(), indent=2) + "\n")

    @classmethod
    def _fail_closed_unreadable_state(cls, cfg, path: Path, reason: str):
        """Keep the damaged file, do not start a fresh empty book as tradable."""
        strat = cls(cfg, state_path=str(path))
        strat._state_unreadable = True
        strat.fail_closed(reason)
        strat.block_new_second_legs(reason)
        print(f"[策略] {reason}")
        return strat

    @classmethod
    def load(cls, cfg, path: str = "arb_state.json"):
        p = Path(path)
        if not p.exists():
            return cls(cfg, state_path=str(p))
        reason = UNREADABLE_STATE_LOAD_REASON
        try:
            raw = p.read_text(encoding="utf-8")
        except (OSError, UnicodeError):
            return cls._fail_closed_unreadable_state(cfg, p, reason)
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return cls._fail_closed_unreadable_state(cfg, p, reason)
        if not isinstance(data, dict):
            return cls._fail_closed_unreadable_state(cfg, p, reason)
        try:
            return cls._load_parsed_state(cfg, p, data)
        except Exception:
            return cls._fail_closed_unreadable_state(cfg, p, reason)

    @classmethod
    def _load_parsed_state(cls, cfg, p: Path, data: dict):
        led = data.get("ledger", {})
        if not isinstance(led, dict):
            raise ValueError("ledger is not an object")
        positions = {}
        for k, v in led.get("positions", {}).items():
            positions[k] = Position(
                up=d(v["up"]), down=d(v["down"]),
                up_cost=d(v["up_cost"]) if "up_cost" in v else Decimal("0"),
                down_cost=d(v["down_cost"]) if "down_cost" in v else Decimal("0"),
            )
        ledger = Ledger(
            name="conservative",
            cash=d(led.get("cash", cfg.starting_cash)),
            starting_cash=d(led.get("starting_cash", cfg.starting_cash)),
            positions=positions,
            realized_pnl=d(led.get("realized_pnl", "0")),
            fees_paid=d(led.get("fees_paid", "0")),
            n_trades=int(led.get("n_trades", 0)),
            n_merges=int(led.get("n_merges", 0)),
            n_unwinds=int(led.get("n_unwinds", 0)),
            n_redeems=int(led.get("n_redeems", 0)),
        )
        strat = cls(cfg, ledger=ledger, state_path=str(p))
        strat.state.last_hash = data.get("last_hash", {})
        strat.state.token_map = {k: dict(v) for k, v in (data.get("token_map") or {}).items()}
        strat.settled_keys = {str(k) for k in (data.get("settled_keys") or [])}
        strat.hedge_failed_keys = {str(k) for k in (data.get("hedge_failed_keys") or [])}
        strat._late_fill_recovery = [
            dict(r) for r in (data.get("late_fill_recovery") or []) if isinstance(r, dict)
        ]
        if strat._late_fill_recovery:
            print(
                f"[恢复] 有 {len(strat._late_fill_recovery)} 笔已结算市场的迟到成交待人工处理"
                f"（late_fill_recovery）"
            )
        merged = {}
        for k, v in (data.get("shadow_merged") or {}).items():
            try:
                qty = d(v)
            except Exception:
                continue
            if qty > 0:
                merged[str(k)] = qty
        strat._shadow_merged = merged
        strat.state.pending = {
            k: PendingLeg(
                market_key=v["market_key"], filled_side=v["filled_side"],
                other_side=v["other_side"], shares=d(v["shares"]),
                entry_price=d(v["entry_price"]), entry_fee=d(v["entry_fee"]),
                opened_at=float(v["opened_at"]),
                token_id=v.get("token_id", ""),
                unwind_only=bool(v.get("unwind_only", False)),
            )
            for k, v in data.get("pending", {}).items()
        }
        # Restore same-day loss anchor if present (risk_state wins once bind_risk runs).
        saved_date = data.get("loss_anchor_date") or ""
        saved_anchor = data.get("day_start_realized")
        if saved_date == shanghai_today() and saved_anchor is not None:
            strat._day_date = saved_date
            strat._day_start_realized = d(saved_anchor)
        # Official-holdings recovery runs on the first exchange snapshot,
        # not from historical orders.jsonl (a flat book with no snapshot is a no-op).
        strat.recover_unbooked_inventory()
        strat.merge_paired_inventory()
        strat._restore_runtime_locks(data)
        # A persisted pending leg carries its own original opened_at; it wins.
        for k, p in strat.state.pending.items():
            strat._leg_opened_at[str(k)] = float(p.opened_at)
        # Leftover one-sided inventory means this window already failed to hedge;
        # persist the no-reentry block so a later flatten cannot reopen it.
        # Also rebuild a pending leg for it so on_books routes it through
        # _complete_or_unwind (complete the second leg, or unwind under the
        # existing unwind rules when HOLD_TO_SETTLEMENT=false) instead of
        # leaving it stuck with pending=False.
        for key, pos in list(strat.ledger.positions.items()):
            if key in strat.state.pending:
                continue
            if strat._position_is_unhedged(pos):
                up_held = pos.up != 0 or pos.up_cost != 0
                down_held = pos.down != 0 or pos.down_cost != 0
                if up_held ^ down_held:
                    strat.note_hedge_failed(key, "重启时仍有单边库存", silent=True)
        strat.restore_pending_for_one_sided_inventory(reason="重启")
        # Surgical consistency: a flat book should have realized_pnl = cash - starting_cash.
        # Older runs never updated the field, so backfill when there is no open risk.
        open_pos = any(not pos.is_flat() for pos in ledger.positions.values())
        if not open_pos and not strat.state.pending:
            expected = ledger.cash - ledger.starting_cash
            if ledger.realized_pnl != expected:
                ledger.realized_pnl = expected
        print(f"[策略] 恢复状态：现金={ledger.cash}，已实现盈亏={ledger.realized_pnl}，"
              f"挂单腿={len(strat.state.pending)}，累计成交={ledger.n_trades}")
        return strat
