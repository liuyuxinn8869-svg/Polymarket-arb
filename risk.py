"""风控层：限额检查写死在这里，策略层无权绕过。

每日敞口（daily_opened）只统计当天新开的第一腿，零点重置。
当前开仓风险（daily_exposure / positions）在合并、撤腿、兑付后释放。
补第二腿和撤腿/平仓不受每日敞口和单市场仓位上限拦截，避免把已成交的第一腿搁浅。
"""
import json
import time
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

from polymarket_arb_paper.persist import atomic_write_text

SHANGHAI = ZoneInfo("Asia/Shanghai")


def shanghai_today() -> str:
    """Calendar date in Asia/Shanghai, independent of the process TZ."""
    return datetime.now(SHANGHAI).strftime("%Y-%m-%d")


class RiskBreach(Exception):
    pass


class RiskManager:
    def __init__(self, cfg, state_path="risk_state.json"):
        self.cfg = cfg
        self.state_path = Path(state_path)
        self._load()

    def _load(self):
        today = shanghai_today()
        existed = self.state_path.exists()
        if existed:
            data = json.loads(self.state_path.read_text(encoding="utf-8"))
        else:
            data = {}
        prev_date = data.get("date")
        if prev_date != today:
            data = {
                "date": today,
                "daily_exposure": 0.0,
                "daily_opened": 0.0,
                "positions": {},
                "leg_meta": {},
                "order_ts": [],
            }
            # True day roll (file had an earlier date): snapshot current realized later.
            # First/empty file: do not treat as a roll — missing anchor uses 0, not current.
            self._need_new_day_anchor = bool(existed and prev_date)
            self.day_start_realized = None
        else:
            self._need_new_day_anchor = False
            if data.get("day_start_realized") is not None:
                self.day_start_realized = float(data["day_start_realized"])
            else:
                self.day_start_realized = None
        self.date = today
        self.daily_exposure = float(data.get("daily_exposure", 0.0))  # current open risk
        # Cumulative first-leg notional today. Old files only had daily_exposure
        # as a never-decreasing BUY total; use that as a conservative cap until
        # the next midnight rather than resetting the author's daily limit.
        if "daily_opened" in data:
            self.daily_opened = float(data.get("daily_opened", 0.0))
        else:
            self.daily_opened = float(data.get("daily_exposure", 0.0))
        self.positions = defaultdict(float, data.get("positions", {}))
        self.leg_meta = dict(data.get("leg_meta", {}))
        self.order_ts = data.get("order_ts", [])
        self.defer_saves = False
        self._dirty = False

    def export_state(self) -> dict:
        return {
            "date": getattr(self, "date", None) or shanghai_today(),
            "daily_exposure": self.daily_exposure,
            "daily_opened": self.daily_opened,
            "positions": dict(self.positions),
            "leg_meta": dict(self.leg_meta),
            "order_ts": list(self.order_ts[-1000:]),
            "day_start_realized": self.day_start_realized,
        }

    def ensure_day_anchor(self, current_realized) -> Decimal:
        """Return the Shanghai day-start realized anchor, creating it if needed.

        Same calendar day: never replace an existing anchor with current realized.
        New Shanghai day (file had a previous date): snapshot current realized.
        Mid-day upgrade / first file with no anchor: persist 0, not current realized.
        """
        today = shanghai_today()
        if self.date != today:
            # Clock crossed midnight while the process was up.
            self.date = today
            self.daily_exposure = 0.0
            self.daily_opened = 0.0
            self.order_ts = []
            self.day_start_realized = float(current_realized)
            self._need_new_day_anchor = False
            self._save()
            return Decimal(str(self.day_start_realized))
        if self.day_start_realized is not None:
            return Decimal(str(self.day_start_realized))
        if getattr(self, "_need_new_day_anchor", False):
            self.day_start_realized = float(current_realized)
            self._need_new_day_anchor = False
        else:
            self.day_start_realized = 0.0
        self._save()
        return Decimal(str(self.day_start_realized))

    def daily_realized_loss(self, current_realized) -> Decimal:
        """Loss since the day-start anchor: anchor - current realized."""
        base = self.ensure_day_anchor(current_realized)
        return base - Decimal(str(current_realized))

    def _save(self):
        if self.defer_saves:
            self._dirty = True
            return
        atomic_write_text(self.state_path, json.dumps(self.export_state()) + "\n")
        self._dirty = False

    @staticmethod
    def _kind(intent, kind=None) -> str:
        if kind:
            return kind
        kind = getattr(intent, "kind", "") or ""
        if kind:
            return kind
        return "unwind" if intent.side.value == "SELL" else "first_leg"

    def check(self, intent, kind=None):
        kind = self._kind(intent, kind)
        closing = kind in {"second_leg", "unwind"}
        # Completing a hedge or closing a leg must never be stranded by
        # exposure / position / rate caps. Price band still applies to new
        # first legs only.
        if closing:
            return

        if not (self.cfg.min_price <= intent.price <= self.cfg.max_price):
            raise RiskBreach(f"价格 {intent.price} 超出允许区间 [{self.cfg.min_price}, {self.cfg.max_price}]")
        current = self.positions[intent.token_id]
        if (
            self.cfg.max_position_per_market > 0
            and intent.side.value == "BUY"
            and current + intent.notional > self.cfg.max_position_per_market
        ):
            raise RiskBreach(
                f"单市场仓位超限：当前 {current:.2f} + 本次 {intent.notional:.2f} "
                f"> 上限 {self.cfg.max_position_per_market}"
            )
        if (
            self.cfg.max_daily_exposure > 0
            and intent.side.value == "BUY"
            and self.daily_opened + intent.notional > self.cfg.max_daily_exposure
        ):
            raise RiskBreach(
                f"每日敞口超限：{self.daily_opened:.2f} + {intent.notional:.2f} "
                f"> {self.cfg.max_daily_exposure}"
            )
        now = time.time()
        self.order_ts = [t for t in self.order_ts if now - t < 60]
        if self.cfg.max_orders_per_minute > 0 and len(self.order_ts) >= self.cfg.max_orders_per_minute:
            raise RiskBreach(f"下单频率超限：60 秒内已有 {len(self.order_ts)} 笔")

    def note_order_submitted(self) -> None:
        """Count one order actually handed to the exchange toward the per-minute cap.

        Called right before executor.place_limit_order, so rejected and
        zero-fill submissions count too (record() only runs on booked fills).
        Local pre-checks that never reach the exchange are not counted.
        MAX_ORDERS_PER_MINUTE=0 keeps meaning unlimited.
        """
        self.order_ts.append(time.time())
        self._save()

    def record(self, intent, kind=None, market_key: str | None = None, filled_size=None):
        kind = self._kind(intent, kind)
        if kind == "first_leg" and intent.side.value == "BUY":
            size = float(filled_size) if filled_size is not None else float(intent.size)
            notional = float(intent.price) * size
            self.daily_opened += notional
            if market_key:
                self.leg_meta[intent.token_id] = {
                    "market_key": market_key,
                    "notional": notional,
                    "side": intent.side.value,
                }
        self._save()

    def reconcile(self, strategy) -> None:
        """Rebuild open risk from the strategy ledger and pending legs.

        Keeps daily_opened (the daily cap counter) unchanged.
        """
        new_positions: dict[str, float] = {}
        open_exposure = 0.0
        pending = getattr(getattr(strategy, "state", None), "pending", {}) or {}
        ledger = getattr(strategy, "ledger", None)

        for key, p in pending.items():
            notional = float(p.shares * p.entry_price)
            open_exposure += notional
            token = getattr(p, "token_id", "") or ""
            if token:
                new_positions[token] = new_positions.get(token, 0.0) + notional
                self.leg_meta[token] = {
                    "market_key": key,
                    "notional": notional,
                    "side": getattr(p, "filled_side", ""),
                }

        live_keys = set(pending)
        if ledger is not None:
            for key, pos in ledger.positions.items():
                if pos.is_flat():
                    continue
                live_keys.add(key)
                if key in pending:
                    continue
                leftover = float(getattr(pos, "up_cost", 0) + getattr(pos, "down_cost", 0))
                open_exposure += leftover
                for token, meta in list(self.leg_meta.items()):
                    if meta.get("market_key") == key:
                        new_positions[token] = float(meta.get("notional") or leftover)

        # Drop meta for markets that are no longer open.
        self.leg_meta = {t: m for t, m in self.leg_meta.items() if m.get("market_key") in live_keys}
        self.positions = defaultdict(float, new_positions)
        self.daily_exposure = open_exposure
        self._save()
