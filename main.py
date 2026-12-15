"""主循环：geoblock 自检 → 发现 5m/15m 市场 → 官方市场 WebSocket 收盘口（REST 兜底）→ 套利策略 → 风控 → 执行 → 结算/持久化

公开行情走 wss://ws-subscriptions-clob.polymarket.com/ws/market。
实盘路径另接官方用户通道 /ws/user 读取本账户成交；DRY_RUN 下不连接用户通道。
"""
from __future__ import annotations

import asyncio
import copy
import functools
import contextvars
import logging
import signal
import sys
import time
import json
import math
import traceback
from pathlib import Path

from polymarket_arb_paper.markets import discover_current_and_next, refresh_resolution_for_key
from polymarket_arb_paper.books import book_is_stale
from polymarket_arb_paper.simulator import marks_from_books
from polymarket_arb_paper.ws_feed import MarketFeed

from config import cfg
from gamma_check import apply_geoblock_result, check_geoblock
from execution import (
    build_executor, extract_order_id, interpret_execution,
    is_definite_zero_fill_reason,
    is_definite_client_reject, is_execution_unknown, is_network_result_unknown,
    official_amounts_usable, order_intent_from_jsonable, order_intent_to_jsonable,
    resolve_fill_amounts, should_book_official_fill, fetch_complete_open_orders,
)
from risk import RiskManager, RiskBreach
from arb_strategy import ArbStrategy
from market_store import BookStore, rest_action, tokens_for_markets
from user_ws import LiveFillTracker, adopt_open_entry_orders, build_user_feed
from state_io import AsyncStateFlusher, STATE_FLUSH_SEC, install_async_print, uninstall_async_print
from instance_lock import acquire_instance_lock
from order_guard import RejectGuard, prepare_order
from run_paths import (
    AmbiguousLiveStateError, FileAppendStream, TeeStream, program_dir, state_paths,
)

SETTLE_GRACE_SEC = 120     # 窗口结束后再等一会儿，等官方 outcomePrices 变成 1/0
BOOK_STALE_SEC = 30        # 盘口时间戳过旧则跳过（防脏数据成交）
MARKET_REFRESH_SEC = 15.0  # 与纸面一致，提前订阅下一窗口
EVAL_DEBOUNCE_SEC = 0.05
LOOP_SLEEP_SEC = 0.2
# Canonical reason so a later successful snapshot can lift only this
# first-leg fail_closed latch and this second-leg block, not other causes.
OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK = "未完成订单快照不可用"
# Incomplete official position pages. A later complete sizes dict, including
# empty {}, lifts only this reason and its matching second-leg block.
INCOMPLETE_POSITION_SNAPSHOT_REASON = "持仓列表无法完整分页或快照不可用，停止开第一腿"


def stale_side(up, down, now_ts: int, stale_sec: float = BOOK_STALE_SEC) -> str | None:
    """Return 'Up'/'Down' if that book is stale, or 'both' if neither has a usable time."""
    up_stale = book_is_stale(up, now_ts, stale_sec)
    down_stale = book_is_stale(down, now_ts, stale_sec)
    if up_stale and down_stale:
        return "both"
    if up_stale:
        return "Up"
    if down_stale:
        return "Down"
    return None



def apply_exchange_snapshot(strategy, sizes, cash=None, *, official_costs=None,
                            now_ts=None, resolutions=None, token_prices=None,
                            token_values=None, in_flight_keys=None, markets=None) -> list[str]:
    """Apply a complete official position snapshot, or fail closed if it is missing.

    `sizes is None` means the position list could not be confirmed complete
    (incomplete pagination or a fetch error). That is not a successful empty
    book: fail closed and block new second legs, and do not reconcile against
    a partial page. An empty dict is a complete snapshot of zero positions.
    """
    if sizes is None:
        reason = INCOMPLETE_POSITION_SNAPSHOT_REASON
        strategy.fail_closed(reason)
        block = getattr(strategy, "block_new_second_legs", None)
        if callable(block):
            block(reason)
        return [f"[对账] {reason}"]
    # A complete dict, including empty {}, demonstrates the position list
    # is intact. Lift only this reason; other fail_closed causes stay.
    clear = getattr(strategy, "clear_fail_closed", None)
    if callable(clear):
        clear(INCOMPLETE_POSITION_SNAPSHOT_REASON)
    clear_block = getattr(strategy, "clear_second_leg_block", None)
    if callable(clear_block):
        clear_block(INCOMPLETE_POSITION_SNAPSHOT_REASON)
    return strategy.reconcile_with_exchange(
        sizes, cash, now_ts=now_ts, resolutions=resolutions,
        official_costs=official_costs, token_prices=token_prices,
        token_values=token_values, in_flight_keys=in_flight_keys,
        markets=markets,
    )


# Per-task depth of _eval_lock ownership. Used so an offloaded network call
# only releases the eval lock when the current task actually holds it.
_EVAL_LOCK_DEPTH: contextvars.ContextVar[int] = contextvars.ContextVar(
    "eval_lock_depth", default=0
)


class Runtime:
    @property
    def _unconfirmed_fills(self) -> list[dict]:
        strat = getattr(self, "strategy", None)
        store = getattr(strat, "_unconfirmed_fills_state", None)
        if store is None:
            store = self.__dict__.setdefault("_unconfirmed_fills_local", [])
        return store

    @_unconfirmed_fills.setter
    def _unconfirmed_fills(self, value) -> None:
        value = list(value or [])
        strat = getattr(self, "strategy", None)
        if strat is not None and hasattr(strat, "_unconfirmed_fills_state"):
            strat._unconfirmed_fills_state = value
        else:
            self.__dict__["_unconfirmed_fills_local"] = value

    def __init__(self, run_root=None):
        # Path policy is in run_paths.state_paths, anchored at the program
        # directory (or an explicit run_root), not cwd. Live keeps using the
        # root ledger when that is the only live book; dry-run uses
        # data/dry_run/. If root and data/live/ both look like live state,
        # state_paths refuses to start. Do not create a new empty data/live
        # book over an existing root state, and do not migrate either book.
        self.paths = state_paths(
            cfg.dry_run,
            run_root if run_root is not None else program_dir(),
        )
        if self.paths.data_dir != self.paths.root:
            self.paths.data_dir.mkdir(parents=True, exist_ok=True)
        # Route print() off the event loop so per-fill logs do not stall WS reads.
        # Also tee into the mode-specific bot.log.
        install_async_print(stream=TeeStream(sys.stdout, FileAppendStream(self.paths.bot_log)))
        self.executor = build_executor(cfg, log_path=str(self.paths.orders))
        self.risk = RiskManager(cfg, state_path=str(self.paths.risk_state))
        self.strategy = ArbStrategy.load(cfg, path=str(self.paths.arb_state))
        self.strategy.bind_risk(self.risk)
        # Chain merge/redeem lifecycle records are persisted synchronously.
        self.strategy._persist_hook = self._persist_state_durably
        self.strategy._pre_serialize_hook = self._sync_unconfirmed_tracker_snapshot
        if not cfg.dry_run:
            bind = getattr(self.strategy, "bind_position_ops", None)
            if callable(bind):
                bind(self.executor)
        self.strategy.ensure_loss_anchor()
        self.risk.reconcile(self.strategy)
        self.risk.defer_saves = True
        self.persister = AsyncStateFlusher(
            self.strategy,
            self.risk,
            arb_path=self.paths.arb_state,
            order_path=self.paths.orders,
            throttle_sec=STATE_FLUSH_SEC,
        )
        self.reject_guard = RejectGuard()
        sink = getattr(self.executor, "set_record_sink", None)
        if callable(sink):
            sink(self.persister.enqueue_order_line)
            log_path = getattr(self.executor, "log_path", None)
            if log_path is not None:
                self.persister.order_path = Path(log_path)
        self.store = BookStore()
        # Dry-run FAK fills walk the observed book of the ordered token.
        # Live executor is never bound.
        if cfg.dry_run:
            bind_books = getattr(self.executor, "bind_book_source", None)
            if callable(bind_books):
                bind_books(self.store)
            latency = self._dry_run_latency_sec()
            if latency > 0:
                print(f"[空跑] 下单延迟已启用：模拟成交前等待 {latency} 秒，再读盘口")
            else:
                print("[空跑] 下单延迟未启用（DRY_RUN_ORDER_LATENCY_SEC 未设置），按决定下单时的观察盘口模拟成交")
        self.feed = MarketFeed(self._on_market_ws)
        self.fills = LiveFillTracker()
        self.user_feed = build_user_feed(cfg, self.executor, self._on_user_ws)
        if self.user_feed is not None:
            self.user_feed.set_on_reconnect(self._on_user_reconnect)
        self.markets = {}
        self.settled_keys = self.strategy.settled_keys
        self.consecutive_errors = 0
        self.stale_warned: dict[str, int] = {}
        self.stop = asyncio.Event()
        self._eval_scheduled = False
        self._pending_trigger = "init"
        self._eval_lock = asyncio.Lock()
        self._open_orders_snapshot_lock = asyncio.Lock()
        self._last_ws_log = 0.0
        self._ws_was_connected = False
        # Fills whose official USDC amount is not yet known. Do not book quote+fee.
        # Stored on the strategy (strategy._unconfirmed_fills_state) so they are
        # written to arb_state.json and restored after a restart.
        self._unconfirmed_fills = self._restore_unconfirmed_fills()
        self._coalesce_unconfirmed_fills()
        self._restore_unknown_submissions_from_strategy()
        # Startup book pulls must not evaluate, complete or unwind pending, or
        # send a new first or second leg until a complete open-order snapshot
        # and the first official reconcile have finished. A failed snapshot
        # keeps evaluate blocked until a later snapshot succeeds; a sizes=None
        # reconcile still counts as the first reconcile having finished.
        # A failed snapshot also fail-closes new first legs with the canonical
        # snapshot-unavailable reason; a later complete snapshot lifts only
        # that reason, and only after reconcile has also finished. That path
        # does not blanket-clear other fail_closed reasons. Some recoverable
        # inventory reasons have their own clear conditions when that
        # specific problem is gone. Until this process has had its first
        # successful snapshot, leftover entry orders are canceled as startup
        # recovery, including on the first user-channel connect. Snapshot
        # calls are serialized; a stale in-flight failure cannot overwrite a
        # newer success.
        self._evaluate_ready = False
        self._open_orders_snapshot_ok = False
        self._open_orders_snapshot_ever_ok = False
        self._open_orders_snapshot_seq = 0
        self._open_orders_snapshot_applied_seq = 0
        self._reconcile_finished = False
        self._last_open_orders_snapshot_try = 0.0

    def _on_market_ws(self, msg: dict) -> None:
        touched = self.store.apply_ws_message(msg)
        if touched:
            self._spawn_bg(self.request_eval("ws"))

    def _on_user_ws(self, msg: dict) -> None:
        self._spawn_bg(self._apply_user_fills(msg))

    async def _apply_user_fills(self, msg: dict) -> None:
        await self._eval_lock.acquire()
        depth_token = _EVAL_LOCK_DEPTH.set(_EVAL_LOCK_DEPTH.get() + 1)
        try:
            deltas = self.fills.apply_message(msg)
            prefetched = await self._prefetch_delta_amounts(deltas)
            self._book_user_deltas(deltas, prefetched=prefetched, retry_unconfirmed=False)
            await self._retry_unconfirmed_fills_async()
        finally:
            if _EVAL_LOCK_DEPTH.get() > 0:
                _EVAL_LOCK_DEPTH.reset(depth_token)
                if self._eval_lock.locked():
                    self._eval_lock.release()
        await self._flush_persister(force=False)

    def _delta_needs_lookup(self, delta) -> bool:
        if not (delta.incremental_size > 0 and delta.intent is not None):
            return False
        return not official_amounts_usable(
            delta.intent,
            getattr(delta, "making_amount", None),
            getattr(delta, "taking_amount", None),
        )

    def _lookup_delta_amounts_pure(self, delta):
        """Network-only official amount lookup for a user-channel delta.

        Does not mutate the tracker; the increment conversion uses the
        tracker's booked amounts as read at call time.
        """
        intent = delta.intent
        making = getattr(delta, "making_amount", None)
        taking = getattr(delta, "taking_amount", None)
        tracked = self.fills.orders.get(getattr(delta, "order_id", ""), None)
        booked_making = getattr(tracked, "booked_making", None) if tracked is not None else None
        booked_taking = getattr(tracked, "booked_taking", None) if tracked is not None else None
        return resolve_fill_amounts(
            intent, making, taking,
            lookup=self._lookup_official_fill_amounts,
            order_id=getattr(delta, "order_id", None),
            booked_making=booked_making,
            booked_taking=booked_taking,
        )

    async def _prefetch_delta_amounts(self, deltas) -> dict | None:
        if not self._offload_enabled():
            return None
        out: dict[int, tuple] = {}
        for delta in deltas or []:
            if self._delta_needs_lookup(delta):
                out[id(delta)] = await self._offload(self._lookup_delta_amounts_pure, delta)
        return out

    def _lookup_official_fill_amounts(self, order_id, intent):
        fetcher = getattr(self.executor, "fetch_official_fill_amounts", None)
        if not callable(fetcher) or not order_id:
            return None
        try:
            return fetcher(order_id, intent)
        except Exception as e:  # noqa: BLE001
            print(f"[用户通道] 查询官方成交金额失败，暂不按报价入账: {e}")
            return None

    def _resolved_delta_amounts(self, delta):
        intent = delta.intent
        making = getattr(delta, "making_amount", None)
        taking = getattr(delta, "taking_amount", None)
        if official_amounts_usable(intent, making, taking):
            return making, taking
        tracked = self.fills.orders.get(getattr(delta, "order_id", ""), None)
        booked_making = getattr(tracked, "booked_making", None) if tracked is not None else None
        booked_taking = getattr(tracked, "booked_taking", None) if tracked is not None else None
        making, taking = resolve_fill_amounts(
            intent, making, taking,
            lookup=self._lookup_official_fill_amounts,
            order_id=getattr(delta, "order_id", None),
            booked_making=booked_making,
            booked_taking=booked_taking,
        )
        # Do not advance booked amounts here: the increment is not booked yet.
        # _book_user_deltas adds it only after strategy.on_filled() succeeds.
        return making, taking

    def _note_delta_booked_amounts(self, delta, making, taking, tracked=None) -> None:
        intent = delta.intent
        if tracked is None:
            tracked = self.fills.orders.get(getattr(delta, "order_id", ""), None)
        # Only record amounts actually used to debit this increment. Adding a
        # lookup's cumulative making on top of an already-booked increment
        # would make a later partial fill under-debit.
        if tracked is not None and official_amounts_usable(intent, making, taking):
            if making is not None:
                prev = tracked.booked_making or 0.0
                try:
                    tracked.booked_making = prev + float(making)
                except (TypeError, ValueError):
                    pass
            if taking is not None:
                prev = tracked.booked_taking or 0.0
                try:
                    tracked.booked_taking = prev + float(taking)
                except (TypeError, ValueError):
                    pass
        return making, taking

    _RESTORED_TRACKER_SIZE_FIELDS = ("booked_size", "ledger_booked_size")
    _RESTORED_TRACKER_AMOUNT_FIELDS = (
        "booked_making", "booked_taking", "observed_making", "observed_taking",
    )

    def _invalid_unconfirmed_record_reason(self, item: dict) -> str:
        """Reason when a persisted unconfirmed record carries an invalid quantity.

        filled_size must be a finite number > 0. cumulative_target, when present,
        must be a finite number > 0. Missing filled_size is invalid too.
        """
        if not isinstance(item, dict):
            return "record is not a dict"
        size = self._finite_non_negative(item.get("filled_size"))
        if size is None:
            return f"filled_size={item.get('filled_size')!r} invalid"
        if size <= 0:
            return f"filled_size={item.get('filled_size')!r} not positive"
        if item.get("cumulative_target") is not None:
            cum = self._finite_non_negative(item.get("cumulative_target"))
            if cum is None:
                return f"cumulative_target={item.get('cumulative_target')!r} invalid"
            if cum <= 0:
                return f"cumulative_target={item.get('cumulative_target')!r} not positive"
        return ""

    def _invalid_tracker_snapshot_reason(self, tr) -> str:
        if not isinstance(tr, dict):
            return ""
        for fld in self._RESTORED_TRACKER_SIZE_FIELDS + self._RESTORED_TRACKER_AMOUNT_FIELDS:
            if fld not in tr or tr.get(fld) is None:
                continue
            if self._finite_non_negative(tr.get(fld)) is None:
                return f"tracker.{fld}={tr.get(fld)!r} invalid"
        return ""

    def _mark_unconfirmed_needs_recovery(self, item: dict, reason: str, where: str) -> None:
        item["needs_recovery"] = True
        item["needs_recovery_reason"] = reason
        if not item.get("_invalid_persist_warned"):
            item["_invalid_persist_warned"] = True
            key = (item.get("info") or {}).get("market_key") if isinstance(item.get("info"), dict) else ""
            print(
                f"[恢复] 待确认成交记录含非法持久化数值（{reason}，{where}），"
                f"不转换为 0、不删除、不入账，保留记录与市场锁，"
                f"需人工核对或等待有效官方订单详情恢复"
                + (f"（{key}）" if key else "")
            )

    def _restore_unconfirmed_fills(self) -> list[dict]:
        """Rebuild in-memory unconfirmed fills (with OrderIntent) from arb_state.json.

        Invalid persisted quantities or tracker numbers never raise, are never
        converted to zero and never re-enter tracker memory; the record is kept,
        marked needs_recovery and the market stays locked.
        """
        from dataclasses import fields as _dc_fields
        from execution import OrderIntent, Side

        saved = list(getattr(self.strategy, "_unconfirmed_fills_state", []) or [])
        restored: list[dict] = []
        names = {f.name for f in _dc_fields(OrderIntent)}
        for raw in saved:
            if not isinstance(raw, dict):
                continue
            item = dict(raw)
            intent_data = item.get("intent")
            if isinstance(intent_data, dict):
                kwargs = {k: v for k, v in intent_data.items() if k in names}
                side = kwargs.get("side", "BUY")
                if not isinstance(side, Side):
                    try:
                        kwargs["side"] = Side(str(side).upper())
                    except ValueError:
                        kwargs["side"] = Side.BUY
                try:
                    item["intent"] = OrderIntent(**kwargs)
                except TypeError:
                    item["intent"] = None
            info = item.get("info")
            item["info"] = dict(info) if isinstance(info, dict) else {}
            order_id = item.get("order_id")
            bad_record = self._invalid_unconfirmed_record_reason(item)
            tr = item.get("tracker") if isinstance(item.get("tracker"), dict) else {}
            bad_tracker = self._invalid_tracker_snapshot_reason(tr)
            if bad_record or bad_tracker:
                self._mark_unconfirmed_needs_recovery(
                    item, "; ".join(x for x in (bad_record, bad_tracker) if x), "重启恢复",
                )
            if order_id:
                tracked = self.fills.orders.get(str(order_id))
                if tracked is None and item.get("intent") is not None:
                    # Only finite non-negative persisted numbers enter memory.
                    bs = self._finite_non_negative(tr.get("booked_size")) or 0.0
                    lb = self._finite_non_negative(tr.get("ledger_booked_size")) or 0.0
                    bm = self._finite_non_negative(tr.get("booked_making")) if tr.get("booked_making") is not None else None
                    bt = self._finite_non_negative(tr.get("booked_taking")) if tr.get("booked_taking") is not None else None
                    if bad_tracker:
                        # Do not trust any restored counter from a corrupt snapshot.
                        bs, lb, bm, bt = 0.0, 0.0, None, None
                    self.fills.register(
                        str(order_id), item["intent"], item["info"],
                        booked_size=bs,
                        booked_making=bm,
                        booked_taking=bt,
                        ledger_booked_size=lb,
                    )
                tracked_obs = self.fills.orders.get(str(order_id))
                if tracked_obs is not None and not bad_tracker:
                    for fld in ("observed_making", "observed_taking"):
                        if tr.get(fld) is not None and getattr(tracked_obs, fld, None) is None:
                            val = self._finite_non_negative(tr.get(fld))
                            if val is not None:
                                setattr(tracked_obs, fld, val)
                if item.get("order_done") and order_id and not (bad_record or bad_tracker):
                    tracked_done = self.fills.orders.get(str(order_id))
                    if tracked_done is not None:
                        tracked_done.final_done = True
            restored.append(item)
        if restored:
            print(f"[恢复] 重启恢复未确认成交 {len(restored)} 笔，继续等待官方成交金额")
        return restored

    def _sync_unconfirmed_tracker_snapshot(self) -> None:
        """Attach tracker counters to unconfirmed items before they are persisted."""
        for item in self._unconfirmed_fills:
            order_id = item.get("order_id")
            if not order_id:
                continue
            tracked = self.fills.orders.get(str(order_id))
            if tracked is None:
                continue
            item["tracker"] = {
                "booked_size": float(getattr(tracked, "booked_size", 0.0) or 0.0),
                "ledger_booked_size": float(getattr(tracked, "ledger_booked_size", 0.0) or 0.0),
                "booked_making": getattr(tracked, "booked_making", None),
                "booked_taking": getattr(tracked, "booked_taking", None),
                "observed_making": getattr(tracked, "observed_making", None),
                "observed_taking": getattr(tracked, "observed_taking", None),
            }

    def _unconfirmed_market_keys(self) -> set[str]:
        keys: set[str] = set()
        for item in self._unconfirmed_fills:
            key = (item.get("info") or {}).get("market_key")
            if key:
                keys.add(str(key))
        return keys

    def _reservation_id_for(self, item: dict) -> str:
        info = item.get("info") or {}
        oid = str(item.get("order_id") or "")
        if oid:
            return oid
        kind = info.get("kind") or "fill"
        key = info.get("market_key") or "unknown"
        return f"no-oid:{key}:{kind}:{id(item)}"

    @staticmethod
    def _finite_non_negative(value) -> float | None:
        """float(value) when it is a finite number >= 0, else None."""
        if value is None or isinstance(value, bool):
            return None
        try:
            number = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(number) or number < 0:
            return None
        return number

    def _conservative_fill_reserve(self, info, intent, filled_size):
        """Known or conservative USDC outlay to lock until official booking.

        Sells/unwinds do not spend cash, so they reserve nothing. For buys,
        lock filled_size * limit price + a scaled fee from the order info.
        This is a reservation only; ledger.cash is not reduced until the
        official making amount is booked.
        """
        if intent is None:
            return None
        side = str(getattr(getattr(intent, "side", None), "value", getattr(intent, "side", "")) or "").upper()
        kind = str((info or {}).get("kind") or getattr(intent, "kind", "") or "")
        if side == "SELL" or kind == "unwind":
            return None
        from polymarket_arb_paper.fees import d
        # Last defense: NaN / Inf / negative / unparseable never reach Decimal.
        if self._finite_non_negative(filled_size) is None:
            return None
        try:
            shares = d(filled_size)
        except (TypeError, ValueError, Exception):
            return None
        if not shares.is_finite() or shares <= 0:
            return None
        try:
            raw_px = getattr(intent, "price", None) or (info or {}).get("price") or 0
            px = d(raw_px)
        except (TypeError, ValueError, Exception):
            return None
        try:
            fee = d((info or {}).get("fee") or 0)
        except (TypeError, ValueError, Exception):
            fee = d("0")
        try:
            intended = d((info or {}).get("shares") or getattr(intent, "size", 0) or 0)
        except (TypeError, ValueError, Exception):
            intended = d("0")
        if intended > 0 and shares != intended:
            fee = fee * shares / intended
        amount = shares * px + fee
        if amount <= 0:
            return None
        # A FAK buy is submitted as a USDC amount (size x amount basis, floored
        # to cents), so the order can never spend more than that amount. The
        # official making amount already includes any taker fee (the ledger books
        # making with fee 0), so the submitted amount is the cap; no fee is added
        # on top. When the submitted amount cannot be computed reliably, keep the
        # conservative reserve unchanged.
        submitted = self._fak_buy_submitted_amount(intent, info)
        if submitted is not None and submitted > 0 and amount > submitted:
            amount = submitted
        return amount

    def _fak_buy_submitted_amount(self, intent, info=None):
        """USDC amount a live FAK buy submitted (size x basis, floored to cents).

        Mirrors LiveExecutor._place_fak via dry_run_fak_buy_amount. Returns None
        when the intent is not a FAK buy or the amount cannot be computed.
        """
        if intent is None or not bool(getattr(intent, "fak", False)):
            return None
        side = str(getattr(getattr(intent, "side", None), "value", getattr(intent, "side", "")) or "").upper()
        kind = str((info or {}).get("kind") or getattr(intent, "kind", "") or "")
        if side == "SELL" or kind == "unwind":
            return None
        try:
            from execution import dry_run_fak_buy_amount
            amount, _cap = dry_run_fak_buy_amount(intent)
        except Exception:
            return None
        try:
            if not amount.is_finite() or amount <= 0:
                return None
        except Exception:
            return None
        return amount

    def _release_fill_reservation(self, item_or_order_id) -> None:
        release = getattr(self.strategy, "release_cash_reservation", None)
        if not callable(release):
            return
        if isinstance(item_or_order_id, dict):
            rid = item_or_order_id.get("reservation_id") or item_or_order_id.get("order_id")
        else:
            rid = item_or_order_id
        if rid:
            release(str(rid))

    @staticmethod
    def _as_float(value, default: float = 0.0) -> float:
        try:
            return float(value)
        except (TypeError, ValueError):
            return default

    def _find_unconfirmed_for_order(self, order_id) -> dict | None:
        oid = str(order_id or "")
        if not oid:
            return None
        for item in self._unconfirmed_fills:
            if str(item.get("order_id") or "") == oid:
                return item
        return None

    def _reserve_unconfirmed_target(self, item: dict) -> None:
        """Reserve cash for the shares of this order still waiting to be booked."""
        info = item.get("info") or {}
        intent = item.get("intent")
        order_id = item.get("order_id")
        target = self._as_float(item.get("filled_size"))
        if self._finite_non_negative(target) is None:
            # Invalid stored target: reserve nothing new, never raise.
            return
        already = self._as_float(self.fills.ledger_booked(order_id)) if order_id else 0.0
        if self._finite_non_negative(already) is None:
            already = 0.0
        outstanding = target - already if already > 0 else target
        reserve_id = str(item.get("reservation_id") or "") or self._reservation_id_for(item)
        item["reservation_id"] = reserve_id
        if outstanding <= 1e-12:
            return
        reserved = self._conservative_fill_reserve(info, intent, outstanding)
        if reserved is not None:
            self.strategy.reserve_cash(reserve_id, reserved)

    def _defer_unconfirmed_fill(self, info, intent, filled_size, order_id=None, *,
                                cumulative_size=None, size_is_cumulative: bool = True,
                                order_done: bool = False, done_source: str = "",
                                place_resp=None) -> None:
        """Do not book a quote+fee cost. Keep the market locked until official making arrives.

        One aggregate record per order_id. By default filled_size is treated as
        the cumulative matched size (direct submit size_matched, or a caller
        that omitted the flag). Only an explicit size_is_cumulative=False
        without cumulative_size is treated as a segment increment and added
        to the stored target. Ambiguous reports never blindly add on top of
        an existing target.
        """
        # Last defense: an invalid size (unparseable / negative / NaN / Inf) is
        # never stored as an unconfirmed target and never reaches the cash
        # reservation Decimal math. The market stays locked via the tracked
        # order / unknown submission.
        if filled_size is not None and self._finite_non_negative(filled_size) is None:
            print(
                f"[执行] 待确认成交数量非法（{filled_size!r}），不记录、不预留，保持锁定"
            )
            return
        if cumulative_size is not None and self._finite_non_negative(cumulative_size) is None:
            print(
                f"[执行] 待确认累计成交数量非法（{cumulative_size!r}），不记录、不预留，保持锁定"
            )
            return
        size = self._as_float(filled_size)
        cum = None
        if cumulative_size is not None:
            cum = self._as_float(cumulative_size, None)
        if cum is None and size_is_cumulative:
            cum = size
        oid = str(order_id or "")
        existing = self._find_unconfirmed_for_order(oid) if oid else None
        if existing is not None and (
            existing.get("needs_recovery") or self._invalid_unconfirmed_record_reason(existing)
        ):
            # Never overwrite an invalid persisted record's quantity.
            self._mark_unconfirmed_needs_recovery(
                existing,
                self._invalid_unconfirmed_record_reason(existing)
                or str(existing.get("needs_recovery_reason") or "invalid persisted record"),
                "合并新报告",
            )
            return
        if order_done and oid:
            self._note_order_final_done(oid, done_source or "defer")
        if existing is not None:
            if order_done and not existing.get("order_done"):
                existing["order_done"] = True
                existing["order_done_source"] = done_source or "defer"
            if not oid and place_resp is not None:
                self._remember_checked_place_amounts(
                    existing, place_resp, existing.get("intent") or intent,
                    existing.get("filled_size"),
                )
            if not existing.get("order_done") and oid:
                tracked_prev = self.fills.orders.get(oid)
                if tracked_prev is not None and getattr(tracked_prev, "final_done", False):
                    existing["order_done"] = True
                    existing["order_done_source"] = "final_done_before_defer"
            prev_target = self._as_float(existing.get("filled_size"))
            if cum is not None:
                # Cumulative report: a replay or a later larger total, never an add.
                new_target = max(prev_target, cum)
            elif size_is_cumulative:
                # Default / explicit cumulative without a separate cum field.
                new_target = max(prev_target, size)
            else:
                # Explicit segment increment only.
                new_target = prev_target + size
            existing["filled_size"] = new_target
            existing["cumulative_target"] = new_target
            if existing.get("intent") is None and intent is not None:
                existing["intent"] = intent
            if not existing.get("info") and info:
                existing["info"] = info
            key = (existing.get("info") or {}).get("market_key") or ""
            if (existing.get("info") or {}).get("kind") == "first_leg" and key:
                self.strategy.note_first_leg_submitted(key)
            self._reserve_unconfirmed_target(existing)
            tracked = self.fills.orders.get(oid)
            if tracked is not None:
                tracked.terminal = False
            print(
                f"[执行] 官方成交金额未确认，同一订单合并为累计 {new_target} 份，继续等待官方成交金额"
                f"（{(existing.get('info') or {}).get('kind') or 'fill'}）"
            )
            return

        target = cum if cum is not None else size
        item = {
            "info": info,
            "intent": intent,
            "filled_size": target,
            "order_id": order_id,
        }
        if oid:
            item["cumulative_target"] = target
        if order_done:
            item["order_done"] = True
            item["order_done_source"] = done_source or "defer"
        elif oid:
            tracked_prev = self.fills.orders.get(oid)
            if tracked_prev is not None and getattr(tracked_prev, "final_done", False):
                item["order_done"] = True
                item["order_done_source"] = "final_done_before_defer"
        self._unconfirmed_fills.append(item)
        key = (info or {}).get("market_key") or ""
        if (info or {}).get("kind") == "first_leg" and key:
            self.strategy.note_first_leg_submitted(key)
        reserve_id = str(order_id or "") or self._reservation_id_for(item)
        item["reservation_id"] = reserve_id
        if not oid and place_resp is not None:
            # No order id: keep the checked matched amounts so a later retry
            # can book from them without looking the order up by id.
            self._remember_checked_place_amounts(item, place_resp, intent, target)
        self._reserve_unconfirmed_target(item)
        if order_id:
            tracked = self.fills.orders.get(str(order_id))
            if tracked is None:
                self.fills.register(str(order_id), intent, info, booked_size=0.0)
                replay = getattr(self.fills, "replay_buffered_order_events", None)
                if callable(replay):
                    early = replay(order_id)
                    if early:
                        self._book_user_deltas(early)
            else:
                # Allow a later official making lookup / user-channel update.
                tracked.terminal = False
        print(
            f"[执行] 官方成交金额未确认，暂不按报价入账，等待再次查询或用户通道确认"
            f"（{ (info or {}).get('kind') or 'fill'}）"
        )
        if not order_id:
            self.strategy.fail_closed(
                "成交已发生但没有订单号也没有官方金额，无法确认成本，停止开第一腿"
            )

    def _coalesce_unconfirmed_fills(self) -> None:
        """Merge legacy per-segment records of one order into one aggregate record.

        Records written by this version carry cumulative_target. Older records
        (restored from an earlier arb_state.json) stored one segment each, so
        untagged records of the same order are summed.
        """
        items = list(self._unconfirmed_fills)
        out: list[dict] = []
        by_oid: dict[str, dict] = {}
        changed = False
        for item in items:
            oid = str(item.get("order_id") or "")
            if not oid:
                out.append(item)
                continue
            if self._invalid_unconfirmed_record_reason(item):
                # Invalid persisted quantity: keep the record untouched (never
                # convert to zero / merge); retry will keep it locked.
                self._mark_unconfirmed_needs_recovery(
                    item, self._invalid_unconfirmed_record_reason(item), "合并",
                )
                out.append(item)
                continue
            size = self._as_float(item.get("filled_size"))
            tagged = item.get("cumulative_target") is not None
            prev = by_oid.get(oid)
            if prev is None:
                if not tagged:
                    item["cumulative_target"] = size
                    item["_legacy_sum"] = True
                by_oid[oid] = item
                out.append(item)
                continue
            changed = True
            prev_target = self._as_float(prev.get("filled_size"))
            if tagged or not prev.get("_legacy_sum"):
                new_target = max(prev_target, size)
            else:
                new_target = prev_target + size
            prev["filled_size"] = new_target
            prev["cumulative_target"] = new_target
            if item.get("order_done") and not prev.get("order_done"):
                prev["order_done"] = True
                prev["order_done_source"] = item.get("order_done_source") or "merged"
        for item in out:
            item.pop("_legacy_sum", None)
        if changed:
            self._unconfirmed_fills = out
            for item in out:
                if item.get("order_id"):
                    self._reserve_unconfirmed_target(item)

    def _note_order_final_done(self, order_id, source: str = "") -> None:
        """Record independent evidence that an order has finally finished.

        FAK may legitimately finish with a partial fill (filled < intent.size),
        so "done" cannot be inferred from booked_size >= intended. Evidence:
        FAK place response, official detail terminal status, user-channel
        terminal event.
        """
        oid = str(order_id or "")
        if not oid:
            return
        tracked = self.fills.orders.get(oid)
        if tracked is not None:
            tracked.final_done = True
        for item in self._unconfirmed_fills:
            if str(item.get("order_id") or "") == oid and not item.get("order_done"):
                item["order_done"] = True
                item["order_done_source"] = source or "final"

    def _order_final_done(self, order_id, item: dict | None = None) -> bool:
        oid = str(order_id or "")
        if item is not None and item.get("order_done"):
            return True
        if not oid:
            return False
        tracked = self.fills.orders.get(oid)
        if tracked is not None and getattr(tracked, "final_done", False):
            return True
        for other in self._unconfirmed_fills:
            if str(other.get("order_id") or "") == oid and other.get("order_done"):
                return True
        return False

    def _cleanup_after_final_done(self, order_id) -> None:
        oid = str(order_id or "")
        tracked = self.fills.orders.get(oid) if oid else None
        if tracked is None or not tracked.terminal:
            return
        mkey = str((getattr(tracked, "info", None) or {}).get("market_key") or "")
        if not mkey:
            return
        if any(str(x.get("order_id") or "") == oid for x in (self._unconfirmed_fills or [])):
            return
        self._release_resolved_market_locks(mkey, ignore_order_id=oid)

    def _apply_final_done_terminal(self, order_id, item: dict | None = None) -> None:
        """Terminalise a finally-done order once the ledger reached its target."""
        oid = str(order_id or "")
        if not oid or not self._order_final_done(oid, item):
            return
        if any(str(x.get("order_id") or "") == oid for x in self._unconfirmed_fills):
            return
        tracked = self.fills.orders.get(oid)
        if tracked is None:
            return
        booked = self._as_float(getattr(tracked, "ledger_booked_size", 0.0))
        if booked <= 1e-12:
            return
        tracked.final_done = True
        if not tracked.terminal:
            tracked.terminal = True

    def _prepared_fill_info(self, info, intent, order_id=None) -> dict | None:
        """Return info completed for strategy.on_filled, or None if not provable."""
        base = dict(info) if isinstance(info, dict) else {}
        oid = str(order_id or "")
        if oid:
            tracked = self.fills.orders.get(oid)
            tinfo = getattr(tracked, "info", None) if tracked is not None else None
            if isinstance(tinfo, dict):
                for k, v in tinfo.items():
                    if base.get(k) in (None, "") and v not in (None, ""):
                        base[k] = v
        mkey = str(base.get("market_key") or "")
        try:
            return self._enrich_unknown_fill_info(base, intent, mkey)
        except Exception:
            return None

    def _store_prepared_fill_info(self, enriched: dict, order_id=None, item: dict | None = None) -> None:
        oid = str(order_id or "")
        if oid:
            tracked = self.fills.orders.get(oid)
            if tracked is not None:
                tracked.info = {**(tracked.info or {}), **enriched}
        if item is not None:
            item["info"] = dict(enriched)
        if oid:
            for other in self._unconfirmed_fills:
                if str(other.get("order_id") or "") == oid:
                    other["info"] = {**(other.get("info") or {}), **enriched}

    def _drop_unconfirmed_for_order(self, order_id) -> None:
        """Drop this order's unconfirmed record once the ledger caught up to its target.

        If the ledger booked less than the aggregate cumulative target, keep
        the record (market stays locked) and reserve only the remainder.
        """
        oid = str(order_id or "")
        if not oid:
            return
        remain = []
        booked = self._as_float(self.fills.ledger_booked(oid))
        for item in self._unconfirmed_fills:
            if str(item.get("order_id") or "") == oid:
                if item.get("needs_recovery") or self._invalid_unconfirmed_record_reason(item):
                    # Invalid persisted record: never dropped by booking of
                    # another delta; keep it (and the market lock).
                    remain.append(item)
                    continue
                target = self._as_float(item.get("filled_size"))
                if target > 0 and booked + 1e-9 < target:
                    self._release_fill_reservation(item)
                    self._reserve_unconfirmed_target(item)
                    remain.append(item)
                    continue
                self._release_fill_reservation(item)
            else:
                remain.append(item)
        self._unconfirmed_fills = remain

    def _mark_fill_booked(self, order_id, filled_size, making=None, taking=None) -> None:
        """Update the fill tracker after a successful on_filled booking."""
        if not order_id:
            return
        self.fills.mark_ledger_booked(
            order_id, filled_size,
            making_amount=making, taking_amount=taking,
        )
        self._drop_unconfirmed_for_order(order_id)
        self._apply_final_done_terminal(order_id)
        # Amounts may arrive after the order was already terminalised; once
        # unconfirmed is gone, re-run unified lock cleanup so submitting does
        # not stick forever.
        tracked = self.fills.orders.get(str(order_id))
        info = (getattr(tracked, "info", None) or {}) if tracked is not None else {}
        mkey = str(info.get("market_key") or "")
        if mkey and tracked is not None and tracked.terminal:
            still = any(
                str(item.get("order_id") or "") == str(order_id)
                for item in (self._unconfirmed_fills or [])
            )
            if not still:
                self._release_resolved_market_locks(mkey, ignore_order_id=str(order_id))


    def _commit_tracker_after_on_filled(
        self, order_id, filled_size, making=None, taking=None, *,
        amount_mode: str = "increment", done_item: dict | None = None,
        force_final_done: bool = False,
    ) -> None:
        """Memory-only tracker commit right after on_filled succeeds.

        Must run before any risk / file I/O. amount_mode:
          - "increment": add making/taking to booked_* then mark (unconfirmed / user)
          - "cumulative": pass making/taking straight to mark_ledger_booked (place)
        """
        if force_final_done and order_id:
            self._note_order_final_done(order_id, "post_booking_commit")
        if amount_mode == "increment":
            self._add_booked_amount_increments(order_id, making, taking)
        if done_item is not None and order_id:
            # Drop this exact unconfirmed row before mark so final_done can terminalise.
            self._unconfirmed_fills = [
                x for x in self._unconfirmed_fills
                if x is not done_item and str(x.get("order_id") or "") != str(order_id or "")
            ] if order_id else [x for x in self._unconfirmed_fills if x is not done_item]
            self._release_fill_reservation(done_item)
        self._mark_fill_booked(order_id, filled_size, making, taking)
        if done_item is not None:
            self._apply_final_done_terminal(order_id, done_item)
            self._cleanup_after_final_done(order_id)
        elif force_final_done and order_id:
            tracked = self.fills.orders.get(str(order_id))
            if tracked is not None:
                tracked.final_done = True
                if not tracked.terminal:
                    # Full FAK fill: mark_ledger_booked usually terminalises already.
                    intended = float(getattr(getattr(tracked, "intent", None), "size", 0) or 0)
                    if intended > 0 and float(getattr(tracked, "ledger_booked_size", 0) or 0) + 1e-12 >= intended:
                        tracked.terminal = True

    def _risk_update_after_ledger_commit(
        self, intent, info, filled_size, *, label: str = "成交",
    ) -> bool:
        """Run risk.record/reconcile after ledger+tracker commit.

        On I/O / unexpected failure: fail-closed, block new second legs, mark
        critical persistence. Never re-call on_filled and never roll back the
        already-committed ledger. Returns True on success.
        """
        try:
            self.risk.record(
                intent,
                kind=(info or {}).get("kind") if isinstance(info, dict) else None,
                market_key=(info or {}).get("market_key") if isinstance(info, dict) else None,
                filled_size=filled_size,
            )
            self.risk.reconcile(self.strategy)
            return True
        except Exception as risk_err:  # noqa: BLE001
            reason = (
                f"账本已入账但风险状态写盘失败（{type(risk_err).__name__}: {risk_err}），"
                f"停止新开仓与新第二腿，需人工核对"
            )
            print(f"[执行] {label} {reason}")
            try:
                self.strategy.fail_closed(reason)
            except Exception:
                pass
            try:
                self.strategy.block_new_second_legs(reason)
            except Exception:
                pass
            try:
                self.persister.mark_critical()
            except Exception:
                pass
            # Persist fail_closed immediately so a restart does not lose it.
            try:
                save = getattr(self.strategy, "save_state", None)
                if callable(save):
                    save()
            except Exception as save_err:  # noqa: BLE001
                print(f"[执行] 停机闭合落盘失败: {save_err}")
            return False

    def _booked_official_amounts(self, order_id, intent=None):
        """Already-booked official making/taking for this order, if known."""
        if not order_id:
            return None, None
        tracked = self.fills.orders.get(str(order_id))
        booked_making = getattr(tracked, "booked_making", None) if tracked is not None else None
        booked_taking = getattr(tracked, "booked_taking", None) if tracked is not None else None
        try:
            already = float(self.fills.ledger_booked(order_id) or 0.0)
        except (TypeError, ValueError):
            already = 0.0
        if already > 0:
            side = str(getattr(getattr(intent, "side", None), "value", getattr(intent, "side", "")) or "").upper()
            is_sell = side == "SELL"
            # Ledger shares already booked on this order can stand in for the
            # missing share-side official amount so a later cumulative lookup
            # is still converted to a delta.
            if is_sell:
                if booked_making is None:
                    booked_making = already
            elif booked_taking is None:
                booked_taking = already
        return booked_making, booked_taking

    def _share_amount_increment_ok(self, intent, to_book, making, taking) -> bool:
        """True when the share-side official amount matches the shares about to book.

        BUY: taking_amount (shares received) must equal to_book when present.
        SELL: making_amount (shares sold) must equal to_book when present.
        Missing share-side amount is allowed (cash-side gate is separate); a
        present but disagreeing / invalid share-side amount is not.
        """
        try:
            shares = float(to_book)
        except (TypeError, ValueError):
            return False
        if shares <= 1e-12:
            return True
        side = str(
            getattr(getattr(intent, "side", None), "value", getattr(intent, "side", ""))
            or ""
        ).upper()
        is_sell = side == "SELL"
        share_amt = making if is_sell else taking
        if share_amt is None:
            return True
        try:
            got = float(share_amt)
        except (TypeError, ValueError):
            return False
        if not math.isfinite(got) or got < 0:
            return False
        return abs(got - shares) <= 1e-6

    def _add_booked_amount_increments(self, order_id, making, taking) -> None:
        """Add this increment to the tracker before mark_ledger_booked.

        mark_ledger_booked keeps the max, so the tracker must already hold the
        running official total. Otherwise an incremental making would shrink
        booked_making and a later user event could debit again.
        """
        if not order_id:
            return
        tracked = self.fills.orders.get(str(order_id))
        if tracked is None:
            return
        if making is not None:
            prev = tracked.booked_making or 0.0
            try:
                tracked.booked_making = prev + float(making)
            except (TypeError, ValueError):
                pass
        if taking is not None:
            prev = tracked.booked_taking or 0.0
            try:
                tracked.booked_taking = prev + float(taking)
            except (TypeError, ValueError):
                pass


    def _place_response_matched_amounts(self, resp, intent, filled_size):
        """Use making/taking already on a matched place response.

        Returns (making, taking) only when the response status is matched,
        the cash amount is usable, and the share side equals filled_size.
        Never substitutes the quoted price.
        """
        if not isinstance(resp, dict):
            return None
        status = str(resp.get("status") or resp.get("order_status") or "").strip().lower()
        if status != "matched":
            return None
        making = resp.get("making_amount", resp.get("makingAmount"))
        taking = resp.get("taking_amount", resp.get("takingAmount"))
        if not official_amounts_usable(intent, making, taking):
            return None
        try:
            want = float(filled_size)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(want) or want <= 0:
            return None
        side = str(getattr(getattr(intent, "side", None), "value", getattr(intent, "side", "")) or "").upper()
        share_raw = making if side == "SELL" else taking
        try:
            shares = float(share_raw)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(shares) or abs(shares - want) > 1e-6:
            return None
        return making, taking

    def _stored_matched_place_amounts(self, order_id, intent, filled_size):
        """Read the stored matched place response for this order id."""
        oid = str(order_id or "")
        if not oid:
            return None
        try:
            path = self.strategy._orders_log_path()
        except Exception:
            return None
        if not path.is_file():
            return None
        found = []
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except OSError:
            return None
        for line in lines:
            line = line.strip()
            if not line:
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(row, dict):
                continue
            resp = row.get("response") if isinstance(row.get("response"), dict) else {}
            row_oid = str(resp.get("order_id") or row.get("order_id") or "")
            if row_oid != oid:
                continue
            amounts = self._place_response_matched_amounts(resp, intent, filled_size)
            if amounts is None:
                continue
            found.append(amounts)
        if not found:
            return None
        if len(found) > 1:
            # Several qualified matched records: use them only when every
            # making/taking pair is exactly the same amount. Otherwise None.
            from decimal import Decimal, InvalidOperation

            def _norm(pair):
                try:
                    m = Decimal(str(pair[0]))
                    t = Decimal(str(pair[1]))
                except (InvalidOperation, TypeError, ValueError):
                    return None
                if not m.is_finite() or not t.is_finite():
                    return None
                return (m, t)

            first = _norm(found[0])
            if first is None:
                return None
            for other in found[1:]:
                if _norm(other) != first:
                    return None
        return found[0]

    def _saved_checked_place_amounts(self, item, intent, filled_size):
        """Checked matched place amounts saved on an unconfirmed record (no order id).

        Re-runs the same checks as _place_response_matched_amounts against the
        current filled_size. Never substitutes the quoted price.
        """
        saved = item.get("checked_place_amounts") if isinstance(item, dict) else None
        if not isinstance(saved, dict):
            return None
        resp = {
            "status": "matched",
            "making_amount": saved.get("making"),
            "taking_amount": saved.get("taking"),
        }
        return self._place_response_matched_amounts(resp, intent, filled_size)

    def _remember_checked_place_amounts(self, item, place_resp, intent, filled_size) -> None:
        """Store matched place amounts that pass _place_response_matched_amounts."""
        if not isinstance(item, dict) or place_resp is None:
            return
        checked = self._place_response_matched_amounts(place_resp, intent, filled_size)
        if checked is None:
            return
        making, taking = checked
        item["checked_place_amounts"] = {"making": making, "taking": taking}

    async def _retry_unconfirmed_fills_async(self) -> None:
        """Async wrapper: official-amount lookups run off the event loop."""
        if not self._unconfirmed_fills or not self._offload_enabled():
            self._retry_unconfirmed_fills()
            return
        prefetched: dict[int, tuple] = {}
        for item in list(self._unconfirmed_fills):
            intent = item.get("intent")
            order_id = item.get("order_id")
            booked_making, booked_taking = self._booked_official_amounts(order_id, intent)
            amounts = await self._offload(
                resolve_fill_amounts,
                intent, None, None,
                lookup=self._lookup_official_fill_amounts,
                order_id=order_id,
                booked_making=booked_making,
                booked_taking=booked_taking,
                lookup_attempts=3,
            )
            prefetched[id(item)] = amounts
        self._retry_unconfirmed_fills(prefetched=prefetched)

    def _retry_unconfirmed_fills(self, prefetched: dict | None = None) -> None:
        if not self._unconfirmed_fills:
            return
        self._coalesce_unconfirmed_fills()
        remain: list[dict] = []
        for item in self._unconfirmed_fills:
            intent = item.get("intent")
            info = item.get("info") or {}
            order_id = item.get("order_id")
            filled_size = item.get("filled_size")
            bad_reason = self._invalid_unconfirmed_record_reason(item)
            if not bad_reason:
                bad_reason = self._invalid_tracker_memory_reason(order_id)
            if bad_reason or item.get("needs_recovery"):
                # Invalid persisted quantity / tracker counter: never convert to
                # zero, never delete, never call on_filled. Keep record + lock.
                self._mark_unconfirmed_needs_recovery(
                    item, bad_reason or str(item.get("needs_recovery_reason") or "invalid persisted record"),
                    "重试",
                )
                if order_id:
                    tracked_bad = self.fills.orders.get(str(order_id))
                    if tracked_bad is not None:
                        tracked_bad.terminal = False
                remain.append(item)
                continue
            try:
                want = float(filled_size or 0.0)
            except (TypeError, ValueError):
                want = 0.0
            already = self.fills.ledger_booked(order_id) if order_id else 0.0
            if want > 0 and already + 1e-12 >= want:
                # User channel already booked this official fill. Finalize the
                # tracker so the market leaves in-flight, and do not debit again.
                done_item = dict(item)
                self._unconfirmed_fills = [x for x in self._unconfirmed_fills if x is not item]
                self._release_fill_reservation(item)
                self._mark_fill_booked(order_id, already)
                self._apply_final_done_terminal(order_id, done_item)
                self._cleanup_after_final_done(order_id)
                continue
            booked_making, booked_taking = self._booked_official_amounts(order_id, intent)
            if prefetched is not None and id(item) in prefetched:
                making, taking = prefetched[id(item)]
            else:
                making, taking = resolve_fill_amounts(
                    intent, None, None,
                    lookup=self._lookup_official_fill_amounts,
                    order_id=order_id,
                    booked_making=booked_making,
                    booked_taking=booked_taking,
                    lookup_attempts=3,
                )
            if not should_book_official_fill(intent, making, taking, dry_run=cfg.dry_run):
                # Official amounts observed earlier on the user channel (possibly
                # before a restart) can complete booking when the lookup has none.
                obs_m, obs_t = self._observed_amounts_for_unconfirmed(order_id, intent, item)
                if obs_m is not None or obs_t is not None:
                    making, taking = obs_m, obs_t
            if not should_book_official_fill(intent, making, taking, dry_run=cfg.dry_run):
                stored = self._stored_matched_place_amounts(order_id, intent, want)
                if stored is not None:
                    making, taking = stored
            if not should_book_official_fill(intent, making, taking, dry_run=cfg.dry_run) and not order_id:
                saved = self._saved_checked_place_amounts(item, intent, want)
                if saved is not None:
                    making, taking = saved
            if not should_book_official_fill(intent, making, taking, dry_run=cfg.dry_run):
                remain.append(item)
                continue
            to_book = want - already if already > 0 else want
            if to_book <= 1e-12:
                self._add_booked_amount_increments(order_id, making, taking)
                done_item = dict(item)
                self._unconfirmed_fills = [x for x in self._unconfirmed_fills if x is not item]
                self._release_fill_reservation(item)
                self._mark_fill_booked(order_id, already, making, taking)
                self._apply_final_done_terminal(order_id, done_item)
                self._cleanup_after_final_done(order_id)
                continue
            # Complete / check info BEFORE releasing the reservation or booking.
            prepared = self._prepared_fill_info(info, intent, order_id)
            if prepared is None:
                if not item.get("_info_wait_logged"):
                    item["_info_wait_logged"] = True
                    print(
                        f"[执行] 官方成交金额已确认，但成交信息仍不完整，暂不入账，"
                        f"保留 unconfirmed 与锁定（{(info or {}).get('kind') or 'fill'}）"
                    )
                remain.append(item)
                continue
            self._store_prepared_fill_info(prepared, order_id, item)
            info = dict(prepared)
            # Seed missing tracker amounts so adding the increment yields a
            # running official total, then book only the share and notional delta.
            if order_id:
                tracked = self.fills.orders.get(str(order_id))
                if tracked is not None:
                    if booked_making is not None and tracked.booked_making is None:
                        try:
                            tracked.booked_making = float(booked_making)
                        except (TypeError, ValueError):
                            pass
                    if booked_taking is not None and tracked.booked_taking is None:
                        try:
                            tracked.booked_taking = float(booked_taking)
                        except (TypeError, ValueError):
                            pass
            bad_amounts = self._booking_amounts_invalid(to_book, making, taking)
            if bad_amounts:
                if not item.get("_invalid_amount_logged"):
                    item["_invalid_amount_logged"] = True
                    print(
                        f"[执行] 补记成交的官方金额非法（{bad_amounts}），不入账，"
                        f"保留 unconfirmed 与锁定"
                    )
                remain.append(item)
                continue
            if not self._share_amount_increment_ok(intent, to_book, making, taking):
                # Amounts have not caught up to the deferred share target yet.
                remain.append(item)
                continue
            self._release_fill_reservation(item)
            # Ensure info carries order_id for sell-amount isolation.
            if order_id and isinstance(info, dict) and not info.get("order_id"):
                info = dict(info)
                info["order_id"] = str(order_id)
            try:
                self._call_on_filled_atomic(
                    info, intent, filled_size=to_book,
                    taking_amount=taking, making_amount=making,
                )
            except RuntimeError as book_err:
                if getattr(book_err, "booking_rollback", "partial") == "partial":
                    # Partial + any message (incl. defer/not incremental): stop auto-retry.
                    self._booking_failure_to_unconfirmed(
                        book_err, info, intent, to_book, order_id, label="补记成交",
                    )
                    item["needs_recovery"] = True
                    item["needs_recovery_reason"] = (
                        f"补记成交 partial 回滚失败（{type(book_err).__name__}: {book_err}）"
                    )
                    self._reserve_unconfirmed_target(item)
                    remain.append(item)
                    continue
                if "defer unconfirmed" in str(book_err) or "not incremental" in str(book_err):
                    # Restore reservation; do not advance tracker amounts.
                    self._reserve_unconfirmed_target(item)
                    remain.append(item)
                    continue
                print(
                    f"[执行] 补记成交失败（RuntimeError: {book_err}），"
                    f"账本已恢复到入账前，保留 unconfirmed 与锁定"
                )
                self._reserve_unconfirmed_target(item)
                remain.append(item)
                continue
            except (KeyError, TypeError, ValueError) as book_err:
                # Never crash the retry loop on incomplete booking info; keep lock.
                if getattr(book_err, "booking_rollback", "partial") == "partial":
                    self._booking_failure_to_unconfirmed(
                        book_err, info, intent, to_book, order_id, label="补记成交",
                    )
                    item["needs_recovery"] = True
                    item["needs_recovery_reason"] = (
                        f"补记成交 partial（{type(book_err).__name__}: {book_err}）"
                    )
                self._reserve_unconfirmed_target(item)
                remain.append(item)
                print(
                    f"[执行] 补记成交失败（{type(book_err).__name__}: {book_err}），"
                    f"保留 unconfirmed 与锁定"
                )
                continue
            except Exception as book_err:  # noqa: BLE001
                # Keep the original unconfirmed record; never swallow BaseException.
                if getattr(book_err, "booking_rollback", "partial") == "partial":
                    self._booking_failure_to_unconfirmed(
                        book_err, info, intent, to_book, order_id, label="补记成交",
                    )
                    item["needs_recovery"] = True
                    item["needs_recovery_reason"] = (
                        f"补记成交异常（{type(book_err).__name__}: {book_err}）"
                    )
                else:
                    print(
                        f"[执行] 补记成交失败（{type(book_err).__name__}: {book_err}），"
                        f"账本已恢复到入账前，保留 unconfirmed 与锁定"
                    )
                self._reserve_unconfirmed_target(item)
                remain.append(item)
                continue
            # Ledger committed: update tracker in memory BEFORE any risk file I/O.
            done_item = dict(item)
            self._commit_tracker_after_on_filled(
                order_id, already + to_book, making, taking,
                amount_mode="increment", done_item=done_item,
            )
            self._risk_update_after_ledger_commit(
                intent, info, to_book, label="补记成交",
            )
            print(f"[执行] 官方成交金额已确认，补记成交 {to_book}")
            self.persister.mark_critical()
        self._unconfirmed_fills = remain

    def _info_ready_for_on_filled(self, info: dict | None, intent=None, order_id=None) -> dict | None:
        """Return info completed for on_filled, or None when it cannot be proven."""
        return self._prepared_fill_info(info, intent, order_id)

    def _observed_amounts_for_unconfirmed(self, order_id, intent, item) -> tuple:
        """Observed cumulative amounts (event or tracker) as the increment still to book.

        Returns (making, taking) usable for booking, or (None, None).
        """
        oid = str(order_id or "")
        tracked = self.fills.orders.get(oid) if oid else None
        if tracked is None:
            return None, None
        making = getattr(tracked, "observed_making", None)
        taking = getattr(tracked, "observed_taking", None)
        booked_making, booked_taking = self._booked_official_amounts(oid, intent)
        try:
            if making is not None and booked_making is not None:
                making = float(making) - float(booked_making)
            if taking is not None and booked_taking is not None:
                taking = float(taking) - float(booked_taking)
        except (TypeError, ValueError):
            return None, None
        if should_book_official_fill(intent, making, taking, dry_run=cfg.dry_run):
            return making, taking
        return None, None

    def _invalid_tracker_memory_reason(self, order_id) -> str:
        """Reason when the in-memory tracker of this order holds invalid numbers."""
        oid = str(order_id or "")
        tracked = self.fills.orders.get(oid) if oid else None
        if tracked is None:
            return ""
        for fld in ("booked_size", "ledger_booked_size", "booked_making", "booked_taking",
                    "observed_making", "observed_taking"):
            val = getattr(tracked, fld, None)
            if val is None:
                continue
            if self._finite_non_negative(val) is None:
                return f"tracker.{fld}={val!r} invalid"
        return ""

    def _booking_amounts_invalid(self, to_book, making, taking) -> str:
        """Last defense before strategy.on_filled().

        Returns a reason when to_book is not a finite positive number, or a
        present making/taking amount is bool / unparseable / non-finite /
        negative. Missing amounts are allowed (dry-run books quoted amounts).
        """
        from execution import official_amount_invalid
        size = self._finite_non_negative(to_book)
        if size is None or size <= 0:
            return f"to_book={to_book!r} invalid"
        if official_amount_invalid(making):
            return f"making_amount={making!r} invalid"
        if official_amount_invalid(taking):
            return f"taking_amount={taking!r} invalid"
        return ""

    def _apply_zero_increment_update(self, delta) -> None:
        """Handle a user event whose size did not increase but carries amounts or terminal state."""
        order_id = getattr(delta, "order_id", None)
        oid = str(order_id or "")
        if not oid:
            return
        if bool(getattr(delta, "terminal", False)):
            self._note_order_final_done(oid, "user_channel_terminal")
        item = self._find_unconfirmed_for_order(oid)
        if item is None:
            return
        intent = item.get("intent") or getattr(delta, "intent", None)
        making, taking = self._observed_amounts_for_unconfirmed(oid, intent, item)
        if making is None and taking is None:
            return
        self._retry_unconfirmed_fills(prefetched={id(item): (making, taking)})

    # Attributes on the strategy that hold collaborators, not booking state.
    _BOOKING_SNAPSHOT_SKIP = frozenset({
        "cfg", "risk", "state_path", "_persist_hook", "_position_ops", "_chain_handles",
    })

    def _snapshot_booking_state(self):
        """Deep copy of ledger + strategy booking state before strategy.on_filled().

        Returns None when a copy cannot be made (caller then must not assume
        rollback is possible).
        """
        st = getattr(self, "strategy", None)
        if st is None:
            return None
        try:
            ledger = getattr(st, "ledger", None)
            snap = {"ledger": copy.deepcopy(vars(ledger)) if ledger is not None else None, "attrs": {}}
            for name, value in vars(st).items():
                if name in self._BOOKING_SNAPSHOT_SKIP or name == "ledger":
                    continue
                snap["attrs"][name] = copy.deepcopy(value)
            return snap
        except Exception as e:  # noqa: BLE001
            print(f"[执行] 入账前状态快照失败（{type(e).__name__}: {e}），本次无法保证回滚")
            return None

    def _restore_booking_state(self, snap) -> bool:
        """Roll ledger + strategy booking state back to a snapshot. In place."""
        if not snap:
            return False
        st = self.strategy
        try:
            ledger = getattr(st, "ledger", None)
            if ledger is not None and snap.get("ledger") is not None:
                saved = copy.deepcopy(snap["ledger"])
                vars(ledger).clear()
                vars(ledger).update(saved)
            for name, value in snap["attrs"].items():
                setattr(st, name, copy.deepcopy(value))
            return True
        except Exception as e:  # noqa: BLE001
            print(f"[执行] 入账失败后的回滚失败（{type(e).__name__}: {e}）")
            return False

    def _booking_state_unchanged(self, snap) -> bool:
        if not snap:
            return False
        now = self._snapshot_booking_state()
        if not now:
            return False
        try:
            return now["ledger"] == snap["ledger"] and now["attrs"] == snap["attrs"]
        except Exception:
            return False

    @staticmethod
    def _chain_fingerprint(snap):
        if not snap:
            return None
        attrs = snap["attrs"]
        try:
            return repr((attrs.get("_chain_ops"), attrs.get("_deferred_chain_jobs"),
                         attrs.get("_chain_inflight")))
        except Exception:
            return None

    def _call_on_filled_atomic(self, *args, **kwargs):
        """Run strategy.on_filled(); on ANY exception restore the pre-call state.

        Re-raises the original exception with booking_rollback attribute:
        "rolled_back" (state restored, nothing booked), "unchanged" (state equals
        the pre-call state), or "partial" (could not prove either).
        """
        snap = self._snapshot_booking_state()
        try:
            return self.strategy.on_filled(*args, **kwargs)
        except BaseException as err:
            status = "partial"
            if snap is not None:
                if self._booking_state_unchanged(snap):
                    status = "unchanged"
                else:
                    before_chain = self._chain_fingerprint(snap)
                    now = self._snapshot_booking_state()
                    chain_changed = now is None or self._chain_fingerprint(now) != before_chain
                    if not chain_changed and self._restore_booking_state(snap):
                        status = "rolled_back"
            try:
                err.booking_rollback = status
            except Exception:
                pass
            raise

    def _booking_failure_to_unconfirmed(self, err, info, intent, incremental_size, order_id, *,
                                        cumulative_size=None, order_done=False,
                                        done_source="", label="成交增量",
                                        place_resp=None) -> bool:
        """After a failed on_filled whose state was rolled back / unchanged:
        record the fill as unconfirmed (persisted, retried, market locked)."""
        status = getattr(err, "booking_rollback", "partial")
        mkey = str((info or {}).get("market_key") or "") if isinstance(info, dict) else ""
        if status == "partial":
            reason = (
                f"成交入账异常且无法确认账本未被部分修改（{type(err).__name__}: {err}），"
                f"停止自动重试，需人工核对"
            )
            print(f"[执行] {label} {incremental_size} {reason}" + (f"（{mkey}）" if mkey else ""))
            try:
                self.strategy.fail_closed(reason)
            except Exception:
                pass
            if order_id:
                tracked = self.fills.orders.get(str(order_id))
                if tracked is not None:
                    tracked.terminal = False
            return False
        print(
            f"[执行] {label} {incremental_size} 入账失败（{type(err).__name__}: {err}），"
            f"账本已恢复到入账前，转入 unconfirmed 并保持锁定"
        )
        self._defer_unconfirmed_fill(
            info, intent, incremental_size,
            order_id=order_id,
            cumulative_size=cumulative_size,
            order_done=order_done, done_source=done_source,
            place_resp=place_resp,
        )
        return True

    def _book_user_deltas(self, deltas, prefetched: dict | None = None,
                          retry_unconfirmed: bool = True) -> None:
        for delta in deltas:
            # Terminal evidence is independent of whether the size increased.
            if bool(getattr(delta, "terminal", False)) and getattr(delta, "order_id", None) \
                    and not (delta.rejected and delta.intent is not None and not (delta.incremental_size > 0)):
                self._note_order_final_done(delta.order_id, "user_channel_terminal")
            if not (delta.incremental_size > 0) and delta.intent is not None and not delta.rejected:
                self._apply_zero_increment_update(delta)
                continue
            if delta.incremental_size > 0 and delta.intent is not None:
                info = delta.info
                intent = delta.intent
                order_id = getattr(delta, "order_id", None)
                delta_done = bool(getattr(delta, "terminal", False))
                if delta_done and order_id:
                    self._note_order_final_done(order_id, "user_channel_terminal")
                prepared = self._info_ready_for_on_filled(info, intent, order_id)
                if prepared is None:
                    print(
                        f"[执行] 成交增量 {delta.incremental_size} 因 info 不完整无法入账，"
                        f"转入 unconfirmed 并保持锁定"
                    )
                    self._defer_unconfirmed_fill(
                        info or {"market_key": ""}, intent, delta.incremental_size,
                        order_id=order_id,
                        cumulative_size=getattr(delta, "cumulative_size", None),
                        order_done=delta_done, done_source="user_channel_terminal",
                    )
                    continue
                # Book with the completed info and keep it on the delta / tracker.
                if isinstance(info, dict):
                    info.update(prepared)
                else:
                    info = dict(prepared)
                delta.info = info
                self._store_prepared_fill_info(prepared, order_id)
                if prefetched is not None and id(delta) in prefetched:
                    making, taking = prefetched[id(delta)]
                else:
                    making, taking = self._resolved_delta_amounts(delta)
                if not should_book_official_fill(intent, making, taking, dry_run=cfg.dry_run):
                    self._defer_unconfirmed_fill(
                        info, intent, delta.incremental_size,
                        order_id=order_id,
                        cumulative_size=getattr(delta, "cumulative_size", None),
                        order_done=delta_done, done_source="user_channel_terminal",
                    )
                    continue
                already = self.fills.ledger_booked(order_id) if order_id else 0.0
                try:
                    cumulative = float(getattr(delta, "cumulative_size", 0.0) or 0.0)
                except (TypeError, ValueError):
                    cumulative = 0.0
                target = max(cumulative, already + float(delta.incremental_size or 0.0))
                if already + 1e-12 >= target and already > 0:
                    self._mark_fill_booked(order_id, already, making, taking)
                    continue
                to_book = target - already if already > 0 else float(delta.incremental_size)
                if to_book <= 1e-12:
                    self._mark_fill_booked(order_id, already, making, taking)
                    continue
                bad_amounts = self._booking_amounts_invalid(to_book, making, taking)
                if bad_amounts:
                    # Invalid official amount (e.g. lookup returned Inf): never
                    # reach the ledger. Keep the valid filled size as unconfirmed
                    # and keep the market lock.
                    print(
                        f"[执行] 官方成交金额非法（{bad_amounts}），不入账，"
                        f"转入 unconfirmed 并保持锁定"
                    )
                    self._defer_unconfirmed_fill(
                        info, intent, delta.incremental_size,
                        order_id=order_id,
                        cumulative_size=getattr(delta, "cumulative_size", None),
                        order_done=delta_done, done_source="user_channel_terminal",
                    )
                    continue
                if not self._share_amount_increment_ok(intent, to_book, making, taking):
                    # Official share-side amount lags or disagrees with user size.
                    # Do not book a smaller amount-derived fill against a larger
                    # quantity, and do not advance ledger_booked past what was
                    # actually booked.
                    print(
                        f"[执行] 份额增量与官方金额不一致（to_book={to_book} "
                        f"making={making} taking={taking}），转入 unconfirmed 并保持锁定"
                    )
                    self._defer_unconfirmed_fill(
                        info, intent, delta.incremental_size,
                        order_id=order_id,
                        cumulative_size=getattr(delta, "cumulative_size", None),
                        order_done=delta_done, done_source="user_channel_terminal",
                    )
                    continue
                self._release_fill_reservation(order_id)
                if order_id and isinstance(info, dict) and not info.get("order_id"):
                    info = dict(info)
                    info["order_id"] = str(order_id)
                try:
                    self._call_on_filled_atomic(
                        info, intent, filled_size=to_book,
                        taking_amount=taking,
                        making_amount=making,
                    )
                except RuntimeError as book_err:
                    if getattr(book_err, "booking_rollback", "partial") == "partial":
                        self._booking_failure_to_unconfirmed(
                            book_err, info, intent, delta.incremental_size, order_id,
                            cumulative_size=getattr(delta, "cumulative_size", None),
                            order_done=delta_done, done_source="user_channel_terminal",
                        )
                        continue
                    if "defer unconfirmed" in str(book_err) or "not incremental" in str(book_err):
                        self._defer_unconfirmed_fill(
                            info, intent, delta.incremental_size,
                            order_id=order_id,
                            cumulative_size=getattr(delta, "cumulative_size", None),
                            order_done=delta_done, done_source="user_channel_terminal",
                        )
                        continue
                    self._booking_failure_to_unconfirmed(
                        book_err, info, intent, delta.incremental_size, order_id,
                        cumulative_size=getattr(delta, "cumulative_size", None),
                        order_done=delta_done, done_source="user_channel_terminal",
                    )
                    continue
                except (KeyError, TypeError, ValueError) as book_err:
                    if getattr(book_err, "booking_rollback", "partial") == "partial":
                        self._booking_failure_to_unconfirmed(
                            book_err, info, intent, delta.incremental_size, order_id,
                            cumulative_size=getattr(delta, "cumulative_size", None),
                            order_done=delta_done, done_source="user_channel_terminal",
                        )
                        continue
                    print(
                        f"[执行] 成交增量 {delta.incremental_size} 入账失败"
                        f"（{type(book_err).__name__}: {book_err}），转入 unconfirmed 并保持锁定"
                    )
                    self._defer_unconfirmed_fill(
                        info, intent, delta.incremental_size,
                        order_id=order_id,
                        cumulative_size=getattr(delta, "cumulative_size", None),
                        order_done=delta_done, done_source="user_channel_terminal",
                    )
                    continue
                except Exception as book_err:  # noqa: BLE001
                    # Any other booking exception: never leave a terminal,
                    # unbooked, non-replayable order behind.
                    self._booking_failure_to_unconfirmed(
                        book_err, info, intent, delta.incremental_size, order_id,
                        cumulative_size=getattr(delta, "cumulative_size", None),
                        order_done=delta_done, done_source="user_channel_terminal",
                    )
                    continue
                self._maybe_release_allowance_after_success(info, intent)
                # Ledger committed: tracker before any risk file I/O.
                self._commit_tracker_after_on_filled(
                    order_id, already + to_book, making, taking,
                    amount_mode="increment",
                )
                self._risk_update_after_ledger_commit(
                    intent, info, to_book, label="用户通道成交",
                )
                print(f"[用户通道] 记入成交 {to_book} ({delta.reason})")
            elif delta.rejected and delta.intent is not None:
                print(f"[执行] 未记为成交：{delta.reason}")
                self.reject_guard.remember(delta.info, delta.intent, delta.reason or "")
                self.strategy.on_rejected(delta.info, delta.intent, reason=delta.reason or "")
        if deltas:
            self.persister.mark_critical()
        if retry_unconfirmed:
            self._retry_unconfirmed_fills()

    # Finite bounds for chain network calls awaited by the event loop. The
    # worker thread itself cannot be cancelled; if a call exceeds its bound the
    # operation is recorded as unknown and queried later, never resubmitted.
    CHAIN_QUERY_TIMEOUT_SEC = 30.0
    CHAIN_SUBMIT_TIMEOUT_SEC = 60.0
    CHAIN_WAIT_TIMEOUT_SEC = 180.0
    SHUTDOWN_WORKER_WAIT_SEC = 5.0
    # Finite bounds for order submit / official fill-amount lookup awaited by
    # the event loop. Worker threads cannot be cancelled; on timeout the result
    # is treated as unknown, locks are kept, and the call is not a rejection.
    ORDER_SUBMIT_TIMEOUT_SEC = 30.0
    FILL_AMOUNT_LOOKUP_TIMEOUT_SEC = 30.0

    def _chain_workers(self) -> dict:
        workers = self.__dict__.get("_chain_worker_futures")
        if workers is None:
            workers = {}
            self.__dict__["_chain_worker_futures"] = workers
        return workers

    def _chain_accepting(self) -> bool:
        return not bool(self.__dict__.get("_chain_jobs_closed", False))

    async def _chain_network(self, label: str, timeout: float, ck: str, fn, *args):
        """Await a network-only worker thread with a finite timeout.

        Returns (completed, result). The future is tracked so shutdown can wait
        for threads that are still running.
        """
        if not self._offload_enabled():
            return True, fn(*args)
        loop = asyncio.get_running_loop()
        fut = loop.run_in_executor(None, functools.partial(fn, *args))
        workers = self._chain_workers()
        workers[fut] = ck
        fut.add_done_callback(lambda f: workers.pop(f, None))
        done, _pending = await asyncio.wait({fut}, timeout=timeout)
        if fut not in done:
            print(f"[链上] {label} 超过 {timeout:g}s 未返回，记为 unknown，稍后查询，不重复提交")
            return False, None
        return True, fut.result()

    async def _execute_chain_job_split(self, job: dict) -> dict:
        """Chain job with persistence strictly on the event loop.

        1. event loop: persist 'submitted'
        2. worker: network submit only
        3. event loop: record tx id/hash as 'confirming' and persist
        4. worker: network wait only
        5. event loop: record final status and persist
        """
        strat = self.strategy
        op = str(job.get("op"))
        key = str(job.get("market_key"))
        ck = strat._chain_op_key(op, key)
        mode = strat.chain_submit_mode()
        if mode == "legacy":
            fn_name = "merge_positions" if op == "merge" else "redeem_positions"
            ops = getattr(strat, "_position_ops", None)
            if not callable(getattr(ops, fn_name, None) if ops is not None else None):
                return {"status": "failed", "error": f"missing {fn_name}", "not_sent": True}
        if strat.prepare_chain_submission(job) is None:
            return {"status": "blocked", "error": "chain state persist failed before submit"}
        if mode == "legacy":
            ok, res = await self._chain_network(
                f"{key} {op}", self.CHAIN_WAIT_TIMEOUT_SEC, ck, strat.chain_legacy_network, job,
            )
            if not ok:
                strat._set_chain_record(op, key, status="unknown")
                strat._persist_chain_state_now()
                return {"status": "unknown", "error": "chain call timed out"}
            return strat._finish_chain_wait(op, key, res)
        ok, sub = await self._chain_network(
            f"{key} {op} 提交", self.CHAIN_SUBMIT_TIMEOUT_SEC, ck, strat.chain_submit_network, job,
        )
        if not ok:
            strat._set_chain_record(op, key, status="unknown", error="submit timed out")
            strat._persist_chain_state_now()
            return {"status": "unknown", "error": "submit timed out"}
        final, handle = strat.record_chain_submit_result(job, sub)
        if final is not None:
            return final
        shares_hint = sub.get("shares") if isinstance(sub, dict) else None
        ok, res = await self._chain_network(
            f"{key} {op} 等待确认", self.CHAIN_WAIT_TIMEOUT_SEC, ck,
            strat.chain_wait_network, handle, shares_hint,
        )
        if not ok:
            strat._set_chain_record(op, key, status="unknown", error="wait timed out")
            strat._persist_chain_state_now()
            return {"status": "unknown", "error": "wait timed out"}
        return strat._finish_chain_wait(op, key, res)

    async def _run_deferred_chain_jobs(self) -> None:
        """Execute queued live merge/redeem jobs off the event loop, then book.

        The strategy queued these instead of calling the chain inline. Each job
        re-checks any earlier unresolved tx before submitting. Worker threads
        only perform network calls; every state change and persistence happens
        here on the event loop. Booking happens under the eval lock, and only
        when confirmed.
        """
        strat = self.strategy
        jobs = list(getattr(strat, "_deferred_chain_jobs", []) or [])
        strat._deferred_chain_jobs = []
        seen: set[tuple[str, str]] = set()
        for job in jobs:
            jk = (str(job.get("op")), str(job.get("market_key")))
            if jk in seen:
                continue
            seen.add(jk)
            key = jk[1]
            ck = strat._chain_op_key(jk[0], key)
            if ck in strat._chain_inflight:
                continue
            if not self._chain_accepting():
                print(f"[链上] 正在退出，不再提交新的 {jk[0]}（{key}）")
                continue
            strat._chain_inflight.add(ck)
            try:
                if strat.prior_chain_op_needs_query(jk[0], key):
                    ok, q = await self._chain_network(
                        f"{key} 上一笔 {jk[0]} 查询", self.CHAIN_QUERY_TIMEOUT_SEC, ck,
                        strat.query_prior_chain_op_network, jk[0], key,
                    )
                    prior = strat.apply_prior_chain_query(jk[0], key, q if ok else "unknown")
                else:
                    prior = strat.apply_prior_chain_query(jk[0], key, "unknown")
                if prior == "blocked":
                    continue
                if prior != "confirmed":
                    if not self._chain_accepting():
                        print(f"[链上] 正在退出，不再提交新的 {jk[0]}（{key}）")
                        continue
                    self._mark_order_submitting(key)
                    try:
                        res = await self._execute_chain_job_split(job)
                    finally:
                        self._clear_order_submitting(key)
                    if not (isinstance(res, dict) and res.get("status") == "confirmed"):
                        # Not confirmed: do not re-enter merge/settle (which could
                        # submit again). Unresolved txs are queried next round.
                        continue
            finally:
                strat._chain_inflight.discard(ck)
            await self._eval_lock.acquire()
            try:
                if jk[0] == "merge":
                    if strat.merge_paired_inventory(key):
                        self.risk.reconcile(self.strategy)
                else:
                    market = self.markets.get(key) if isinstance(self.markets, dict) else None
                    if market is None:
                        for m in self.markets.values():
                            if m.key() == key:
                                market = m
                                break
                    if market is not None:
                        block = self._settlement_block_reason(key)
                        if block:
                            print(f"[结算] {key} 仍有在途订单/未确认成交（{block}），本次不结算")
                        else:
                            strat.settle_market(market)
            finally:
                if self._eval_lock.locked():
                    self._eval_lock.release()

    async def _shutdown_chain_workers(self, timeout: float | None = None) -> None:
        """Stop accepting chain jobs and wait (bounded) for running workers.

        Workers still running after the wait cannot be stopped (threads). Their
        operations are persisted as unknown so a restart queries the earlier tx
        instead of submitting again. Must run before the persister is closed.
        """
        self.__dict__["_chain_jobs_closed"] = True
        if timeout is None:
            timeout = self.SHUTDOWN_WORKER_WAIT_SEC
        workers = dict(self._chain_workers())
        pending = [f for f in workers if not f.done()]
        if pending:
            wrapped = [asyncio.wrap_future(f) for f in pending]
            await asyncio.wait(wrapped, timeout=timeout)
        strat = self.strategy
        changed = False
        for fut, ck in workers.items():
            if fut.done():
                continue
            rec = (getattr(strat, "_chain_ops", None) or {}).get(ck)
            if isinstance(rec, dict) and str(rec.get("status") or "") in ("submitted", "confirming"):
                rec["status"] = "unknown"
                rec["updated_at"] = time.time()
                changed = True
            print(f"[退出] 链上网络调用仍在后台线程运行（{ck}），相关操作记为 unknown，重启后先查询")
        if changed:
            self._persist_state_durably()

    async def _offload_no_lock(self, fn, *args, **kwargs):
        """Run sync network work in a thread without touching the eval lock."""
        if not self._offload_enabled():
            return fn(*args, **kwargs)
        return await asyncio.to_thread(fn, *args, **kwargs)

    def _persist_state_durably(self) -> None:
        persister = getattr(self, "persister", None)
        flush = getattr(persister, "flush_sync", None)
        if callable(flush):
            flush()
        else:
            self.strategy.save_state()

    def _submitting_set(self) -> set[str]:
        keys = self.__dict__.get("_submitting_keys")
        if keys is None:
            keys = set()
            self.__dict__["_submitting_keys"] = keys
        return keys

    def _unknown_submissions(self) -> dict:
        """market_key -> {info, intent, reason, ts, order_id?} for unresolved place attempts."""
        items = self.__dict__.get("_unknown_order_submissions")
        if items is None:
            items = {}
            self.__dict__["_unknown_order_submissions"] = items
        return items

    def _unknown_submission_keys(self) -> set[str]:
        return {str(k) for k in self._unknown_submissions().keys()}

    def _in_flight_market_keys_now(self) -> set[str]:
        """Fresh in-flight set: fills + unconfirmed + submitting + unknown submissions."""
        return (
            self.fills.in_flight_market_keys()
            | self._unconfirmed_market_keys()
            | self._submitting_set()
            | self._unknown_submission_keys()
        )

    def _mark_order_submitting(self, key: str) -> None:
        if key:
            self._submitting_set().add(str(key))

    def _claim_order_submitting(self, key: str) -> bool:
        """Atomically claim a market for submission. Check+mark with no await in between.

        Returns False if fills/unconfirmed/submitting/unknown already hold the market.
        On True, the market is in _submitting_keys and must be cleared or converted to
        an unknown/unconfirmed hold by the caller.
        """
        key = str(key or "")
        if not key:
            return False
        if key in self.fills.in_flight_market_keys():
            return False
        if key in self._unconfirmed_market_keys():
            return False
        if key in self._unknown_submission_keys():
            return False
        submitting = self._submitting_set()
        if key in submitting:
            return False
        submitting.add(key)
        return True

    def _clear_order_submitting(self, key: str) -> None:
        self._submitting_set().discard(str(key))

    def _record_unknown_submission(self, mkey: str, info, intent, reason: str,
                                   order_id=None) -> None:
        """Persist an ambiguous place attempt; keep submitting until official recovery."""
        mkey = str(mkey or "")
        if not mkey:
            return
        self._mark_order_submitting(mkey)
        if (info or {}).get("kind") == "first_leg":
            note = getattr(self.strategy, "note_first_leg_submitted", None)
            if callable(note):
                note(mkey)
        self._unknown_submissions()[mkey] = {
            "info": dict(info or {}),
            "intent": intent,
            "reason": str(reason or "execution_result_unknown"),
            "ts": time.time(),
            "order_id": str(order_id) if order_id else None,
        }
        store = getattr(self.strategy, "note_unknown_submission", None)
        if callable(store):
            store(mkey, self._unknown_submissions()[mkey])
        print(
            f"[执行] {mkey} 下单结果未知（{reason}），保持提交锁，"
            f"不按拒单冷却重试，等待官方订单/成交/持仓恢复"
        )
        try:
            self.persister.mark_critical()
        except Exception:
            pass

    def _clear_unknown_submission(self, mkey: str) -> None:
        mkey = str(mkey or "")
        self._unknown_submissions().pop(mkey, None)
        clear = getattr(self.strategy, "clear_unknown_submission", None)
        if callable(clear):
            clear(mkey)

    def _market_has_unresolved_orders(self, mkey: str, *, ignore_order_id: str | None = None) -> bool:
        """True when the market still has unknown/unconfirmed/non-terminal orders."""
        mkey = str(mkey or "")
        if not mkey:
            return False
        if mkey in self._unknown_submission_keys():
            return True
        if mkey in self._unconfirmed_market_keys():
            return True
        ignore = str(ignore_order_id or "")
        for oid, tracked in list(self.fills.orders.items()):
            if tracked is None or tracked.terminal:
                continue
            if ignore and str(oid) == ignore:
                continue
            info = getattr(tracked, "info", None) or {}
            if str(info.get("market_key") or "") == mkey:
                return True
        return False

    def _release_resolved_market_locks(self, mkey: str, *, ignore_order_id: str | None = None) -> None:
        """Clear unknown + submitting when the market has no remaining unresolved orders.

        Call after an order is fully resolved (terminal with fills applied, or
        confirmed canceled). Does not clear if other unknown/unconfirmed/in-flight
        orders still hold the market.
        """
        mkey = str(mkey or "")
        if not mkey:
            return
        # Drop this market's unknown first so the unresolved check is accurate.
        self._clear_unknown_submission(mkey)
        if self._market_has_unresolved_orders(mkey, ignore_order_id=ignore_order_id):
            return
        self._clear_order_submitting(mkey)

    def _intent_from_open_order_snapshot(self, data: dict, info: dict | None):
        """Best-effort OrderIntent rebuild from an official open-order row."""
        if not isinstance(data, dict):
            return None
        token = (
            data.get("asset_id") or data.get("assetId") or data.get("token_id")
            or data.get("tokenId") or (info or {}).get("token_id")
        )
        side_raw = str(data.get("side") or (info or {}).get("side") or "").upper()
        if not token or side_raw not in ("BUY", "SELL"):
            return None
        try:
            from execution import Side, OrderIntent
            price = float(
                data.get("price") or data.get("original_price")
                or (info or {}).get("price") or 0
            )
            size = float(
                data.get("original_size") or data.get("size")
                or data.get("originalSize") or (info or {}).get("shares") or 0
            )
        except (TypeError, ValueError):
            return None
        if price <= 0 or size <= 0:
            return None
        kind = str((info or {}).get("kind") or "")
        fak = bool((info or {}).get("fak", False))
        return OrderIntent(
            token_id=str(token),
            side=Side.BUY if side_raw == "BUY" else Side.SELL,
            price=price,
            size=size,
            kind=kind,
            fak=fak,
        )


    def _enrich_unknown_fill_info(self, info: dict | None, intent, mkey: str) -> dict | None:
        """Rebuild strategy on_filled info for legacy unknown rows (kind/order_id only).

        Combines persisted info, OrderIntent, and local pending / token_map.
        Returns None when required fields cannot be proven — caller must keep lock.
        """
        info = dict(info or {})
        mkey = str(mkey or info.get("market_key") or "")
        if mkey:
            info["market_key"] = mkey
        kind = str(info.get("kind") or getattr(intent, "kind", "") or "")
        if kind:
            info["kind"] = kind
        if info.get("shares") in (None, "") and intent is not None:
            try:
                info["shares"] = str(float(getattr(intent, "size", 0) or 0))
            except (TypeError, ValueError):
                pass
        if info.get("price") in (None, "") and intent is not None:
            try:
                info["price"] = str(float(getattr(intent, "price", 0) or 0))
            except (TypeError, ValueError):
                pass
        if info.get("fee") in (None, ""):
            info["fee"] = "0"
        pending = None
        try:
            pending = (self.strategy.state.pending or {}).get(mkey)
        except Exception:
            pending = None
        if pending is not None:
            if not info.get("filled_side"):
                info["filled_side"] = getattr(pending, "filled_side", None) or info.get("filled_side")
            if not info.get("other_side"):
                info["other_side"] = getattr(pending, "other_side", None) or info.get("other_side")
        if not info.get("filled_side") or not info.get("other_side"):
            # token_map / intent token → side
            token = str(getattr(intent, "token_id", "") or info.get("token_id") or "")
            side = None
            other = None
            try:
                tm = (self.strategy.state.token_map or {}).get(mkey) or {}
                if token and token == str(tm.get("Up") or ""):
                    side, other = "Up", "Down"
                elif token and token == str(tm.get("Down") or ""):
                    side, other = "Down", "Up"
            except Exception:
                pass
            if side and not info.get("filled_side"):
                # first_leg / unwind sell the filled side; second_leg buys the other.
                if kind == "second_leg":
                    info["other_side"] = info.get("other_side") or side
                    info["filled_side"] = info.get("filled_side") or other
                else:
                    info["filled_side"] = info.get("filled_side") or side
                    info["other_side"] = info.get("other_side") or other
        if kind == "unwind" and info.get("bid") in (None, ""):
            info["bid"] = info.get("price") or "0"
        # Required keys for on_filled
        required = ["kind", "market_key", "shares"]
        if kind == "first_leg":
            required += ["filled_side", "other_side", "price", "fee"]
        elif kind == "second_leg":
            required += ["other_side", "price", "fee"]
        elif kind == "unwind":
            required += ["filled_side", "bid", "fee"]
        missing = [k for k in required if info.get(k) in (None, "")]
        if missing:
            return None
        return info

    def _manual_clear_unknown_path(self) -> "Path":
        from pathlib import Path
        base = Path(getattr(self.strategy, "state_path", "arb_state.json")).resolve().parent
        return base / "manual_clear_unknown.jsonl"

    def _consume_manual_clear_unknown(self, mkey: str) -> dict | None:
        """Return and consume one audited manual-clear row for this market, if any.

        File format (jsonl, one object per line):
          {"market_key": "...", "confirm": true, "reason": "...", "by": "..."}
        confirm must be true; reason must be non-empty. Default: do nothing.
        Matched lines are rewritten out of the file (consumed) and appended to
        manual_clear_unknown_applied.jsonl for audit.
        """
        import json
        from pathlib import Path
        path = self._manual_clear_unknown_path()
        if not path.is_file():
            return None
        mkey = str(mkey or "")
        if not mkey:
            return None
        try:
            lines = path.read_text().splitlines()
        except OSError:
            return None
        keep: list[str] = []
        matched = None
        for line in lines:
            raw = line.strip()
            if not raw or matched is not None:
                keep.append(line)
                continue
            try:
                row = json.loads(raw)
            except Exception:
                keep.append(line)
                continue
            if not isinstance(row, dict):
                keep.append(line)
                continue
            if str(row.get("market_key") or "") != mkey:
                keep.append(line)
                continue
            if row.get("confirm") is not True:
                keep.append(line)
                continue
            reason = str(row.get("reason") or "").strip()
            if not reason:
                keep.append(line)
                continue
            matched = dict(row)
            matched["_consumed_ts"] = time.time()
            # do not keep this line
        if matched is None:
            return None
        try:
            path.write_text("\n".join(keep) + ("\n" if keep else ""))
        except OSError as e:
            print(f"[执行] 无法更新人工解除文件，保持锁定: {e}")
            return None
        try:
            audit = path.with_name("manual_clear_unknown_applied.jsonl")
            with audit.open("a") as f:
                f.write(json.dumps(matched, ensure_ascii=False) + "\n")
        except OSError:
            pass
        return matched

    def _alarm_no_oid_unknown(self, mkey: str, item: dict) -> None:
        """Persistent fail-closed alarm for unknown submissions without order_id."""
        age = None
        try:
            ts = float(item.get("ts") or 0)
            if ts > 0:
                age = max(0.0, time.time() - ts)
        except (TypeError, ValueError):
            age = None
        age_s = f"{age:.0f}s" if age is not None else "n/a"
        print(
            f"[执行] ALARM {mkey} 无订单号的未知提交仍锁定（fail-closed，"
            f"age={age_s}）。核对：提交时间、开放订单、官方成交、官方持仓、本地 pending。"
            f"证据不足不得自动清除。人工核实后可写入 "
            f"{self._manual_clear_unknown_path().name}："
            f'{{"market_key":"{mkey}","confirm":true,"reason":"...","by":"..."}}'
        )
        try:
            self.persister.mark_critical()
        except Exception:
            pass


    def _restore_unknown_submissions_from_strategy(self) -> None:
        """Re-arm submitting locks for unknown place attempts restored from state."""
        saved = getattr(self.strategy, "_unknown_submissions_state", None) or {}
        if not isinstance(saved, dict):
            return
        for key, row in saved.items():
            mkey = str(key or "")
            if not mkey or not isinstance(row, dict):
                continue
            info = row.get("info") if isinstance(row.get("info"), dict) else {}
            info = dict(info)
            if not info.get("market_key"):
                info["market_key"] = mkey
            if not info.get("kind") and row.get("kind"):
                info["kind"] = row.get("kind")
            intent = row.get("intent")
            if isinstance(intent, dict):
                intent = order_intent_from_jsonable(intent)
            elif intent is not None and not hasattr(intent, "token_id"):
                intent = None
            # Old persisted rows without intent stay locked (intent=None).
            self._unknown_submissions()[mkey] = {
                "info": info,
                "intent": intent,
                "reason": str(row.get("reason") or "execution_result_unknown"),
                "ts": row.get("ts") or time.time(),
                "order_id": row.get("order_id"),
            }
            self._mark_order_submitting(mkey)
            if str(info.get("kind") or row.get("kind") or "") == "first_leg":
                self.strategy.note_first_leg_submitted(mkey)

    def _recheck_followup_intent(self, mkey: str, info: dict, intent):
        """Re-check a second-leg / unwind order against the current pending leg and inventory.

        The intent was generated from the book earlier in this evaluate. If the
        pending leg is gone, or the shares it refers to are no longer held (an
        earlier order for the same market already filled), do not send it.
        If less is held than requested, shrink to what is still held.
        Returns (intent, info) to send, or None to skip.
        """
        kind = str((info or {}).get("kind") or "")
        if kind not in ("second_leg", "unwind"):
            return intent, info
        # Defense in depth: refuse follow-ups when another submit already holds
        # this market (stale evaluate loops must not re-send second_leg/unwind).
        if mkey and (
            mkey in self._submitting_set()
            or mkey in self._unknown_submission_keys()
            or mkey in self._unconfirmed_market_keys()
            or mkey in self.fills.in_flight_market_keys()
        ):
            print(f"[执行] {mkey} {kind} 下单前复核未通过（市场仍有在途提交），本次不下单")
            return None
        from decimal import Decimal
        from dataclasses import replace as _dc_replace
        strat = self.strategy
        eps = Decimal("0.000001")
        try:
            size = Decimal(str(intent.size))
        except Exception:
            return intent, info
        pending = strat.state.pending.get(mkey)
        pos = strat.ledger.positions.get(mkey)

        def held(side):
            if pos is None or side not in ("Up", "Down"):
                return None
            return pos.up if side == "Up" else pos.down

        limit = None
        why = ""
        if pending is None:
            why = "挂单腿已不存在"
        elif kind == "second_leg":
            if getattr(pending, "unwind_only", False):
                why = "挂单腿已是只撤不补的超填余量"
            else:
                limit = pending.shares
                first = held(pending.filled_side)
                other = held(pending.other_side)
                if first is not None and other is not None:
                    room = first - other
                    if room < limit:
                        limit = room
        else:
            side = (info or {}).get("filled_side") or getattr(pending, "filled_side", None)
            h = held(side)
            limit = pending.shares if h is None else min(pending.shares, h)
        if not why:
            if limit is None or limit <= eps:
                why = "当前持仓已没有可补/可撤的份额"
            elif size > limit + eps:
                from order_guard import align_size
                new_size = align_size(limit, getattr(intent, "lot_size", None))
                if new_size <= 0 or new_size > limit + eps:
                    why = "当前持仓不足以按原数量下单"
                else:
                    print(
                        f"[执行] {mkey} {kind} 下单前复核：数量 {size} 超过当前挂单腿/持仓 {limit}，"
                        f"改为 {new_size}"
                    )
                    intent = _dc_replace(intent, size=float(new_size))
                    info = dict(info)
                    if "shares" in info:
                        info["shares"] = str(new_size)
        if why:
            print(f"[执行] {mkey} {kind} 下单前复核未通过（{why}），本次不下单")
            return None
        return intent, info

    def _dry_run_latency_sec(self) -> float:
        """Configured dry-run order latency in seconds; 0 means disabled."""
        if not cfg.dry_run:
            return 0.0
        try:
            value = float(getattr(cfg, "dry_run_order_latency_sec", 0.0) or 0.0)
        except (TypeError, ValueError):
            return 0.0
        return value if value > 0 else 0.0

    async def _dry_run_latency_wait(self) -> None:
        """Dry-run only: wait the configured latency before simulating a fill.

        The eval lock is released meanwhile so market WebSocket updates keep
        flowing into the book store; the executor then reads the book as it
        is after the wait. Same-market submissions stay serial because the
        caller has marked the market as submitting.
        """
        latency = self._dry_run_latency_sec()
        if latency <= 0:
            return
        lock = self._eval_lock
        depth = _EVAL_LOCK_DEPTH.get()
        released = depth > 0 and lock.locked()
        token = None
        if released:
            lock.release()
            token = _EVAL_LOCK_DEPTH.set(depth - 1)
        try:
            await asyncio.sleep(latency)
        finally:
            if released:
                await lock.acquire()
                if token is not None:
                    _EVAL_LOCK_DEPTH.reset(token)

    def _offload_enabled(self) -> bool:
        return bool(self.__dict__.get("_offload_blocking", False))

    async def _offload(self, fn, *args, **kwargs):
        """Run a slow sync network call off the event loop.

        When offloading is enabled (async runtime path), the eval lock is
        released while the worker thread runs, then re-acquired before the
        caller books the result. Callers must mark same-market submissions
        before calling so another evaluate cannot submit a duplicate order
        for the same market in the meantime.
        """
        if not self._offload_enabled():
            return fn(*args, **kwargs)
        lock = self._eval_lock
        depth = _EVAL_LOCK_DEPTH.get()
        released = depth > 0
        token = None
        if released:
            lock.release()
            token = _EVAL_LOCK_DEPTH.set(depth - 1)
        try:
            return await asyncio.to_thread(fn, *args, **kwargs)
        finally:
            if released:
                await lock.acquire()
                if token is not None:
                    _EVAL_LOCK_DEPTH.reset(token)

    async def _offload_bounded(self, label: str, timeout: float, fn, *args, **kwargs):
        """Await a network worker with a finite timeout; do not cancel the thread.

        Returns (completed, result). When completed is False the worker may still
        be running in the background; the caller must treat the outcome as
        unknown and must not release first-leg / submitting locks or classify
        the call as a hard rejection.
        """
        if not self._offload_enabled():
            return True, fn(*args, **kwargs)
        lock = self._eval_lock
        depth = _EVAL_LOCK_DEPTH.get()
        released = depth > 0
        token = None
        if released:
            lock.release()
            token = _EVAL_LOCK_DEPTH.set(depth - 1)
        try:
            loop = asyncio.get_running_loop()
            fut = loop.run_in_executor(
                None, functools.partial(fn, *args, **kwargs),
            )
            workers = self._chain_workers()
            workers[fut] = f"order:{label}"
            fut.add_done_callback(lambda f: workers.pop(f, None))
            done, _pending = await asyncio.wait({fut}, timeout=timeout)
            if fut not in done:
                print(
                    f"[执行] {label} 超过 {timeout:g}s 未返回，结果不明，"
                    f"保留市场锁，不当成拒单（后台线程仍可能完成，无法强制取消）"
                )
                # Hand the live future back so the caller can process a late
                # completion. Do not cancel the worker thread.
                return False, fut
            return True, fut.result()
        finally:
            if released:
                await lock.acquire()
                if token is not None:
                    _EVAL_LOCK_DEPTH.reset(token)


    def _note_order_submission(self, resp) -> None:
        """Count an order handed to the executor toward MAX_ORDERS_PER_MINUTE.

        Local pre-check rejections (precheck=True) never reach the exchange and
        are not counted. Rejected and zero-fill exchange responses are counted.
        """
        if isinstance(resp, dict) and resp.get("precheck") is True:
            return
        note = getattr(self.risk, "note_order_submitted", None)
        if callable(note):
            note()

    def _cancel_result_ok(self, order_id: str, result) -> bool:
        if not result or not isinstance(result, dict):
            return False
        if result.get("ok") is True:
            return True
        canceled = result.get("canceled")
        if canceled is not None:
            return str(order_id) in {str(x) for x in canceled}
        return False

    
    async def _resolve_missing_tracked_orders(self, snapshot_rows) -> None:
        """Resolve local non-terminal orders missing from the open-order snapshot.

        Query official order detail / fills; on success apply cumulative size and
        mark terminal. Query failure keeps the lock (fail-closed). matched/filled
        without a booked size does not terminalise or clear unknown.
        """
        from execution import open_order_as_dict, extract_official_fill_amounts
        from user_ws import _order_id_from

        snap_ids: set[str] = set()
        for raw in snapshot_rows or []:
            data = open_order_as_dict(raw) or (raw if isinstance(raw, dict) else None)
            if not isinstance(data, dict):
                continue
            oid = _order_id_from(data) or extract_order_id(data)
            if oid:
                snap_ids.add(str(oid))

        missing = [
            (str(oid), tracked)
            for oid, tracked in list(self.fills.orders.items())
            if tracked is not None and not tracked.terminal and str(oid) not in snap_ids
        ]
        if not missing:
            return

        fetcher = getattr(self.executor, "fetch_order_detail", None)
        fill_fetcher = getattr(self.executor, "fetch_official_fill_amounts", None)

        for oid, tracked in missing:
            detail = None
            if callable(fetcher):
                try:
                    detail = await asyncio.to_thread(fetcher, oid)
                except Exception as e:  # noqa: BLE001
                    print(f"[用户通道] 缺失订单 {oid} 查询详情失败，保持在途锁: {e}")
                    continue
            if detail is None:
                print(
                    f"[用户通道] 本地非终结订单 {oid} 不在开放快照中且无法查询详情，"
                    f"保持在途锁（fail-closed）"
                )
                continue
            data = open_order_as_dict(detail) or detail
            if not isinstance(data, dict):
                print(f"[用户通道] 订单 {oid} 详情无法解析，保持在途锁")
                continue
            if callable(fill_fetcher):
                try:
                    amounts = await asyncio.to_thread(
                        fill_fetcher, oid, getattr(tracked, "intent", None),
                    )
                except Exception:
                    amounts = None
                if isinstance(amounts, dict):
                    for k, v in amounts.items():
                        if v is not None and data.get(k) in (None, "", 0, "0"):
                            data[k] = v
            mkey = (getattr(tracked, "info", None) or {}).get("market_key")
            resolved = await self._apply_order_detail_resolution(oid, data, mkey=mkey)
            if resolved:
                print(
                    f"[用户通道] 断线期间订单 {oid} 已官方终结，解除在途锁"
                    + (f"（{mkey}）" if mkey else "")
                )
            else:
                status = str(
                    data.get("status") or data.get("order_status")
                    or data.get("orderStatus") or ""
                ).lower()
                tracked_now = self.fills.orders.get(oid)
                if tracked_now is not None and not tracked_now.terminal:
                    print(
                        f"[用户通道] 订单 {oid} 详情 status={status or 'n/a'} 仍非明确终结，"
                        f"保持在途锁"
                    )


    async def _apply_order_detail_resolution(self, oid: str, data: dict, mkey: str | None = None) -> bool:
        """Apply official order detail to a tracked order. Return True if terminalised.

        matched/filled/partial without booked size: do not terminalise (fail-closed).
        On terminal resolution, release unknown+submitting via _release_resolved_market_locks.
        """
        from user_ws import _TERMINAL_ORDER_STATUSES

        tracked_now = self.fills.orders.get(str(oid))
        if tracked_now is None:
            return False
        # Invalid numeric field (unparseable / negative / NaN / Inf) on the
        # official detail: result unknown. Do not book, reject, terminalise or
        # release locks; wait for a valid official detail.
        from user_ws import invalid_order_numeric_fields
        invalid = invalid_order_numeric_fields(data)
        if invalid:
            print(
                f"[用户通道] 订单 {oid} 详情含非法数值（{invalid}），结果未知，"
                f"不终结、不解锁，保持在途，等待有效官方详情"
                + (f"（{mkey}）" if mkey else "")
            )
            return False
        # Contradictory fields on the official detail (explicit zero size with a
        # positive size alias / share-side / cash amount, or disagreeing positive
        # size aliases): result unknown. Do not book, reject, terminalise or
        # release locks; wait for a consistent official detail.
        from execution import contradictory_order_fields
        conflict = contradictory_order_fields(data, getattr(tracked_now, "intent", None))
        if conflict:
            print(
                f"[用户通道] 订单 {oid} 详情字段互相矛盾（{conflict}），结果未知，"
                f"不入账、不拒单、不终结、不解锁，等待无矛盾的官方详情"
                + (f"（{mkey}）" if mkey else "")
            )
            return False
        deltas = self.fills.apply_rest_order(data)
        if deltas:
            self._book_user_deltas(deltas)
        tracked_now = self.fills.orders.get(str(oid))
        if tracked_now is None:
            return False
        status = str(
            data.get("status") or data.get("order_status") or data.get("orderStatus") or ""
        ).lower()
        detail_status_done = status in {
            "matched", "filled", "fully_filled", "confirmed",
            "canceled", "cancelled", "expired", "unmatched", "rejected",
            "invalid", "failed", "unfilled",
        }
        detail_fak = bool(getattr(getattr(tracked_now, "intent", None), "fak", False))
        filled_statuses = {
            "matched", "filled", "fully_filled", "confirmed",
            "partial", "partially_filled", "partial_fill",
        }
        terminal_unfilled = status in _TERMINAL_ORDER_STATUSES or status in {
            "unfilled", "canceled", "cancelled", "expired", "rejected",
            "invalid", "failed", "unmatched",
        }
        fully_matched = status in filled_statuses
        mkey = mkey or (tracked_now.info or {}).get("market_key")
        booked = float(getattr(tracked_now, "booked_size", 0) or 0)
        # Official size_matched / filled_size on the detail body (may be 0).
        from execution import _first_number
        explicit_matched = _first_number(
            data, ("size_matched", "sizeMatched", "matched_size", "filled_size"),
        )
        if fully_matched and booked <= 1e-12:
            print(
                f"[用户通道] 订单 {oid} status={status or 'n/a'} 但无成交数量，"
                f"不终结、不解锁，保持在途（fail-closed）"
                + (f"（{mkey}）" if mkey else "")
            )
            return False
        # canceled/cancelled/expired without an explicit matched size: may have
        # partial fills. Do not invent zero-fill reject / unlock / cooldown.
        cancel_like = status in {"canceled", "cancelled", "expired"}
        # Every zero-fill terminal status (not only canceled/expired) without an
        # explicit matched size may hide partial fills: do not invent a
        # zero-fill terminal / unlock.
        zero_fill_terminal_status = cancel_like or status in {
            "unmatched", "rejected", "invalid", "failed", "unfilled",
        }
        if zero_fill_terminal_status and explicit_matched is None and booked <= 1e-12:
            print(
                f"[用户通道] 订单 {oid} status={status or 'n/a'} 缺少成交数量，"
                f"不按零成交终结，保持在途（fail-closed）"
                + (f"（{mkey}）" if mkey else "")
            )
            return False
        if fully_matched or terminal_unfilled or (
            bool(getattr(tracked_now.intent, "fak", False))
            and booked > 1e-12
        ):
            # Only treat cancel-like as zero-fill terminal when size is explicitly 0
            # (or we already booked something and status is terminal).
            if cancel_like and booked <= 1e-12 and explicit_matched is not None and explicit_matched <= 1e-12:
                pass  # confirmed flat cancel
            if detail_status_done or (detail_fak and booked > 1e-12 and not cancel_like):
                self._note_order_final_done(str(oid), "official_detail_terminal")
                still_unconfirmed = any(
                    str(x.get("order_id") or "") == str(oid) for x in (self._unconfirmed_fills or [])
                )
                if still_unconfirmed:
                    # Amounts not booked yet: keep waiting, but remember it is done.
                    tracked_now = self.fills.orders.get(str(oid)) or tracked_now
            tracked_now.terminal = True
            if mkey:
                self._release_resolved_market_locks(str(mkey), ignore_order_id=str(oid))
            return True
        return False

    async def _recover_unknown_submissions_after_snapshot(self, snapshot_rows) -> None:
        """Try to lift unknown place locks using the fresh open-order snapshot.

        If an unknown submission's order_id appears in the snapshot, register a
        real fills tracker (rebuilding intent from persistence or the snapshot
        when possible). Only clear unknown/submitting after fills.orders[oid]
        exists. Missing intent that cannot be rebuilt keeps the lock and alarms.
        When the id is absent from the open snapshot, query official order detail
        directly (do not rely solely on fills.orders).
        Without an order_id: keep fail-closed (no auto clear).
        """
        from execution import open_order_as_dict
        from user_ws import _order_id_from

        unknowns = dict(self._unknown_submissions())
        if not unknowns:
            return
        snap_by_id: dict[str, dict] = {}
        for raw in snapshot_rows or []:
            data = open_order_as_dict(raw) or (raw if isinstance(raw, dict) else None)
            if not isinstance(data, dict):
                continue
            oid = _order_id_from(data) or extract_order_id(data)
            if oid:
                snap_by_id[str(oid)] = data
        executor = getattr(self, "executor", None)
        fetcher = getattr(executor, "fetch_order_detail", None) if executor is not None else None
        fill_fetcher = getattr(executor, "fetch_official_fill_amounts", None) if executor is not None else None
        for mkey, item in list(unknowns.items()):
            oid = item.get("order_id")
            info = item.get("info") if isinstance(item.get("info"), dict) else {}
            intent = item.get("intent")
            if oid and str(oid) in snap_by_id:
                data = snap_by_id[str(oid)]
                tracked = self.fills.orders.get(str(oid))
                if tracked is None:
                    if intent is None:
                        intent = self._intent_from_open_order_snapshot(data, info)
                    if intent is None:
                        print(
                            f"[执行] {mkey} 未知提交订单 {oid} 仍在开放快照中，"
                            f"但 intent 缺失且无法重建，保持锁定并报警"
                        )
                        try:
                            self.persister.mark_critical()
                        except Exception:
                            pass
                        continue
                    enriched = self._enrich_unknown_fill_info(info, intent, mkey)
                    if enriched is not None:
                        info = enriched
                    else:
                        # Still register tracking with best-effort info so the
                        # open order stays protected. Full info is required only
                        # before on_filled (checked when applying fill deltas).
                        info = dict(info or {})
                        info.setdefault("market_key", mkey)
                        if not info.get("kind") and getattr(intent, "kind", None):
                            info["kind"] = intent.kind
                        if info.get("shares") in (None, "") and intent is not None:
                            try:
                                info["shares"] = str(float(intent.size))
                            except (TypeError, ValueError):
                                pass
                        if info.get("price") in (None, "") and intent is not None:
                            try:
                                info["price"] = str(float(intent.price))
                            except (TypeError, ValueError):
                                pass
                        if info.get("fee") in (None, ""):
                            info["fee"] = "0"
                        print(
                            f"[执行] {mkey} 未知提交订单 {oid} info 不完整，"
                            f"先建立跟踪并保持锁定，待补齐后再入账"
                        )
                        try:
                            self.persister.mark_critical()
                        except Exception:
                            pass
                    item["info"] = info
                    item["intent"] = intent
                    self._unknown_submissions()[mkey] = item
                    self.fills.register(
                        str(oid), intent, info, booked_size=0.0,
                    )
                    item["intent"] = intent
                    self._unknown_submissions()[mkey] = item
                if self.fills.orders.get(str(oid)) is None:
                    print(f"[执行] {mkey} 未知提交订单 {oid} 注册跟踪失败，保持锁定")
                    continue
                deltas = self.fills.apply_rest_order(data)
                if deltas:
                    self._book_user_deltas(deltas)
                # Only clear protection after fills.orders[oid] is established.
                self._clear_unknown_submission(mkey)
                self._clear_order_submitting(mkey)
                print(f"[执行] {mkey} 未知提交已在开放订单快照中找回（{oid}），转入订单跟踪")
                continue
            if oid:
                detail = None
                if callable(fetcher):
                    try:
                        detail = await asyncio.to_thread(fetcher, str(oid))
                    except Exception as e:  # noqa: BLE001
                        print(
                            f"[执行] {mkey} 未知提交订单 {oid} 不在开放快照且查询详情失败，"
                            f"保持锁定: {e}"
                        )
                        continue
                if detail is None:
                    print(
                        f"[执行] {mkey} 未知提交订单 {oid} 不在开放快照且无法查询详情，"
                        f"保持锁定（fail-closed）"
                    )
                    continue
                data = open_order_as_dict(detail) or detail
                if not isinstance(data, dict):
                    print(f"[执行] {mkey} 订单 {oid} 详情无法解析，保持锁定")
                    continue
                if intent is None:
                    intent = self._intent_from_open_order_snapshot(data, info)
                if self.fills.orders.get(str(oid)) is None:
                    if intent is None:
                        print(
                            f"[执行] {mkey} 未知提交订单 {oid} intent 缺失且无法重建，"
                            f"保持锁定并报警"
                        )
                        try:
                            self.persister.mark_critical()
                        except Exception:
                            pass
                        continue
                    enriched = self._enrich_unknown_fill_info(info, intent, mkey)
                    if enriched is not None:
                        info = enriched
                    else:
                        # Still register tracking with best-effort info so the
                        # open order stays protected. Full info is required only
                        # before on_filled (checked when applying fill deltas).
                        info = dict(info or {})
                        info.setdefault("market_key", mkey)
                        if not info.get("kind") and getattr(intent, "kind", None):
                            info["kind"] = intent.kind
                        if info.get("shares") in (None, "") and intent is not None:
                            try:
                                info["shares"] = str(float(intent.size))
                            except (TypeError, ValueError):
                                pass
                        if info.get("price") in (None, "") and intent is not None:
                            try:
                                info["price"] = str(float(intent.price))
                            except (TypeError, ValueError):
                                pass
                        if info.get("fee") in (None, ""):
                            info["fee"] = "0"
                        print(
                            f"[执行] {mkey} 未知提交订单 {oid} info 不完整，"
                            f"先建立跟踪并保持锁定，待补齐后再入账"
                        )
                        try:
                            self.persister.mark_critical()
                        except Exception:
                            pass
                    item["info"] = info
                    item["intent"] = intent
                    self._unknown_submissions()[mkey] = item
                    self.fills.register(
                        str(oid), intent, info, booked_size=0.0,
                    )
                if self.fills.orders.get(str(oid)) is None:
                    print(f"[执行] {mkey} 订单 {oid} 注册跟踪失败，保持锁定")
                    continue
                if callable(fill_fetcher):
                    try:
                        amounts = await asyncio.to_thread(
                            fill_fetcher, str(oid), intent or item.get("intent"),
                        )
                    except Exception:
                        amounts = None
                    if isinstance(amounts, dict):
                        for k, v in amounts.items():
                            if v is not None and data.get(k) in (None, "", 0, "0"):
                                data[k] = v
                resolved = await self._apply_order_detail_resolution(str(oid), data, mkey=mkey)
                if resolved:
                    print(
                        f"[执行] {mkey} 未知提交订单 {oid} 已通过详情终结"
                    )
                continue
            # No order id: auto-clear only with official evidence after market end
            # (see _auto_clear_no_oid_unknowns); otherwise fail-closed + manual clear.
            await self._auto_clear_no_oid_unknowns(context="开放订单快照")
            if mkey not in self._unknown_submissions():
                continue
            self._alarm_no_oid_unknown(mkey, item)
            # Soft evidence: if local pending is gone AND exchange inventory for this
            # market is flat on the last reconcile snapshot, still do NOT auto-clear.
            # Only an explicit manual confirmation file may release the lock.
            cleared = self._consume_manual_clear_unknown(mkey)
            if cleared:
                print(
                    f"[执行] {mkey} 无订单号未知提交经人工确认解除："
                    f"{cleared.get('reason')} by={cleared.get('by') or 'n/a'}"
                )
                self._clear_unknown_submission(mkey)
                self._clear_order_submitting(mkey)
                try:
                    self.persister.mark_critical()
                except Exception:
                    pass
            continue


    @staticmethod
    def _market_key_end_unix(mkey: str) -> int | None:
        """Window end for a ledger key like sol-5m:1797265800, or None if unparseable."""
        try:
            from polymarket_arb_paper.markets import parse_market_key
            parsed = parse_market_key(str(mkey or ""))
        except Exception:
            parsed = None
        if not parsed:
            return None
        _asset, tf, start = parsed
        dur = {"5m": 300, "15m": 900}.get(str(tf))
        if dur is None:
            return None
        return int(start) + dur

    @staticmethod
    def _activity_row_ts(row: dict) -> float | None:
        from datetime import datetime
        for name in ("timestamp", "matched_at", "match_time", "created_at"):
            v = row.get(name)
            if v in (None, ""):
                continue
            if isinstance(v, datetime):
                try:
                    return v.timestamp()
                except Exception:
                    continue
            try:
                x = float(v)
                if x > 1e12:
                    x /= 1000.0
                return x
            except (TypeError, ValueError):
                pass
            try:
                return datetime.fromisoformat(str(v).replace("Z", "+00:00")).timestamp()
            except Exception:
                continue
        return None

    def _official_activity_contains_submission(self, mkey: str, item: dict, rows: list,
                                               tokens: dict) -> bool:
        """True when official TRADE rows may belong to this no-order-id submission.

        A trade counts when it is on this market's Up/Down token (or carries no
        token and cannot be excluded) and happened at/after the submission time
        (5s clock skew). A trade whose time cannot be read counts as possible.
        Non-trade activity (REDEEM/MERGE/...) is not a fill of the submission.
        """
        try:
            sub_ts = float(item.get("ts") or 0)
        except (TypeError, ValueError):
            sub_ts = 0.0
        tok_set = {str(tokens.get("Up") or ""), str(tokens.get("Down") or "")} - {""}
        for row in rows or []:
            if not isinstance(row, dict):
                return True
            typ = row.get("type")
            typ_s = str(getattr(typ, "value", typ) or "").upper()
            if typ_s and typ_s != "TRADE":
                continue
            asset = row.get("asset_id") or row.get("assetId") or row.get("token_id") or row.get("asset")
            if asset and tok_set and str(asset) not in tok_set:
                continue
            if sub_ts <= 0:
                return True
            t = self._activity_row_ts(row)
            if t is None or t >= sub_ts - 5.0:
                return True
        return False

    def _no_oid_auto_clear_decision(self, mkey: str, item: dict, sizes, rows,
                                    activity_ok: bool, now_ts: float | None = None) -> tuple[bool, str]:
        """Pure decision for a no-order-id unknown. Returns (clear, reason)."""
        if item.get("order_id"):
            return False, "has_order_id"
        end = self._market_key_end_unix(mkey)
        now = time.time() if now_ts is None else float(now_ts)
        if end is None or now <= end:
            return False, "market_not_ended"
        if not isinstance(sizes, dict):
            return False, "position_query_failed"
        if not activity_ok or not isinstance(rows, list):
            return False, "activity_query_failed"
        tm = (getattr(self.strategy.state, "token_map", None) or {}).get(mkey) or {}
        up_tok, down_tok = str(tm.get("Up") or ""), str(tm.get("Down") or "")
        if not up_tok or not down_tok:
            return False, "token_map_missing"
        eps = 1e-6

        def _sz(tok):
            v = sizes.get(tok, 0)
            try:
                x = float(v or 0)
            except (TypeError, ValueError):
                return None
            return x if math.isfinite(x) else None

        ex_up, ex_down = _sz(up_tok), _sz(down_tok)
        if ex_up is None or ex_down is None:
            return False, "position_unreadable"
        pos = self.strategy.ledger.positions.get(mkey)
        led_up = float(getattr(pos, "up", 0) or 0) if pos is not None else 0.0
        led_down = float(getattr(pos, "down", 0) or 0) if pos is not None else 0.0
        if abs(ex_up - led_up) <= eps and abs(ex_down - led_down) <= eps:
            return True, (
                f"case_b_exchange_matches_ledger up={ex_up:g}/{led_up:g} down={ex_down:g}/{led_down:g}"
            )
        if abs(ex_up) <= eps and abs(ex_down) <= eps:
            if not self._official_activity_contains_submission(mkey, item, rows, tm):
                return True, "case_a_exchange_flat_and_no_official_trade"
            return False, "exchange_flat_but_official_trade_present_and_ledger_differs"
        return False, (
            f"mismatch exchange up={ex_up:g} down={ex_down:g} ledger up={led_up:g} down={led_down:g}"
        )

    async def _auto_clear_no_oid_unknowns(self, *, context: str = "") -> list[str]:
        """Auto-release ended no-order-id unknowns with official evidence.

        Case A: exchange holding for the market is 0 and official activity has no
        trade for this submission. Case B: exchange holding equals the shares
        already booked in the ledger. Never books a fill or changes cash.
        Failed/incomplete queries, a market that has not ended, unknowns with an
        order id, and disagreeing evidence keep the lock. The manual
        confirmation path is untouched.
        """
        cleared: list[str] = []
        if cfg.dry_run:
            return cleared
        todo = [
            (k, v) for k, v in list(self._unknown_submissions().items())
            if isinstance(v, dict) and not v.get("order_id")
        ]
        if not todo:
            return cleared
        now = time.time()
        ended = []
        for k, v in todo:
            end = self._market_key_end_unix(k)
            if end is not None and now > end:
                ended.append((k, v))
        if not ended:
            return cleared
        executor = getattr(self, "executor", None)
        pos_fetcher = getattr(executor, "fetch_account_snapshot", None) if executor is not None else None
        act_fetcher = getattr(executor, "fetch_official_market_activity", None) if executor is not None else None
        if not callable(pos_fetcher) or not callable(act_fetcher):
            return cleared
        try:
            snap = await asyncio.to_thread(pos_fetcher)
        except Exception as e:  # noqa: BLE001
            print(f"[执行] 无订单号未知提交自动核对：持仓查询失败，保持锁定: {e}")
            return cleared
        sizes = None
        if isinstance(snap, tuple):
            sizes = snap[0] if len(snap) > 0 else None
        elif isinstance(snap, dict):
            sizes = snap
        if not isinstance(sizes, dict):
            print("[执行] 无订单号未知提交自动核对：持仓查询不完整，保持锁定")
            return cleared
        for mkey, item in ended:
            if mkey not in self._unknown_submissions():
                continue
            tm = (getattr(self.strategy.state, "token_map", None) or {}).get(mkey) or {}
            rows, ok = None, False
            try:
                res = await asyncio.to_thread(
                    act_fetcher, tm.get("condition_id"),
                    [t for t in (tm.get("Up"), tm.get("Down")) if t],
                )
                if isinstance(res, tuple) and len(res) == 2:
                    rows, ok = res
                    ok = bool(ok)
            except Exception as e:  # noqa: BLE001
                print(f"[执行] {mkey} 官方成交/活动查询失败，保持锁定: {e}")
                rows, ok = None, False
            clear, reason = self._no_oid_auto_clear_decision(mkey, item, sizes, rows, ok, now)
            if not clear:
                continue
            cash_before = self.strategy.ledger.cash
            self._clear_unknown_submission(mkey)
            if not self._market_has_unresolved_orders(mkey):
                self._clear_order_submitting(mkey)
            cleared.append(mkey)
            print(
                f"[执行] {mkey} 无订单号未知提交自动解除（{reason}{('，' + context) if context else ''}），"
                f"不补记成交、不改现金（现金 {cash_before}）"
            )
            try:
                self.persister.mark_critical()
            except Exception:
                pass
        return cleared


    def _maybe_release_stale_first_leg_locks(self) -> None:
        """Release persisted first-leg locks only with official flat evidence.

        Requires: no pending, no unconfirmed, no in-flight tracker orders for the
        market, exchange snapshot present and confirming flat inventory. Does NOT
        clear inside _pop_pending.
        """
        release = getattr(self.strategy, "maybe_release_first_leg_submitted", None)
        if not callable(release):
            return
        strat = self.strategy
        for key in list(getattr(strat, "_first_leg_submitted", set()) or set()):
            in_flight = key in self.fills.in_flight_market_keys()
            unconfirmed = key in self._unconfirmed_market_keys()
            unknown = key in self._unknown_submission_keys()
            submitting = key in self._submitting_set()
            released = release(
                key,
                has_in_flight_order=in_flight or unknown or submitting,
                has_unconfirmed=unconfirmed,
            )
            if released:
                print(f"[策略] {key} 第一腿锁已在官方核对后释放（无挂单腿/未确认/在途）")

    async def _resolve_canceled_leftover_order(self, oid: str, mkey: str | None = None) -> bool:
        """After a confirmed leftover cancel, resolve the order from official detail.

        The order is only terminalised by _apply_order_detail_resolution once the
        official detail proves the final matched size (and that size has been
        booked or fully moved to unconfirmed). Detail missing / failed / not
        provably final keeps the order non-terminal and the market locked.
        Returns True if the order was resolved terminal.
        """
        oid = str(oid or "")
        tracked = self.fills.orders.get(oid)
        if not oid or tracked is None:
            return False
        fetcher = getattr(self.executor, "fetch_order_detail", None)
        detail = None
        if callable(fetcher):
            try:
                detail = await asyncio.to_thread(fetcher, oid)
            except Exception as e:  # noqa: BLE001
                print(f"[用户通道] 撤单后查询订单 {oid} 详情失败，保持在途锁: {e}")
                detail = None
        from execution import open_order_as_dict
        data = open_order_as_dict(detail) if detail is not None else None
        if not isinstance(data, dict):
            if tracked.terminal and self._canceled_leftover_disposed(oid):
                return True
            tracked.terminal = False
            print(
                f"[用户通道] 残留入场单 {oid} 已撤销，但无法取得撤单后的官方详情，"
                f"不终结跟踪，保持市场锁，等待后续官方快照/详情核对最终成交"
                + (f"（{mkey}）" if mkey else "")
            )
            return False
        data = dict(data)
        from execution import _first_number as _exec_first_number
        explicit_final = _exec_first_number(
            data, ("size_matched", "sizeMatched", "matched_size", "filled_size"),
        )
        if explicit_final is None:
            # A canceled detail without an explicit matched size does not prove
            # the final fill (it could exceed what the snapshot showed).
            tracked.terminal = False
            print(
                f"[用户通道] 撤单后订单 {oid} 详情缺少最终成交数量，不终结跟踪，保持市场锁"
                + (f"（{mkey}）" if mkey else "")
            )
            return False
        fill_fetcher = getattr(self.executor, "fetch_official_fill_amounts", None)
        if callable(fill_fetcher):
            try:
                amounts = await asyncio.to_thread(fill_fetcher, oid, getattr(tracked, "intent", None))
            except Exception:
                amounts = None
            if isinstance(amounts, dict):
                for k, v in amounts.items():
                    if v is not None and data.get(k) in (None, "", 0, "0"):
                        data[k] = v
        mkey = mkey or (getattr(tracked, "info", None) or {}).get("market_key")
        try:
            resolved = await self._apply_order_detail_resolution(oid, data, mkey=mkey)
        except Exception as e:  # noqa: BLE001
            print(f"[用户通道] 撤单后订单 {oid} 详情处置异常（{type(e).__name__}: {e}），保持在途锁")
            resolved = False
        tracked_now = self.fills.orders.get(oid) or tracked
        disposed = self._canceled_leftover_disposed(oid)
        if resolved and tracked_now.terminal and disposed:
            return True
        if tracked_now.terminal and not disposed:
            tracked_now.terminal = False
        if not (tracked_now.terminal and disposed):
            print(
                f"[用户通道] 撤单后订单 {oid} 的最终成交尚未确认处置完，保持非终结与市场锁"
                + (f"（{mkey}）" if mkey else "")
            )
            return False
        return True

    def _canceled_leftover_disposed(self, oid: str) -> bool:
        """True when every officially observed matched size is booked or unconfirmed."""
        tracked = self.fills.orders.get(str(oid))
        if tracked is None:
            return False
        observed = self._as_float(getattr(tracked, "booked_size", 0.0))
        ledger = self._as_float(getattr(tracked, "ledger_booked_size", 0.0))
        if ledger + 1e-9 >= observed:
            return True
        for item in self._unconfirmed_fills or []:
            if str(item.get("order_id") or "") != str(oid):
                continue
            target = self._as_float(item.get("filled_size"))
            if target + 1e-9 >= observed:
                return True
        return False

    async def _adopt_official_open_orders(self, rows, *, cancel_leftover: bool) -> None:
        """Adopt official in-flight orders so a restart does not ignore or duplicate them."""
        async with self._eval_lock:
            adopted = adopt_open_entry_orders(
                rows, strategy=self.strategy, markets=self.markets, tracker=self.fills,
            )
            for item in adopted:
                self._book_user_deltas(item.get("deltas") or [])
                key = item.get("market_key")
                kind = item.get("kind")
                matched = float(item.get("size_matched") or 0.0)
                if key and kind == "first_leg" and matched > 0:
                    self.strategy.note_first_leg_submitted(key)
            cancel_fn = getattr(self.executor, "cancel_order", None)
            if cancel_leftover:
                for item in adopted:
                    if not item.get("should_cancel"):
                        continue
                    oid = item.get("order_id")
                    if not oid:
                        continue
                    if not callable(cancel_fn):
                        print("[用户通道] 官方入场挂单仍在，但执行器没有可用的撤单接口，该市场先跳过，等待成交或交易所取消")
                        continue
                    try:
                        result = await asyncio.to_thread(cancel_fn, oid)
                    except Exception as e:  # noqa: BLE001
                        print(f"[用户通道] 撤销残留入场单失败，该市场先跳过: {e}")
                        continue
                    if self._cancel_result_ok(oid, result):
                        print(f"[用户通道] 已撤销残留入场单（{item.get('kind')}）")
                        # Do NOT terminalise here. Between the snapshot and the
                        # cancel completing the order may have matched more; the
                        # cancel ack carries no final size_matched. Re-query the
                        # official detail and resolve from its final
                        # size_matched/status. If that cannot be proven, the
                        # order stays non-terminal (market locked) so a later
                        # snapshot / detail / user event can still deliver it.
                        await self._resolve_canceled_leftover_order(str(oid), item.get("market_key"))
                    else:
                        print("[用户通道] 残留入场单未能确认撤销，该市场先跳过，以免再开一笔")
        if adopted:
            self.persister.mark_critical()
        await self._flush_persister(force=False)

    def _account_snapshot_required(self) -> bool:
        return callable(getattr(self.executor, "fetch_account_snapshot", None))

    def _maybe_clear_snapshot_fail_closed(self) -> None:
        """Lift only the snapshot-unavailable fail_closed once both are done.

        A later complete open-order snapshot is not enough by itself when an
        official inventory reconcile is still required. Other fail_closed
        reasons are left in place.
        """
        if not self._open_orders_snapshot_ok:
            return
        if self._account_snapshot_required() and not self._reconcile_finished:
            return
        clear = getattr(self.strategy, "clear_fail_closed", None)
        if callable(clear):
            clear(OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK)

    def _maybe_arm_evaluate(self) -> bool:
        """Allow evaluate only after a successful open-order snapshot.

        Live also waits for the first official inventory reconcile when a
        snapshot fetcher exists. A sizes=None fail-closed reconcile still
        counts as finished. When both are done, only the snapshot-unavailable
        fail_closed reason is lifted. Returns True if evaluate just became
        allowed.
        """
        if cfg.dry_run:
            was = self._evaluate_ready
            self._evaluate_ready = True
            return not was
        if not self._open_orders_snapshot_ok:
            return False
        if self._account_snapshot_required() and not self._reconcile_finished:
            return False
        self._maybe_clear_snapshot_fail_closed()
        was = self._evaluate_ready
        self._evaluate_ready = True
        return not was

    def _mark_open_orders_snapshot_failed(self, reason: str, *, seq: int | None = None) -> None:
        """Keep evaluate blocked and stop new second legs until a later snapshot.

        A stale in-flight failure is ignored if a newer snapshot result has
        already been applied, so it cannot overwrite a newer success or latch
        fail_closed from an outdated error.
        """
        if seq is not None and seq < self._open_orders_snapshot_applied_seq:
            return
        if (
            seq is not None
            and seq == self._open_orders_snapshot_applied_seq
            and self._open_orders_snapshot_ok
        ):
            return
        if seq is not None:
            self._open_orders_snapshot_applied_seq = seq
        self._open_orders_snapshot_ok = False
        self._evaluate_ready = False
        self.strategy.fail_closed(OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK)
        block = getattr(self.strategy, "block_new_second_legs", None)
        if callable(block):
            block(OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK)

    def _mark_open_orders_snapshot_ok(self, *, seq: int | None = None) -> None:
        """Record a complete snapshot; lift only the snapshot-unknown second-leg block.

        The snapshot-unavailable fail_closed reason is lifted only when
        evaluate can also be armed, i.e. after reconcile has finished if a
        reconcile is required.
        """
        if seq is not None and seq < self._open_orders_snapshot_applied_seq:
            return
        if seq is not None:
            self._open_orders_snapshot_applied_seq = seq
        self._open_orders_snapshot_ok = True
        self._open_orders_snapshot_ever_ok = True
        clear = getattr(self.strategy, "clear_second_leg_block", None)
        if callable(clear):
            clear(OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK)
        self._maybe_clear_snapshot_fail_closed()

    async def _ensure_open_orders_snapshot(self, *, cancel_leftover: bool, context: str) -> bool:
        """Adopt a complete paginated open-order snapshot, or fail closed.

        Snapshot calls are serialized so two cannot run at once. Until this
        process has had its first successful snapshot, leftover entry orders
        are canceled as startup recovery even if the caller passed
        cancel_leftover=False. A complete empty list is success (nothing to
        adopt). Incomplete paging or a missing fetcher does not start new
        first legs, keeps evaluate blocked, and blocks new second legs until
        a later snapshot succeeds. A later complete snapshot lifts only the
        snapshot-unavailable fail_closed reason, and only after reconcile has
        also finished. A stale in-flight failure does not overwrite a newer
        success.
        """
        async with self._open_orders_snapshot_lock:
            return await self._run_open_orders_snapshot(
                cancel_leftover=cancel_leftover, context=context,
            )

    async def _run_open_orders_snapshot(self, *, cancel_leftover: bool, context: str) -> bool:
        if not self._open_orders_snapshot_ever_ok:
            cancel_leftover = True
        self._last_open_orders_snapshot_try = time.time()
        self._open_orders_snapshot_seq += 1
        seq = self._open_orders_snapshot_seq
        fetcher = getattr(self.executor, "fetch_open_orders", None)
        if not callable(fetcher):
            reason = f"{context}时执行器没有 fetch_open_orders，无法取得完整未完成订单快照"
            print(f"[用户通道] {reason}")
            self._mark_open_orders_snapshot_failed(reason, seq=seq)
            return False
        snapshot, err = await asyncio.to_thread(
            fetch_complete_open_orders, fetcher, attempts=3, sleep_sec=1.0,
        )
        if snapshot is None:
            reason = f"{context}时无法取得完整未完成订单快照（{err}）"
            print(f"[用户通道] {reason}，停机闭合，不开第一腿")
            self._mark_open_orders_snapshot_failed(reason, seq=seq)
            return False
        await self._adopt_official_open_orders(snapshot, cancel_leftover=cancel_leftover)
        await self._resolve_missing_tracked_orders(snapshot)
        await self._recover_unknown_submissions_after_snapshot(snapshot)
        self._maybe_release_stale_first_leg_locks()
        self._mark_open_orders_snapshot_ok(seq=seq)
        return True

    async def _on_user_reconnect(self) -> None:
        """Official recovery: after connect or reconnect, refresh open orders.

        The user-channel hook runs after every subscribe, including the first
        connect. Until this process has had its first successful snapshot,
        leftover entry orders are canceled as startup recovery. Later
        reconnects keep cancel_leftover=False so in-process working orders
        are not canceled.
        """
        if self._open_orders_snapshot_ever_ok:
            await self._ensure_open_orders_snapshot(cancel_leftover=False, context="重连")
        else:
            await self._ensure_open_orders_snapshot(cancel_leftover=True, context="启动")
        if self._maybe_arm_evaluate():
            await self.evaluate()

    async def request_eval(self, trigger: str) -> None:
        if self.stop.is_set():
            # Stopping (e.g. consecutive-error breaker): do not schedule evaluation.
            return
        self._pending_trigger = trigger
        if not self._evaluate_ready:
            return
        if self._eval_scheduled:
            return
        self._eval_scheduled = True

        async def _run() -> None:
            try:
                await asyncio.sleep(EVAL_DEBOUNCE_SEC)
                self._eval_scheduled = False
                await self.evaluate()
            except Exception:
                self._eval_scheduled = False
                raise

        self._spawn_bg(_run())

    async def refresh_markets(self, now_ts: int) -> None:
        found = await asyncio.to_thread(discover_current_and_next, now_ts)
        if found:
            self.markets = found
        wanted = tokens_for_markets(self.markets.values())
        self.feed.set_wanted(wanted)
        if self.feed.connected:
            await self.feed.resync()

    async def resync_rest(self, *, evaluate: bool = True) -> None:
        tokens = tokens_for_markets(
            [m for m in self.markets.values() if m.end_unix > int(time.time())] or self.markets.values()
        )
        if not tokens:
            return

        async def _one(token: str):
            return token, await asyncio.to_thread(self.store.ingest_rest_token, token)

        results = await asyncio.gather(*[_one(t) for t in tokens], return_exceptions=True)
        for item in results:
            if isinstance(item, Exception):
                print(f"[盘口] REST 兜底失败: {item}")
                continue
            token, book = item
            if book is None and self.store.last_error:
                print(f"[盘口] {self.store.last_error}")
        if evaluate and self._evaluate_ready:
            await self.evaluate()


    async def _flush_persister(self, *, force: bool = False) -> None:
        """Flush state; persist errors are logged and counted, not left uncaught."""
        try:
            await self.persister.flush(force=force)
        except Exception:
            self.consecutive_errors += 1
            print(f"[错误] 持久化失败，连续第 {self.consecutive_errors} 次：")
            traceback.print_exc()
            if self.consecutive_errors >= cfg.max_consecutive_errors:
                print("连续报错达到熔断上限，程序退出。挂单腿状态已保存，排查后重启会恢复。")
                self.stop.set()

    def _important_snapshot(self) -> dict:
        # Compare ledger+pending directly. Avoid json.dumps on the evaluate path.
        return self.strategy.important_state()

    async def _add_leftover_resolutions(self, resolutions: dict) -> None:
        """Fill official 1/0 results for held/chain-op markets outside self.markets."""
        strat = self.strategy
        known = getattr(strat, "_official_resolutions", None) or {}
        missing_fn = getattr(strat, "chain_resolution_keys_missing", None)
        if not callable(missing_fn):
            return
        live_keys = {m.key() for m in self.markets.values()}
        now_ts = int(time.time())
        for key in missing_fn():
            if key in known and known[key] is not None:
                resolutions.setdefault(key, tuple(known[key]))
                continue
            if key in resolutions and key in live_keys:
                rec = resolutions[key]
                if strat._official_winner(rec[0], rec[1]):
                    continue
            if key in live_keys and key in resolutions:
                continue
            try:
                start = int(str(key).rsplit(":", 1)[1])
            except Exception:
                start = None
            if start is not None and start > now_ts:
                continue
            try:
                market = await self._offload_no_lock(refresh_resolution_for_key, key)
            except Exception as e:  # noqa: BLE001
                print(f"[对账] {key} 重取官方结果失败: {e}")
                continue
            prices = getattr(market, "outcome_prices", None)
            outcomes = getattr(market, "outcomes", None)
            if not prices or len(prices) < 2:
                continue
            up_p, down_p = prices[0], prices[1]
            if outcomes and len(outcomes) >= 2:
                names = [str(x) for x in outcomes[:2]]
                if names == ["Down", "Up"]:
                    up_p, down_p = prices[1], prices[0]
                elif names != ["Up", "Down"]:
                    continue
            resolutions[key] = (up_p, down_p)

    async def _reconcile_exchange_now(self, now_ts: float | None = None) -> None:
        """Pull an official inventory snapshot and align the shadow book.

        Used at startup and on the periodic/early-reconcile path. Does not
        invent costs or overwrite ledger cash. Live only.
        """
        if cfg.dry_run:
            return
        fetcher = getattr(self.executor, "fetch_account_snapshot", None)
        if not callable(fetcher):
            return
        t = time.time() if now_ts is None else now_ts
        try:
            snap = await asyncio.to_thread(fetcher)
            sizes = cash = None
            marks = {}
            if isinstance(snap, tuple):
                sizes = snap[0] if len(snap) > 0 else None
                cash = snap[1] if len(snap) > 1 else None
                if len(snap) > 2 and isinstance(snap[2], dict):
                    marks = snap[2]
            token_prices = {tok: rec.get("price") for tok, rec in marks.items() if isinstance(rec, dict)}
            token_values = {tok: rec.get("value") for tok, rec in marks.items() if isinstance(rec, dict)}
            resolutions = {}
            for m in self.markets.values():
                if m.outcome_prices and len(m.outcome_prices) >= 2:
                    resolutions[m.key()] = (m.outcome_prices[0], m.outcome_prices[1])
            # self.markets only holds the current/next windows. Ledger or
            # chain-op markets that already left the live set need their own
            # official result lookup, otherwise reconcile reports
            # 「官方结果未到 1/0」 forever for them.
            await self._add_leftover_resolutions(resolutions)
            official_costs = None
            if sizes is not None:
                cost_fetcher = getattr(self.executor, "fetch_official_inventory_costs", None)
                if callable(cost_fetcher):
                    try:
                        official_costs = await asyncio.to_thread(cost_fetcher, sizes)
                    except Exception as e:  # noqa: BLE001
                        print(f"[对账] 查询官方成交成本失败，当作查不到: {e}")
                        official_costs = None
            async with self._eval_lock:
                msgs = apply_exchange_snapshot(
                    self.strategy, sizes, cash, official_costs=official_costs,
                    now_ts=t, resolutions=resolutions,
                    token_prices=token_prices, token_values=token_values,
                    in_flight_keys=self.fills.in_flight_market_keys(),
                    markets=self.markets,
                )
                if sizes is not None:
                    release = getattr(self.reject_guard, "release_balance_halts_after_reconcile", None)
                    if callable(release):
                        freed = release(
                            cash=cash, token_sizes=sizes,
                            fee_estimator=self._estimate_buy_fee_for_halt,
                            reserved_cash=getattr(self.strategy, "_reserved_cash", None),
                        )
                        if freed:
                            print(
                                f"[对账] 余额已恢复，解除 {len(freed)} 条余额不足的停手记录，"
                                f"同数量订单可以重试"
                            )
                    # Allowance-only halts are never lifted by balance recovery.
                    self._maybe_release_allowance_after_check()
            for msg in msgs:
                print(msg)
            self._last_reconcile = t
            # Periodic pass: ended no-order-id unknowns may auto-clear on official
            # evidence so settlement of that market is no longer held by them.
            try:
                await self._auto_clear_no_oid_unknowns(context="周期对账")
            except Exception as e:  # noqa: BLE001
                print(f"[执行] 无订单号未知提交自动核对异常，保持锁定: {e}")
            # sizes is None fail-closes inside apply_exchange_snapshot; that
            # still counts as the first reconcile having finished, but
            # evaluate stays blocked until a complete open-order snapshot.
            self._reconcile_finished = True
            self._maybe_arm_evaluate()
        except Exception as e:  # noqa: BLE001
            print(f"[对账] 失败（下一周期重试）: {e}")

    async def evaluate(self) -> None:
        if self.stop.is_set():
            # Stopping (e.g. consecutive-error breaker): do not evaluate again.
            return
        important = False
        hash_changed = False
        self._offload_blocking = True
        await self._eval_lock.acquire()
        depth_token = _EVAL_LOCK_DEPTH.set(_EVAL_LOCK_DEPTH.get() + 1)
        try:
            before = self._important_snapshot()
            hash_before = dict(self.strategy.state.last_hash)
            try:
                await self._evaluate_locked()
                self.consecutive_errors = 0
            except Exception:
                self.consecutive_errors += 1
                print(f"[错误] 连续第 {self.consecutive_errors} 次：")
                traceback.print_exc()
                if self.consecutive_errors >= cfg.max_consecutive_errors:
                    print("连续报错达到熔断上限，程序退出。挂单腿状态已保存，排查后重启会恢复。")
                    self.stop.set()
            important = self._important_snapshot() != before
            hash_changed = self.strategy.state.last_hash != hash_before
        finally:
            if _EVAL_LOCK_DEPTH.get() > 0:
                _EVAL_LOCK_DEPTH.reset(depth_token)
                if self._eval_lock.locked():
                    self._eval_lock.release()
        # Chain merge/redeem jobs queued during evaluate run after the eval
        # lock is released, in a worker thread.
        if getattr(self.strategy, "_deferred_chain_jobs", None):
            await self._run_deferred_chain_jobs()
        if important:
            self.persister.mark_critical()
        elif hash_changed:
            self.persister.mark_idle()
        await self._flush_persister(force=False)

    def _collect_marks(self) -> dict:
        grouped = {}
        for market in self.markets.values():
            grouped[market.key()] = {
                "Up": self.store.get(market.up_token),
                "Down": self.store.get(market.down_token),
            }
        return marks_from_books(grouped)

    async def _evaluate_locked(self) -> None:
        now_ts = int(time.time())
        defer_chain = self._offload_enabled() and not cfg.dry_run
        if defer_chain:
            self.strategy._defer_chain_ops = True
        try:
            await self._retry_unconfirmed_fills_async()
            self.strategy.set_marks(self._collect_marks())
            if self.strategy.merge_paired_inventory():
                self.risk.reconcile(self.strategy)
            await self._evaluate_markets_and_settlement(now_ts)
            self._maybe_release_stale_first_leg_locks()
        finally:
            if defer_chain:
                self.strategy._defer_chain_ops = False

    async def _evaluate_markets_and_settlement(self, now_ts: int) -> None:
        live = [m for m in self.markets.values() if m.end_unix > now_ts]
        for market in live:
            # Recompute in-flight per market so a stale loop that started before
            # another evaluate claimed market B cannot re-process B.
            if market.key() in self._in_flight_market_keys_now():
                continue
            up = self.store.get(market.up_token)
            down = self.store.get(market.down_token)
            if up is None or down is None:
                continue
            side = stale_side(up, down, now_ts)
            if side is not None:
                key = market.key()
                last = self.stale_warned.get(key, 0)
                if now_ts - last >= 60:
                    print(f"[盘口] {key} 报价过期（{side} 超过 {BOOK_STALE_SEC}s），跳过")
                    self.stale_warned[key] = now_ts
                continue

            intents = self.strategy.on_books(market, up, down, now_ts)
            for intent, info in intents:
                allowed, skip_reason = self.reject_guard.allow(info, intent)
                if not allowed:
                    if self.reject_guard.should_log_skip(info, intent):
                        print(f"[执行] 硬拒绝后停手/退避，暂不重试：{skip_reason}")
                    continue
                prepared, err = prepare_order(
                    intent,
                    tick_size=getattr(market, "tick_size", None),
                    min_order_size=getattr(market, "min_order_size", None),
                )
                if err:
                    print(f"[执行] {err}")
                    self.reject_guard.remember(info, intent, err)
                    self.strategy.on_rejected(info, intent, reason=err)
                    continue
                intent = prepared
                if "shares" in info:
                    info = dict(info)
                    info["shares"] = str(intent.size)
                try:
                    self.risk.check(intent, kind=info.get("kind"))
                    mkey = str(info.get("market_key") or market.key())
                    checked = self._recheck_followup_intent(mkey, info, intent)
                    if checked is None:
                        continue
                    intent, info = checked
                    # Atomic claim: check fills/unconfirmed/submitting and mark
                    # with no await between. note_first_leg_submitted only after
                    # a successful claim so a failed claim cannot leave a lock.
                    if not self._claim_order_submitting(mkey):
                        print(f"[执行] {mkey} 提交前发现已有在途，跳过本次下单")
                        continue
                    if info.get("kind") == "first_leg":
                        self.strategy.note_first_leg_submitted(mkey)
                    # hold_submitting=True: finally clears after a normal finish.
                    # Timeout / unknown result sets it False so the mark stays.
                    hold_submitting = True
                    try:
                        # Slow network call runs in a worker thread; the eval
                        # lock is released meanwhile so user-channel fills,
                        # other markets and the stop flow are not stalled.
                        # Same-market submissions stay serial via claim.
                        if cfg.dry_run:
                            await self._dry_run_latency_wait()
                        ok, resp = await self._offload_bounded(
                            "place_limit_order",
                            self.ORDER_SUBMIT_TIMEOUT_SEC,
                            self.executor.place_limit_order,
                            intent,
                        )
                        if not ok:
                            # Timeout: order may already be live. Keep the
                            # submitting mark and first-leg lock; do not
                            # reject. Arm a late handler for the worker
                            # future (resp). finally must NOT clear here.
                            hold_submitting = False
                            self._arm_late_place_result(mkey, info, intent, resp)
                            continue
                    except BaseException as submit_exc:
                        # The request may have reached the exchange before failing.
                        # Keep submitting / first-leg locks; record unknown; do
                        # not on_rejected or enter ordinary cooldown retry.
                        hold_submitting = False
                        if isinstance(submit_exc, Exception):
                            self._note_order_submission(None)
                            self._record_unknown_submission(
                                mkey, info, intent,
                                f"execution_result_unknown: {submit_exc}",
                            )
                            print(f"[执行错误] {mkey} 结果未知，保持锁: {submit_exc}")
                            continue
                        raise
                    try:
                        keep = await self._handle_place_response(mkey, info, intent, resp)
                        if keep:
                            hold_submitting = False
                    finally:
                        if hold_submitting:
                            hold_submitting = False
                            if mkey not in self._unknown_submission_keys():
                                self._clear_order_submitting(mkey)
                except RiskBreach as e:
                    print(f"[风控拦截] {e}")
                    self.strategy.on_rejected(info, intent, reason=f"风控拦截: {e}")
                except Exception as e:
                    print(f"[执行错误] {e}")
                    mkey_err = str((info or {}).get("market_key") or market.key())
                    if mkey_err in self._unknown_submission_keys():
                        print(f"[执行] {mkey_err} 已处于结果未知锁，跳过拒单路径")
                    else:
                        self.reject_guard.remember(info, intent, str(e))
                        self.strategy.on_rejected(info, intent, reason=str(e))

        # 影子账本结算：按官方 outcomePrices 记账。
        # dry-run 这是唯一兑付路径；实盘由平台自动兑付，这里只同步影子账本，不发链上交易。
        # 只有真正按 1/0 结算成功（或仓位已平）才记入 settled_keys，否则下次重试。
        # Snapshot the market objects by key. Order placement and resolution
        # refreshes above and below await, and a market refresh can replace
        # self.markets meanwhile; looking the key up again in the live list
        # could then raise StopIteration. Use the saved object instead.
        known_markets = {m.key(): m for m in self.markets.values()}
        for key, pos in list(self.strategy.ledger.positions.items()):
            if key in self.settled_keys:
                continue
            market = known_markets.get(key)
            if market is not None:
                if now_ts <= market.end_unix + SETTLE_GRACE_SEC:
                    continue
                if not market.outcome_prices:
                    try:
                        market = await self._offload(refresh_resolution_for_key, key)
                    except Exception as e:
                        print(f"[结算] {key} 重取失败: {e}")
                        continue
            else:
                try:
                    market = await self._offload(refresh_resolution_for_key, key)
                except Exception as e:
                    print(f"[结算] {key} 重取失败: {e}")
                    continue
                if now_ts <= market.end_unix + SETTLE_GRACE_SEC:
                    continue
            if not market or not market.outcome_prices:
                continue
            note_res = getattr(self.strategy, "note_official_resolutions", None)
            if len(market.outcome_prices) >= 2 and callable(note_res):
                note_res(
                    {key: (market.outcome_prices[0], market.outcome_prices[1])}
                )
            # Re-check right before settling: the loop above awaited network
            # calls, and an order for this market may have been submitted, or a
            # fill may be waiting for user-channel / official-amount
            # confirmation, meanwhile. Settling now would clear the position
            # and mark the market settled, and a late fill would then be booked
            # back into a market that settlement never revisits.
            block = self._settlement_block_reason(key)
            if block:
                print(f"[结算] {key} 仍有在途订单/未确认成交/未完成链上操作（{block}），本轮不结算")
                continue
            events = self.strategy.settle_market(market)
            leftover = self.strategy.ledger.positions.get(key)
            # Judge completion by the position being really cleared, not by
            # events: a failed redeem that wrote off the loser returns
            # expire_losing_zero while the winner is still held, and that market
            # must be retried. Do not treat events-with-unchanged-leftover
            # as completion: that compatibility branch could mark settled
            # while inventory remained.
            cleared = leftover is None or leftover.is_flat()
            if cleared:
                self.settled_keys.add(key)
                self.risk.reconcile(self.strategy)
            else:
                print(f"[结算] {key} 仓位未清空或官方价格还不是 1/0，稍后重试")

    def _order_has_fill_evidence(self, order_id) -> bool:
        oid = str(order_id or "")
        if not oid:
            return False
        tracked = self.fills.orders.get(oid)
        if tracked is not None:
            try:
                if float(tracked.booked_size or 0.0) > 0 or float(tracked.ledger_booked_size or 0.0) > 0:
                    return True
            except (TypeError, ValueError):
                return True
        finder = getattr(self, "_find_unconfirmed_for_order", None)
        if callable(finder) and finder(oid) is not None:
            return True
        return False

    def _fak_zero_fill_replay_found_fill(self, order_id, intent, info, mkey) -> bool:
        """FAK zero-fill response: register, replay early user events, see if it filled.

        Returns True when the replay (or an earlier booking) shows a fill or a
        pending unconfirmed fill, or a user event for the order was buffered but
        produced no usable delta yet. Only when nothing indicates a fill may the
        caller reject as zero fill and release the first-leg lock.
        """
        oid = str(order_id)
        buffered_before = oid in getattr(self.fills, "_unknown_order_events", {})
        already = self._order_has_fill_evidence(oid)
        self.fills.register(oid, intent, info, booked_size=0.0)
        replay = getattr(self.fills, "replay_buffered_order_events", None)
        early = replay(oid) if callable(replay) else []
        if early:
            self._book_user_deltas(early)
        found = already or self._order_has_fill_evidence(oid)
        if not found and buffered_before and not early:
            found = True
        if found:
            print(
                "[执行] FAK 响应为零成交，但用户通道已有该订单的成交事件，已重放并保留在途状态，"
                "不按零成交拒单"
            )
            return True
        tracked = self.fills.orders.get(oid)
        if tracked is not None:
            # Confirmed no fill: the FAK is finished, stop tracking it.
            tracked.terminal = True
        return False

    def _late_place_pending(self) -> dict:
        pending = self.__dict__.get("_late_place_results")
        if pending is None:
            pending = {}
            self.__dict__["_late_place_results"] = pending
        return pending

    def _arm_late_place_result(self, mkey: str, info, intent, fut) -> None:
        """Keep submitting locks and process a timed-out place_limit_order later.

        The worker thread cannot be cancelled. When its future completes, run
        the normal place-response path on the event loop. Until then the market
        stays in _submitting_set so evaluate will not send another order.
        """
        mkey = str(mkey or "")
        if not mkey:
            return
        if fut is None or not asyncio.isfuture(fut):
            print(
                f"[执行] {mkey} 下单超时且无可用后台 future，"
                f"保持提交锁与第一腿锁，结果记为不明（不当成拒单）"
            )
            return
        pending = self._late_place_pending()
        if mkey in pending:
            print(f"[执行] {mkey} 已有超时下单在等待结果，忽略重复挂接")
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            print(f"[执行] {mkey} 下单超时后无法挂接迟到处理（无事件循环），保持提交锁")
            return
        pending[mkey] = {"info": info, "intent": intent, "fut": fut}
        task = loop.create_task(self._await_late_place_result(mkey, info, intent, fut))
        pending[mkey]["task"] = task
        print(f"[执行] {mkey} 下单超时，已挂接迟到结果处理，保持提交锁")

    async def _await_late_place_result(self, mkey: str, info, intent, fut) -> None:
        """Await a timed-out place future and book/reject via the normal path."""
        try:
            try:
                resp = await fut
            except Exception as e:  # noqa: BLE001
                print(
                    f"[执行] {mkey} 超时后的下单结果仍无法确认（{e}），"
                    f"保持提交锁与第一腿锁，不当成拒单"
                )
                self._record_unknown_submission(
                    mkey, info, intent, f"execution_result_unknown: {e}",
                )
                return
            self._offload_blocking = True
            await self._eval_lock.acquire()
            depth_token = _EVAL_LOCK_DEPTH.set(_EVAL_LOCK_DEPTH.get() + 1)
            try:
                keep = await self._handle_place_response(mkey, info, intent, resp)
                if keep or mkey in self._unknown_submission_keys():
                    # Unknown result: leave submitting marked.
                    return
                # Unconfirmed holds via _unconfirmed_market_keys; resting via fills.
                self._clear_order_submitting(mkey)
                if (
                    mkey not in self._unconfirmed_market_keys()
                    and mkey not in self.fills.in_flight_market_keys()
                    and not self.strategy.has_open_first_leg_risk(mkey)
                    and mkey not in self._unknown_submission_keys()
                ):
                    pass
            finally:
                if _EVAL_LOCK_DEPTH.get() > 0:
                    _EVAL_LOCK_DEPTH.reset(depth_token)
                    if self._eval_lock.locked():
                        self._eval_lock.release()
        finally:
            self._late_place_pending().pop(str(mkey), None)

    async def _handle_place_response(self, mkey: str, info, intent, resp) -> bool:
        """Interpret a place_limit_order response and book, defer, or reject.

        Returns True when the caller must KEEP the submitting mark (unknown
        result / still resolving). Returns False when the caller may clear it
        (fill booked, deferred to unconfirmed, resting registered, or definite
        reject). Place-timeout late handlers also honor this return value.

        Fill-amount timeout defers to unconfirmed (which blocks the market).
        """
        self._note_order_submission(resp)
        # Network-unknown / EXEC_UNKNOWN: do not on_rejected, do not clear lock.
        if is_execution_unknown(resp) or (
            isinstance(resp, dict) and str(resp.get("code") or "").upper() == "EXEC_UNKNOWN"
        ):
            reason = ""
            if isinstance(resp, dict):
                reason = str(resp.get("reason") or resp.get("message") or "")
            if not reason:
                reason = "execution_result_unknown"
            order_id = extract_order_id(resp)
            self._record_unknown_submission(mkey, info, intent, reason, order_id=order_id)
            return True
        fill = interpret_execution(resp, intent)
        if fill.reason and str(fill.reason).startswith("execution_result_unknown"):
            order_id = extract_order_id(resp)
            self._record_unknown_submission(mkey, info, intent, fill.reason, order_id=order_id)
            return True
        if fill.filled and fill.filled_size > 0:
            order_id = extract_order_id(resp)
            # A FAK place response is the final outcome of that order, even when
            # the filled size is below the intended size.
            place_fak_done = bool(getattr(intent, "fak", False)) or (
                isinstance(resp, dict) and bool(resp.get("fak") or resp.get("resting") is False)
            )
            ok_amt, amounts = await self._offload_bounded(
                "resolve_fill_amounts",
                self.FILL_AMOUNT_LOOKUP_TIMEOUT_SEC,
                resolve_fill_amounts,
                intent,
                getattr(fill, "making_amount", None),
                getattr(fill, "taking_amount", None),
                lookup=self._lookup_official_fill_amounts,
                order_id=order_id,
                lookup_attempts=3,
            )
            if not ok_amt:
                # Lookup timed out. A matched place response that already has
                # usable making/taking, with the share side equal to filled
                # size, is booked from those amounts instead of deferred.
                recovered = self._place_response_matched_amounts(
                    resp, intent, fill.filled_size,
                )
                if recovered is None:
                    # Lookup timed out; fill may be real. Defer; unconfirmed holds
                    # the market after caller clears submitting.
                    self._defer_unconfirmed_fill(
                        info, intent, fill.filled_size, order_id=order_id,
                        size_is_cumulative=True,
                        order_done=place_fak_done, done_source="place_response_fak_done",
                        place_resp=resp,
                    )
                    return False
                amounts = recovered
                ok_amt = True
            making, taking = amounts
            if not should_book_official_fill(intent, making, taking, dry_run=cfg.dry_run):
                recovered = self._place_response_matched_amounts(
                    resp, intent, fill.filled_size,
                )
                if recovered is not None:
                    making, taking = recovered
            if not should_book_official_fill(intent, making, taking, dry_run=cfg.dry_run):
                self._defer_unconfirmed_fill(
                    info, intent, fill.filled_size, order_id=order_id,
                    size_is_cumulative=True,
                    order_done=place_fak_done, done_source="place_response_fak_done",
                    place_resp=resp,
                )
                return False
            # Always register + replay early user-channel events when we have an
            # order id (including positive FAK). Book only the response delta
            # beyond what replay already ledger-booked, to avoid under/over count.
            already = 0.0
            if order_id and not cfg.dry_run and self.user_feed is not None:
                self.fills.register(
                    order_id, intent, info,
                    booked_size=0.0,
                    booked_making=None,
                    booked_taking=None,
                    ledger_booked_size=0.0,
                )
                replay = getattr(self.fills, "replay_buffered_order_events", None)
                if callable(replay):
                    early = replay(order_id)
                    if early:
                        self._book_user_deltas(early)
                already = float(self.fills.ledger_booked(order_id) or 0.0)
            to_book = float(fill.filled_size) - already
            # Convert cumulative official making/taking to this increment.
            book_making, book_taking = making, taking
            side = str(getattr(getattr(intent, "side", None), "value", getattr(intent, "side", "")) or "").upper()
            is_sell = side == "SELL" or str((info or {}).get("kind") or "") == "unwind"
            if to_book > 1e-12 and (making is not None or taking is not None):
                booked_m, booked_t = self._booked_official_amounts(order_id, intent)
                eps = 1e-9
                if is_sell:
                    if making is not None:
                        try:
                            made = float(making)
                        except (TypeError, ValueError):
                            made = None
                        if made is not None:
                            if booked_m is not None:
                                book_making = made - float(booked_m)
                            elif abs(made - to_book) <= eps:
                                book_making = made
                            elif abs(made - float(fill.filled_size)) <= eps:
                                book_making = to_book
                            else:
                                # Cannot reconcile cumulative sell making with to_book.
                                self._defer_unconfirmed_fill(
                                    info, intent, fill.filled_size, order_id=order_id,
                                    size_is_cumulative=True,
                                    order_done=place_fak_done, done_source="place_response_fak_done",
                                    place_resp=resp,
                                )
                                return False
                            if abs(float(book_making) - to_book) > 1e-6:
                                self._defer_unconfirmed_fill(
                                    info, intent, fill.filled_size, order_id=order_id,
                                    size_is_cumulative=True,
                                    order_done=place_fak_done, done_source="place_response_fak_done",
                                    place_resp=resp,
                                )
                                return False
                    if taking is not None:
                        try:
                            taken = float(taking)
                        except (TypeError, ValueError):
                            taken = None
                        if taken is not None:
                            if booked_t is not None:
                                book_taking = taken - float(booked_t)
                            elif booked_m is not None or (
                                making is not None and abs(float(making) - float(fill.filled_size)) <= eps
                            ):
                                # Cumulative taking with cumulative making: scale is unsafe;
                                # require booked_taking. If already==0, taking is for full fill.
                                if already <= eps:
                                    book_taking = taken
                                else:
                                    self._defer_unconfirmed_fill(
                                        info, intent, fill.filled_size, order_id=order_id,
                                        size_is_cumulative=True,
                                        order_done=place_fak_done, done_source="place_response_fak_done",
                                        place_resp=resp,
                                    )
                                    return False
                            elif abs(taken - to_book) <= eps:
                                book_taking = taken
                    if book_taking is not None and float(book_taking) <= 0:
                        self._defer_unconfirmed_fill(
                            info, intent, fill.filled_size, order_id=order_id,
                            size_is_cumulative=True,
                            order_done=place_fak_done, done_source="place_response_fak_done",
                            place_resp=resp,
                        )
                        return False
                else:
                    # BUY: subtract booked official amounts when response looks cumulative.
                    if making is not None and booked_m is not None:
                        try:
                            book_making = float(making) - float(booked_m)
                        except (TypeError, ValueError):
                            pass
                    if taking is not None and booked_t is not None:
                        try:
                            book_taking = float(taking) - float(booked_t)
                        except (TypeError, ValueError):
                            pass
            if to_book > 1e-12:
                bad_amounts = self._booking_amounts_invalid(to_book, book_making, book_taking)
                if bad_amounts:
                    print(
                        f"[执行] 下单响应成交的官方金额非法（{bad_amounts}），不入账，"
                        f"转入 unconfirmed 并保持锁定"
                    )
                    self._defer_unconfirmed_fill(
                        info, intent, fill.filled_size, order_id=order_id,
                        size_is_cumulative=True,
                        order_done=place_fak_done, done_source="place_response_fak_done",
                        place_resp=resp,
                    )
                    return False
                if not self._share_amount_increment_ok(intent, to_book, book_making, book_taking):
                    # BUY taking / SELL making must match the shares being booked.
                    self._defer_unconfirmed_fill(
                        info, intent, fill.filled_size, order_id=order_id,
                        size_is_cumulative=True,
                        order_done=place_fak_done, done_source="place_response_fak_done",
                        place_resp=resp,
                    )
                    return False
                if order_id and isinstance(info, dict) and not info.get("order_id"):
                    info = dict(info)
                    info["order_id"] = str(order_id)
                try:
                    self._call_on_filled_atomic(
                        info, intent, filled_size=to_book,
                        taking_amount=book_taking,
                        making_amount=book_making,
                    )
                except RuntimeError as book_err:
                    if getattr(book_err, "booking_rollback", "partial") == "partial":
                        self._booking_failure_to_unconfirmed(
                            book_err, info, intent, fill.filled_size, order_id,
                            cumulative_size=fill.filled_size,
                            order_done=place_fak_done, done_source="place_response_fak_done",
                            label="下单响应成交",
                            place_resp=resp,
                        )
                        return False
                    # Strategy refused cumulative sell amounts — defer.
                    if "defer unconfirmed" in str(book_err) or "not incremental" in str(book_err):
                        self._defer_unconfirmed_fill(
                            info, intent, fill.filled_size, order_id=order_id,
                            size_is_cumulative=True,
                            order_done=place_fak_done, done_source="place_response_fak_done",
                            place_resp=resp,
                        )
                        return False
                    self._booking_failure_to_unconfirmed(
                        book_err, info, intent, fill.filled_size, order_id,
                        cumulative_size=fill.filled_size,
                        order_done=place_fak_done, done_source="place_response_fak_done",
                        label="下单响应成交",
                        place_resp=resp,
                    )
                    return False
                except (KeyError, TypeError, ValueError) as book_err:
                    self._booking_failure_to_unconfirmed(
                        book_err, info, intent, fill.filled_size, order_id,
                        cumulative_size=fill.filled_size,
                        order_done=place_fak_done, done_source="place_response_fak_done",
                        label="下单响应成交",
                        place_resp=resp,
                    )
                    return False
                except Exception as book_err:  # noqa: BLE001
                    # Match user-channel: rolled_back/unchanged -> unconfirmed;
                    # partial -> fail-closed. Do not swallow BaseException.
                    self._booking_failure_to_unconfirmed(
                        book_err, info, intent, fill.filled_size, order_id,
                        cumulative_size=fill.filled_size,
                        order_done=place_fak_done, done_source="place_response_fak_done",
                        label="下单响应成交",
                        place_resp=resp,
                    )
                    return False
                self._maybe_release_allowance_after_success(info, intent)
                # Ledger committed: tracker before any risk file I/O.
                if order_id:
                    self._commit_tracker_after_on_filled(
                        order_id, already + to_book, making, taking,
                        amount_mode="cumulative",
                        force_final_done=bool(place_fak_done),
                    )
                self._risk_update_after_ledger_commit(
                    intent, info, to_book, label="下单响应成交",
                )
            elif order_id:
                # Replay already covered the response size (or more). Advance
                # tracker so later user events only emit increments.
                self._mark_fill_booked(
                    order_id, max(already, float(fill.filled_size)), making, taking,
                )
            fak_done = bool(getattr(intent, "fak", False)) or (
                isinstance(resp, dict) and (resp.get("fak") or resp.get("resting") is False)
            )
            resting_remainder = (
                not cfg.dry_run
                and self.user_feed is not None
                and order_id
                and not fak_done
                and float(fill.filled_size) < float(intent.size)
            )
            if resting_remainder:
                # Already registered above; ensure booked sizes reflect response.
                self.fills.register(
                    order_id, intent, info,
                    booked_size=max(already, float(fill.filled_size)),
                    booked_making=making,
                    booked_taking=taking,
                    ledger_booked_size=max(already, float(self.fills.ledger_booked(order_id) or 0.0)),
                )
            elif order_id and fak_done:
                tracked = self.fills.orders.get(str(order_id))
                if tracked is not None:
                    tracked.final_done = True
                    tracked.terminal = True
            # Clear unknown hold if this market was under one.
            self._clear_unknown_submission(mkey)
            return False
        order_id = extract_order_id(resp)
        fak_done = bool(getattr(intent, "fak", False)) or (
            isinstance(resp, dict) and (resp.get("fak") or resp.get("resting") is False)
        )
        if not cfg.dry_run and self.user_feed is not None and order_id and not fak_done:
            self.fills.register(order_id, intent, info, booked_size=0.0)
            print(f"[执行] 下单已提交，等待用户通道成交确认（{fill.reason}）")
            replay = getattr(self.fills, "replay_buffered_order_events", None)
            if callable(replay):
                early = replay(order_id)
                if early:
                    self._book_user_deltas(early)
            self._clear_unknown_submission(mkey)
            return False
        elif (
            not cfg.dry_run and self.user_feed is not None and order_id and fak_done
            and self._fak_zero_fill_replay_found_fill(order_id, intent, info, mkey)
        ):
            # Early user-channel match already booked/deferred; do not reject.
            self._clear_unknown_submission(mkey)
            return False
        else:
            reason = fill.reason or (resp.get("reason") if isinstance(resp, dict) else "") or ""
            # After a remote place_*: definite local/business rejects and official
            # zero-fills may ordinary-reject; everything else is result-unknown.
            if str(reason).startswith("execution_result_unknown") or (
                isinstance(resp, dict) and is_execution_unknown(resp)
            ):
                self._record_unknown_submission(mkey, info, intent, reason, order_id=order_id)
                return True
            precheck = False
            if isinstance(resp, dict):
                code = str(resp.get("code") or "").upper()
                if code == "PRE_CHECK" or resp.get("precheck") is True:
                    precheck = True
            definite_zero = is_definite_zero_fill_reason(reason)
            definite_client = is_definite_client_reject(reason) or (
                isinstance(resp, dict) and is_definite_client_reject(
                    resp.get("message") or resp.get("reason") or ""
                )
            )
            if precheck or definite_zero or definite_client:
                if not cfg.dry_run:
                    print(f"[执行] 未记为成交：{fill.reason}")
                self.reject_guard.remember(info, intent, reason)
                self.strategy.on_rejected(info, intent, reason=reason)
                self._clear_unknown_submission(mkey)
                return False
            # Ambiguous ACK / HTTP 5xx / unstructured failure → unknown lock.
            unk_reason = reason or "execution_result_unknown: ambiguous place result"
            if not str(unk_reason).startswith("execution_result_unknown"):
                unk_reason = f"execution_result_unknown: {unk_reason}"
            self._record_unknown_submission(mkey, info, intent, unk_reason, order_id=order_id)
            return True

    def _maybe_release_allowance_after_success(self, info, intent) -> None:

        """Release allowance halts when the same token later fills successfully.

        Evidence is a completed fill for that token (e.g. a sell that was already
        live before the halt, or arrived via the user channel). Balance restore
        alone never releases allowance halts.
        """
        guard = getattr(self, "reject_guard", None)
        release = getattr(guard, "release_allowance_halts", None) if guard is not None else None
        keys_fn = getattr(guard, "allowance_halt_keys", None) if guard is not None else None
        if not callable(release) or not callable(keys_fn):
            return
        token = str(getattr(intent, "token_id", "") or "")
        if not token:
            return
        keys = keys_fn(token_id=token)
        if not keys:
            return
        side = getattr(intent.side, "value", intent.side)
        evidence = f"same-token {side} filled successfully"
        freed = release(keys, evidence=evidence)
        if freed:
            print(f"[执行] 授权停手已解除（证据：{evidence}），共 {len(freed)} 条")

    def _probe_collateral_allowance_usdc(self) -> tuple[float | None, str]:
        """Return (usdc_amount, evidence) from a collateral allowance probe.

        Prefer executor.probe_collateral_allowance_usdc. Fall back to
        probe_allowance_ok only for a boolean pass without a usable amount.
        Missing/unreadable allowance is not treated as restored.
        """
        probe_amt = getattr(self.executor, "probe_collateral_allowance_usdc", None)
        if callable(probe_amt):
            try:
                result = probe_amt()
            except Exception as e:  # noqa: BLE001
                print(f"[对账] 授权复查失败，不解除授权停手: {e}")
                return None, ""
            if isinstance(result, tuple) and len(result) >= 2:
                amount, evidence = result[0], str(result[1] or "")
                try:
                    amount_f = float(amount) if amount is not None else None
                except (TypeError, ValueError):
                    amount_f = None
                if amount_f is not None and amount_f > 0 and evidence:
                    return amount_f, evidence
                return None, ""
            return None, ""
        probe = getattr(self.executor, "probe_allowance_ok", None)
        if callable(probe):
            try:
                result = probe()
            except Exception as e:  # noqa: BLE001
                print(f"[对账] 授权复查失败，不解除授权停手: {e}")
                return None, ""
            if isinstance(result, tuple) and len(result) >= 2 and result[0]:
                # Boolean-only probe: no amount → cannot cover-check buys.
                return None, str(result[1] or "")
            if result is True:
                return None, "allowance re-check ok"
            return None, ""
        return None, ""

    def _maybe_release_allowance_after_check(self) -> None:
        """After reconcile, lift only buy-side allowance halts covered by collateral.

        Collateral allowance cannot prove conditional-token sell allowance is
        back. Sell-side halts stay until same-token sell success evidence (or a
        future conditional-token allowance probe). Buys are released only when
        the reported collateral covers that halt's size*price(+fee).
        """
        guard = getattr(self, "reject_guard", None)
        keys_fn = getattr(guard, "allowance_halt_keys", None) if guard is not None else None
        release = getattr(guard, "release_allowance_halts", None) if guard is not None else None
        covered_fn = (
            getattr(guard, "allowance_halts_releasable_by_collateral", None)
            if guard is not None else None
        )
        if not callable(keys_fn) or not callable(release):
            return
        if not keys_fn():
            return
        amount, evidence = self._probe_collateral_allowance_usdc()
        if amount is None or amount <= 0 or not evidence:
            return
        if callable(covered_fn):
            keys = covered_fn(amount)
        else:
            # Fail closed without the cover helper: do not release anything.
            keys = []
        if not keys:
            return
        freed = release(keys, evidence=evidence)
        if freed:
            print(
                f"[对账] 抵押品授权已覆盖买入停手，解除 {len(freed)} 条"
                f"（证据：{evidence}）；卖出授权停手不因抵押品授权解除"
            )

    def _estimate_buy_fee_for_halt(self, market_key, token, size, price):
        """Estimated taker fee for a halted BUY, or None when no fee basis exists."""
        from polymarket_arb_paper.fees import taker_fee
        market = None
        for m in (self.markets.values() if isinstance(self.markets, dict) else []):
            try:
                if m.key() == market_key or str(token) in (str(m.up_token), str(m.down_token)):
                    market = m
                    break
            except Exception:
                continue
        if market is None or bool(getattr(market, "fee_schedule_missing", False)):
            return None
        rate = getattr(market, "fee_rate", None)
        if rate is None:
            return None
        try:
            return taker_fee(size, price, rate, getattr(market, "fee_exponent", None) or 1)
        except Exception:
            return None

    def _settlement_block_reason(self, key: str) -> str | None:
        """Why this market must not be settled right now (None = may settle)."""
        key = str(key)
        try:
            if key in self.fills.in_flight_market_keys():
                return "用户通道订单未终结"
        except Exception:
            return "无法确认用户通道订单状态"
        if key in self._unconfirmed_market_keys():
            return "成交金额未确认"
        if key in self._submitting_set():
            return "订单正在提交或记账"
        strat = self.strategy
        inflight = getattr(strat, "_chain_inflight", None) or set()
        for op in ("merge", "redeem"):
            if f"{op}:{key}" in inflight:
                return f"{op} 链上操作进行中"
        for job in getattr(strat, "_deferred_chain_jobs", None) or []:
            if str(job.get("market_key")) == key:
                return "链上操作已排队"
        ops = getattr(strat, "_chain_ops", None) or {}
        for op in ("merge", "redeem"):
            rec = ops.get(f"{op}:{key}")
            if not isinstance(rec, dict):
                continue
            status = str(rec.get("status") or "")
            if status in ("submitted", "confirming", "unknown"):
                return f"{op} 链上结果未确定（{status}）"
            if status == "confirmed" and not rec.get("booked"):
                return f"{op} 已确认但尚未记账"
        return None

    def _log_ws_status(self, ws_ok: bool) -> None:
        now = time.time()
        connected = bool(self.feed.connected)
        if connected and not self._ws_was_connected:
            n = len(self.feed.subscribed)
            print(f"[盘口] 市场 WebSocket 已连接，已订阅/正在订阅 {n} 个 token")
        if not ws_ok and now - self._last_ws_log >= 60:
            err = self.feed.last_error or "未连接或超过 30s 无帧"
            print(
                f"[盘口] 市场 WebSocket 未就绪，改用 REST 兜底"
                f"（间隔 {cfg.poll_interval}s）: {err}"
            )
            self._last_ws_log = now
        self._ws_was_connected = connected and ws_ok

    def _spawn_bg(self, coro):
        tasks = self.__dict__.setdefault("_bg_tasks", set())
        task = asyncio.create_task(coro)
        tasks.add(task)
        task.add_done_callback(tasks.discard)
        task.add_done_callback(self._bg_task_done)
        return task

    def _bg_task_done(self, task) -> None:
        """Retrieve background task exceptions, alarm, and fail closed.

        Without this, an exception escaping a user-fill handler only surfaced
        as "Task exception was never retrieved" and no state repair happened.
        """
        if task.cancelled():
            return
        try:
            exc = task.exception()
        except asyncio.CancelledError:
            return
        except Exception as e:  # noqa: BLE001
            exc = e
        if exc is None:
            return
        name = getattr(getattr(task, "get_coro", lambda: None)(), "__qualname__", "") or "background"
        print(
            f"[后台任务] {name} 异常退出（{type(exc).__name__}: {exc}），"
            f"停机闭合：不再开第一腿，需核对成交与账本"
        )
        try:
            strat = getattr(self, "strategy", None)
            if strat is not None and callable(getattr(strat, "fail_closed", None)):
                strat.fail_closed(f"后台任务异常（{type(exc).__name__}: {exc}）")
                block = getattr(strat, "block_new_second_legs", None)
                if callable(block):
                    block(f"后台任务异常（{type(exc).__name__}）")
        except Exception as e:  # noqa: BLE001
            print(f"[后台任务] 停机闭合设置失败: {e}")
        try:
            self.persister.mark_critical()
        except Exception:
            pass

    async def _stop_background_tasks(self, ws_task, user_task, timeout: float = 5.0) -> None:
        """Cancel feeds, then wait (bounded) for eval and user-fill tasks."""
        feed_tasks = [t for t in (ws_task, user_task) if t is not None]
        for task in feed_tasks:
            task.cancel()
        if feed_tasks:
            done, pending = await asyncio.wait(feed_tasks, timeout=timeout)
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.wait(pending, timeout=timeout)
            for task in done:
                if task.cancelled():
                    continue
                exc = task.exception()
                if exc is not None and not isinstance(exc, asyncio.CancelledError):
                    print(f"[退出] 行情或用户通道任务退出异常: {exc}")

        # Only tasks this runtime spawned (debounced evaluations, user-fill
        # handlers). Never wait on unrelated tasks such as the caller.
        tracked = getattr(self, "_bg_tasks", None) or set()
        others = [t for t in list(tracked) if not t.done() and t not in feed_tasks]
        if not others:
            return
        done, pending = await asyncio.wait(others, timeout=timeout)
        if pending:
            for task in pending:
                task.cancel()
            await asyncio.wait(pending, timeout=timeout)
            print(f"[退出] 等待评估/用户成交任务超时，已取消 {len(pending)} 个任务")

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.stop.set)
            except (NotImplementedError, RuntimeError, AttributeError, ValueError, OSError):
                # Windows ProactorEventLoop cannot add signal handlers.
                # Register a standard handler on the main thread instead.
                def _ask_stop(*_args, _event=self.stop):
                    _event.set()
                try:
                    signal.signal(sig, _ask_stop)
                except (ValueError, OSError):
                    pass

        print(f"权益={self.strategy.equity()} 挂单腿={len(self.strategy.state.pending)}，开始运行")
        print(
            "[盘口] 主行情源：官方市场 WebSocket "
            "wss://ws-subscriptions-clob.polymarket.com/ws/market；"
            f"REST 仅作兜底（正常时每 {cfg.rest_resync_sec:g}s 快照，中断时按 {cfg.poll_interval:g}s 轮询）"
        )

        ws_task = None
        user_task = None
        try:
            now_ts = int(time.time())
            await self.refresh_markets(now_ts)
            # Pull books only. Do not evaluate — that would complete or unwind
            # existing pending, or send a new first or second leg — until a
            # complete open-order snapshot and the first official reconcile
            # have finished. A failed snapshot is retried in the loop; a later
            # successful inventory reconcile must not arm evaluate by itself.
            await self.resync_rest(evaluate=False)
            if not cfg.dry_run:
                await self._ensure_open_orders_snapshot(cancel_leftover=True, context="启动")
                # See official live inventory before the first evaluate can
                # send a second leg or a new first leg.
                await self._reconcile_exchange_now()
            self._maybe_arm_evaluate()

            wanted = tokens_for_markets(self.markets.values())
            self.feed.set_wanted(wanted)
            ws_task = asyncio.create_task(self.feed.run_forever(self.stop))
            if self.user_feed is not None:
                print("[用户通道] 已启用官方用户 WebSocket wss://ws-subscriptions-clob.polymarket.com/ws/user")
                user_task = asyncio.create_task(self.user_feed.run_forever(self.stop))
            if self._evaluate_ready:
                await self.evaluate()

            last_refresh = time.time()
            last_resync = time.time()
            last_poll = 0.0
            # First live reconcile as soon as a snapshot fetcher exists.
            self._last_reconcile = time.time() - 120
            while not self.stop.is_set():
                await asyncio.sleep(LOOP_SLEEP_SEC)
                t = time.time()
                feed_backlog = bool(
                    getattr(self.feed, "backpressure_pending", False)
                    or getattr(self.feed, "backpressured", False)
                )
                if feed_backlog:
                    n = self.store.mark_all_quotes_stale()
                    print(f"[盘口] 行情慢消费者/队列积压，已将 {n} 本盘口标为过期，改走 REST 兜底")
                    self.feed.backpressured = False
                    if hasattr(self.feed, "backpressure_pending"):
                        self.feed.backpressure_pending = False
                    try:
                        await self.feed.force_reconnect()
                    except Exception:
                        pass
                user_backlog = self.user_feed is not None and bool(
                    getattr(self.user_feed, "backpressure_pending", False)
                    or getattr(self.user_feed, "backpressured", False)
                )
                if user_backlog:
                    print("[用户通道] 慢消费者/队列积压，强制重连，成交改等官方查询")
                    self.user_feed.backpressured = False
                    if hasattr(self.user_feed, "backpressure_pending"):
                        self.user_feed.backpressure_pending = False
                    try:
                        await self.user_feed.force_reconnect()
                    except Exception:
                        pass
                ws_ok = self.feed.is_healthy()
                if self.feed.connected and not ws_ok:
                    await self.feed.force_reconnect()
                if self.user_feed is not None and self.user_feed.connected and not self.user_feed.is_healthy():
                    await self.user_feed.force_reconnect()
                self._log_ws_status(ws_ok)

                # Live-only: if the executor can snapshot balances, align the
                # shadow book with official 1/0 settlement (never write off
                # winners at 0). No fetcher means this step is skipped.
                # 撤腿因余额不足被拒时，不必等满 120 秒，尽快再拉一次快照再试。
                want_early = False
                consume = getattr(self.strategy, "consume_reconcile_request", None)
                if callable(consume):
                    want_early = bool(consume())
                due = t - getattr(self, "_last_reconcile", 0) >= 120
                if (
                    not cfg.dry_run
                    and not self._open_orders_snapshot_ok
                    and (
                        due
                        or want_early
                        or t - getattr(self, "_last_open_orders_snapshot_try", 0) >= cfg.poll_interval
                    )
                ):
                    await self._ensure_open_orders_snapshot(
                        cancel_leftover=True, context="周期",
                    )
                if not cfg.dry_run and (due or want_early):
                    fetcher = getattr(self.executor, "fetch_account_snapshot", None)
                    if callable(fetcher):
                        before = getattr(self, "_last_reconcile", 0)
                        was_ready = self._evaluate_ready
                        await self._reconcile_exchange_now(t)
                        if self._evaluate_ready and not was_ready:
                            await self.evaluate()
                        if want_early and getattr(self, "_last_reconcile", 0) == before:
                            request = getattr(self.strategy, "request_reconcile", None)
                            if callable(request):
                                request()
                    elif due:
                        if self._maybe_arm_evaluate():
                            await self.evaluate()
                        self._last_reconcile = t
                elif not cfg.dry_run and self._maybe_arm_evaluate():
                    # Snapshot just succeeded while inventory reconcile is
                    # not due; a finished earlier reconcile can now arm us.
                    await self.evaluate()

                if t - last_refresh >= MARKET_REFRESH_SEC:
                    try:
                        await self.refresh_markets(int(t))
                    except Exception as e:  # noqa: BLE001
                        print(f"[主循环] 市场刷新失败: {e}")
                    last_refresh = t

                action = rest_action(
                    ws_ok, t, last_resync, last_poll, cfg.rest_resync_sec, cfg.poll_interval
                )
                if action is not None:
                    try:
                        await self.resync_rest()
                    except Exception as e:  # noqa: BLE001
                        print(f"[盘口] REST 兜底失败: {e}")
                    last_resync = t
                    if action == "poll":
                        last_poll = t

                live = [m for m in self.markets.values() if m.end_unix > int(t)]
                if not live:
                    # Keep trying to discover the next window; do not busy-loop.
                    await asyncio.sleep(max(0.0, cfg.poll_interval - LOOP_SLEEP_SEC))
        finally:
            self.stop.set()
            # Stop market/user feeds and wait for evaluation and user-fill tasks
            # before closing the persister, so shutdown cannot race a late write.
            await self._stop_background_tasks(ws_task, user_task)
            # Chain workers are threads: cancelling tasks does not stop them.
            # Stop accepting new chain jobs, wait bounded, and persist any
            # still-running operation as unknown before the final write.
            try:
                await self._shutdown_chain_workers()
            except Exception as e:  # noqa: BLE001
                print(f"[退出] 等待链上工作线程失败: {e}")
            try:
                await self.persister.close()
            except Exception as e:  # noqa: BLE001
                print(f"[持久化] 退出写入失败: {e}")
                try:
                    self.persister.flush_sync()
                except Exception as e2:  # noqa: BLE001
                    print(f"[持久化] 同步回写也失败: {e2}")
            uninstall_async_print()


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    # One process per program directory, not per cwd. Do not kill the holder
    # if the lock is taken.
    lock = acquire_instance_lock(program_dir())
    if lock is None:
        print("已有实例在同一目录运行。本次启动已拒绝，没有结束已有进程。")
        sys.exit(2)
    try:
        apply_geoblock_result(check_geoblock(), cfg.dry_run)
        runtime = Runtime()
        try:
            asyncio.run(runtime.run())
        except KeyboardInterrupt:
            try:
                runtime.persister.flush_sync()
            except Exception as e:  # noqa: BLE001
                print(f"[持久化] 手动停止时写入失败: {e}")
                runtime.strategy.save_state()
            print("\n手动停止，状态已保存。")
            uninstall_async_print()
    except AmbiguousLiveStateError as exc:
        print(str(exc))
        sys.exit(3)
    finally:
        lock.release()


if __name__ == "__main__":
    main()
