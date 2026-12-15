"""Execution-safety helpers: tick/lot alignment, $1 buy floor, hard-reject backoff.

These do not change strategy signals. They only decide whether an already
produced intent may be sent, and how soon a hard rejection may be retried.
"""
from __future__ import annotations

import time
from dataclasses import replace
from decimal import Decimal, ROUND_CEILING, ROUND_DOWN, ROUND_HALF_UP
from typing import Any, Callable

from polymarket_arb_paper.fees import SHARE_QUANT, d

from execution import OrderIntent, Side

MIN_BUY_NOTIONAL = Decimal("1")
DEFAULT_TICK = Decimal("0.01")
DEFAULT_LOT = SHARE_QUANT  # 0.01 shares, same as the paper floor_shares quantum
INVALID_MAKER_BACKOFF_SEC = (5.0, 15.0, 45.0, 120.0)


def _positive_decimal(value: Any, default: Decimal | None = None) -> Decimal | None:
    if value is None or value == "":
        return default
    try:
        x = d(value)
    except Exception:
        return default
    if x <= 0:
        return default
    return x


def _is_buy(side) -> bool:
    if side == Side.BUY:
        return True
    return str(getattr(side, "value", side)).upper() == "BUY"


def align_price(price, tick_size, side) -> Decimal:
    """Quantize a limit price to the exchange tick.

    Values already within a tiny tolerance of a tick snap to that tick so
    binary float noise does not drop a 0.13 ask to 0.12. Otherwise a buy is
    floored and a sell is ceiled so we do not cross beyond the intended price.
    """
    px = d(price)
    tick = _positive_decimal(tick_size, DEFAULT_TICK) or DEFAULT_TICK
    units = px / tick
    nearest = units.quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    snapped = nearest * tick
    slop = max(tick * Decimal("1e-8"), Decimal("1e-12"))
    if (px - snapped).copy_abs() <= slop:
        return snapped
    rounding = ROUND_DOWN if _is_buy(side) else ROUND_CEILING
    return units.to_integral_value(rounding=rounding) * tick


def align_size(size, lot_size=None) -> Decimal:
    """Floor share size to the lot (paper SHARE_QUANT by default)."""
    lot = _positive_decimal(lot_size, DEFAULT_LOT) or DEFAULT_LOT
    raw = d(size)
    if lot == SHARE_QUANT:
        from polymarket_arb_paper.fees import floor_shares
        return floor_shares(raw)
    units = (raw / lot).to_integral_value(rounding=ROUND_DOWN)
    return units * lot


def prepare_order(
    intent: OrderIntent,
    *,
    tick_size=None,
    lot_size=None,
    min_order_size=None,
    min_buy_notional=MIN_BUY_NOTIONAL,
) -> tuple[OrderIntent | None, str | None]:
    """Align price/size and block orders the exchange would hard-reject.

    Returns (aligned_intent, None) or (None, reason). Reasons are prefixed
    with PRE_CHECK so the reject guard can classify them.
    """
    tick = _positive_decimal(
        tick_size, _positive_decimal(getattr(intent, "tick_size", None), DEFAULT_TICK)
    ) or DEFAULT_TICK
    lot = _positive_decimal(
        lot_size, _positive_decimal(getattr(intent, "lot_size", None), DEFAULT_LOT)
    ) or DEFAULT_LOT
    min_sz = _positive_decimal(
        min_order_size, _positive_decimal(getattr(intent, "min_order_size", None), None)
    )

    try:
        px = align_price(intent.price, tick, intent.side)
        sz = align_size(intent.size, lot)
    except Exception as e:  # noqa: BLE001
        return None, f"PRE_CHECK 价格或数量无法对齐: {e}"

    if px <= 0 or px >= 1:
        return None, f"PRE_CHECK 对齐后价格无效（{px}）"
    if sz <= 0:
        return None, f"PRE_CHECK 数量过小（灰尘单 size={intent.size}）"
    if min_sz is not None and sz < min_sz:
        return None, f"PRE_CHECK 数量低于 min_order_size（{sz} < {min_sz}）"

    notional = px * sz
    min_notional = d(min_buy_notional) if min_buy_notional is not None else Decimal("0")
    if _is_buy(intent.side) and min_notional > 0 and notional < min_notional:
        return None, f"PRE_CHECK 买入名义额低于 ${min_notional}（{notional}）"

    updates = {"price": float(px), "size": float(sz)}
    if hasattr(intent, "tick_size"):
        updates["tick_size"] = float(tick)
    if hasattr(intent, "lot_size"):
        updates["lot_size"] = float(lot)
    if hasattr(intent, "min_order_size") and min_sz is not None:
        updates["min_order_size"] = float(min_sz)
    return replace(intent, **updates), None


def precheck_response(reason: str, *, dry_run: bool = False) -> dict:
    """Fail-closed execution payload for a blocked order (never a fill)."""
    payload = {
        "success": False,
        "status": "rejected",
        "reason": reason,
        "precheck": True,
    }
    if dry_run:
        payload["dry_run"] = True
    return payload


def classify_hard_reject(reason: str | None) -> str | None:
    """Return a hard-reject category or None if the error may be retried next book."""
    if not reason:
        return None
    text = str(reason).strip().lower()
    if not text:
        return None

    if "灰尘" in text or "dust" in text or "数量过小" in text:
        return "dust"
    if "min_order_size" in text or "below min_order" in text or "数量低于" in text:
        return "min_size"
    if (
        "买入名义额低于" in text
        or "名义额低于" in text
        or "notional below" in text
        or "below $1" in text
        or "min notional" in text
        or "min_buy_notional" in text
    ):
        return "min_notional"
    if "invalid maker" in text or "maker amount" in text:
        return "invalid_maker"

    allowance_only = (
        "allowance" in text or "授权不足" in text or "授权不够" in text
    ) and not ("balance" in text or "余额" in text or "fund" in text)
    if allowance_only:
        # Allowance is not restored by a balance top-up or a reconcile.
        return "insufficient_allowance"

    balance_needles = (
        "insufficient balance",
        "not enough balance",
        "balance is 0",
        "balance 0",
        "余额不足",
        "余额为 0",
        "余额为0",
        "余额是 0",
        "not enough token",
        "not enough outcome",
        "insufficient outcome",
        "insufficient token",
        "insufficient funds",
        "not enough funds",
        "size greater than balance",
        "greater than the balance",
        "exceeds balance",
        "exceeds the balance",
        "not enough to sell",
    )
    if any(n in text for n in balance_needles):
        return "insufficient_balance"
    return None


class RejectGuard:
    """Backoff or halt after hard rejections so a bad size is not retried every book tick.

    Transient errors are not recorded; the existing next-book retry still applies.
    A halted key is released only when a retry could reasonably succeed
    (size increased, notional now reaches $1, or a sell size changed).
    This guard does not fetch exchange balances and does not resize sells.
    """

    def __init__(
        self,
        clock: Callable[[], float] | None = None,
        skip_log_interval: float = 30.0,
    ):
        self._clock = clock or time.monotonic
        self._skip_log_interval = skip_log_interval
        self._states: dict[tuple, dict] = {}

    @staticmethod
    def key(info: dict | None, intent: OrderIntent) -> tuple:
        side = intent.side.value if hasattr(intent.side, "value") else str(intent.side)
        info = info or {}
        return (
            str(info.get("market_key") or ""),
            str(info.get("kind") or getattr(intent, "kind", "") or ""),
            str(intent.token_id),
            str(side),
        )

    def allow(self, info: dict | None, intent: OrderIntent) -> tuple[bool, str | None]:
        k = self.key(info, intent)
        st = self._states.get(k)
        if not st:
            return True, None
        if self._worth_retry(st, intent):
            del self._states[k]
            return True, None
        if st.get("halted"):
            return False, st.get("reason")
        if self._clock() < float(st.get("until") or 0):
            return False, st.get("reason")
        return True, None

    def remember(self, info: dict | None, intent: OrderIntent, reason: str) -> str | None:
        """Record a rejection. Returns the category, or None if it is not a hard reject."""
        category = classify_hard_reject(reason)
        if not category:
            return None
        k = self.key(info, intent)
        now = self._clock()
        st = self._states.get(k) or {
            "strikes": 0,
            "size": float(intent.size),
            "price": float(intent.price),
            "reason": reason,
            "category": category,
            "halted": False,
            "until": 0.0,
            "last_log": 0.0,
        }
        st["reason"] = reason
        st["category"] = category
        st["size"] = float(intent.size)
        st["price"] = float(intent.price)
        fee = (info or {}).get("fee")
        try:
            st["fee"] = None if fee is None or fee == "" else d(fee)
            if st["fee"] is not None and st["fee"] < 0:
                st["fee"] = None
        except Exception:
            st["fee"] = None
        st["strikes"] = int(st.get("strikes") or 0) + 1
        if category in {
            "dust", "min_size", "min_notional", "insufficient_balance", "insufficient_allowance",
        }:
            st["halted"] = True
        else:
            delays = INVALID_MAKER_BACKOFF_SEC
            idx = min(st["strikes"] - 1, len(delays) - 1)
            st["until"] = now + delays[idx]
            if st["strikes"] > len(delays):
                st["halted"] = True
        self._states[k] = st
        return category

    def should_log_skip(self, info: dict | None, intent: OrderIntent) -> bool:
        k = self.key(info, intent)
        st = self._states.get(k)
        if not st:
            return False
        now = self._clock()
        if now - float(st.get("last_log") or 0) >= self._skip_log_interval:
            st["last_log"] = now
            return True
        return False

    def _worth_retry(self, st: dict, intent: OrderIntent) -> bool:
        category = st.get("category") or classify_hard_reject(st.get("reason"))
        new_size = d(intent.size)
        new_price = d(intent.price)
        old_size = d(st.get("size") or 0)
        old_price = d(st.get("price") or 0)
        lot = DEFAULT_LOT
        if category in {"dust", "min_size"}:
            return new_size >= old_size + lot
        if category == "min_notional":
            if new_size >= old_size + lot:
                return True
            if _is_buy(intent.side) and new_price * new_size >= MIN_BUY_NOTIONAL:
                return True
            return False
        if category == "insufficient_allowance":
            # Allowance is not restored by changing the size or price. Only a
            # new allowance check or explicit success evidence may release it
            # (release_allowance_halts).
            return False
        if category == "insufficient_balance":
            return (new_size - old_size).copy_abs() >= lot
        # invalid_maker (and any other hard class): retry after cooldown,
        # or immediately if size/price moved by a lot/tick.
        if (new_size - old_size).copy_abs() >= lot:
            return True
        if (new_price - old_price).copy_abs() >= DEFAULT_TICK:
            return True
        return False

    def allowance_halt_keys(self, *, token_id: str | None = None) -> list[tuple]:
        """Return current allowance-halt keys, optionally filtered by token_id."""
        out: list[tuple] = []
        for k, st in self._states.items():
            if (st.get("category") or "") != "insufficient_allowance":
                continue
            if token_id is not None and str(k[2] if len(k) > 2 else "") != str(token_id):
                continue
            out.append(k)
        return out

    def allowance_halts_releasable_by_collateral(self, collateral_usdc) -> list[tuple]:
        """Buy-side allowance halts whose required USDC is covered by collateral.

        Collateral (USDC) allowance cannot prove conditional-token sell
        allowance is restored, so sell-side keys are never returned. A
        positive but insufficient collateral amount also leaves the buy halt
        in place.
        """
        try:
            coll = float(collateral_usdc)
        except (TypeError, ValueError):
            return []
        if coll <= 0:
            return []
        out: list[tuple] = []
        for k, st in self._states.items():
            if (st.get("category") or "") != "insufficient_allowance":
                continue
            side = str(k[3] if len(k) > 3 else "").upper()
            if side != "BUY":
                continue
            try:
                size = float(st.get("size") or 0)
                price = float(st.get("price") or 0)
            except (TypeError, ValueError):
                continue
            fee_raw = st.get("fee")
            try:
                fee = float(fee_raw) if fee_raw is not None and fee_raw != "" else 0.0
            except (TypeError, ValueError):
                fee = 0.0
            if fee < 0:
                fee = 0.0
            need = size * price + fee
            if need <= coll + 1e-12:
                out.append(k)
        return out

    def release_allowance_halts(self, keys=None, *, evidence: str = "") -> list[tuple]:
        """Release allowance-only halts after a fresh allowance check or success evidence.

        keys=None releases every allowance halt. Without evidence nothing is
        released. Evidence must be a non-empty string naming the proof
        (allowance re-check passed, or a same-token successful fill); a bare
        timeout or size/price change is not accepted here.
        """
        if not str(evidence or "").strip():
            return []
        released: list[tuple] = []
        for k, st in list(self._states.items()):
            if (st.get("category") or "") != "insufficient_allowance":
                continue
            if keys is not None and k not in keys:
                continue
            del self._states[k]
            released.append(k)
        return released

    def release_balance_halts_after_reconcile(
        self,
        *,
        cash=None,
        token_sizes: dict | None = None,
        fee_estimator=None,
        reserved_cash=None,
    ) -> list[tuple]:
        """After a successful reconcile, lift balance halts whose funds are back.

        Buys are released only when exchange cash is known and covers
        size * price limit + estimated fee + reserved cash. The fee comes from
        the fee recorded when the order was rejected, else from fee_estimator
        (market_key, token, size, price) -> fee. If no fee basis is available,
        or reserved cash is unknown, the buy stays halted. Sells are released
        only when the official token size covers the rejected size.
        Allowance-only halts are never released here.
        """
        released: list[tuple] = []
        for k, st in list(self._states.items()):
            if (st.get("category") or "") != "insufficient_balance":
                continue
            side = str(k[3] if len(k) > 3 else "").upper()
            token = str(k[2] if len(k) > 2 else "")
            try:
                size = d(st.get("size") or 0)
                price = d(st.get("price") or 0)
            except Exception:
                continue
            ok = False
            if side == "SELL":
                if isinstance(token_sizes, dict) and token:
                    held = token_sizes.get(token)
                    if held is None:
                        held = token_sizes.get(str(token))
                    try:
                        ok = held is not None and d(held) + d("0.000000001") >= size
                    except Exception:
                        ok = False
            else:
                if cash is not None:
                    try:
                        fee = st.get("fee")
                        if fee is None and callable(fee_estimator):
                            fee = fee_estimator(str(k[0]), token, size, price)
                        if fee is None:
                            ok = False
                        else:
                            fee = d(fee)
                            reserved = d(reserved_cash) if reserved_cash is not None else d(st.get("reserved_cash") or 0)
                            if fee < 0 or reserved < 0:
                                ok = False
                            else:
                                need = size * price + fee + reserved
                                ok = d(cash) + d("0.000000001") >= need
                    except Exception:
                        ok = False
            if ok:
                del self._states[k]
                released.append(k)
        return released
