"""订单接口层：dry-run 模拟成交（按观察到的盘口价），live 通过 SDK 真实下单"""
import json
import math
import time
import uuid
from dataclasses import dataclass, asdict
from decimal import Decimal
from enum import Enum
from pathlib import Path


class Side(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


@dataclass
class OrderIntent:
    token_id: str
    side: Side
    price: float          # 0.01 ~ 0.99
    size: float           # 份数
    market_question: str = ""
    reason: str = ""
    kind: str = ""           # first_leg / second_leg / unwind；只作记账与风控分类
    tick_size: float | None = None
    lot_size: float | None = None
    min_order_size: float | None = None
    fak: bool = False        # True = 立即成交否则取消（FAK）；未成交剩余不得留挂单
    max_price: float | None = None   # FAK 买入的最高可接受价（None 时用 price）
    min_price: float | None = None   # 撤腿本步最低可接受价（分步滑点后的下限）
    entry_price: float | None = None  # 撤腿对照的入场价；卖出不得差过 entry - slip
    unwind_max_slip: float | None = None  # 与 UNWIND_MAX_SLIP 一致，缺省按 0.05
    entry_fee: float | None = None  # 已付买入 taker 费；撤腿地板计入往返费用
    fee_rate: float | None = None
    fee_exponent: float | None = None
    fee_schedule_missing: bool = False
    # Optional USDC-amount basis for a FAK buy (second leg: current executable
    # ask). None keeps the historical amount = size x cap. Never raises the cap.
    amount_price: float | None = None

    @property
    def notional(self):
        return self.price * self.size



def order_intent_to_jsonable(intent: OrderIntent | None) -> dict | None:
    """JSON-safe OrderIntent dict for unknown-submission persistence."""
    if intent is None:
        return None
    side = getattr(intent.side, "value", intent.side)
    return {
        "token_id": str(getattr(intent, "token_id", "") or ""),
        "side": str(side or ""),
        "price": float(intent.price) if intent.price is not None else None,
        "size": float(intent.size) if intent.size is not None else None,
        "kind": str(getattr(intent, "kind", "") or ""),
        "fak": bool(getattr(intent, "fak", False)),
        "market_question": str(getattr(intent, "market_question", "") or ""),
        "reason": str(getattr(intent, "reason", "") or ""),
        "tick_size": getattr(intent, "tick_size", None),
        "lot_size": getattr(intent, "lot_size", None),
        "min_order_size": getattr(intent, "min_order_size", None),
        "max_price": getattr(intent, "max_price", None),
        "min_price": getattr(intent, "min_price", None),
        "entry_price": getattr(intent, "entry_price", None),
        "unwind_max_slip": getattr(intent, "unwind_max_slip", None),
        "entry_fee": getattr(intent, "entry_fee", None),
        "fee_rate": getattr(intent, "fee_rate", None),
        "fee_exponent": getattr(intent, "fee_exponent", None),
        "fee_schedule_missing": bool(getattr(intent, "fee_schedule_missing", False)),
        "amount_price": getattr(intent, "amount_price", None),
    }


def order_intent_from_jsonable(data) -> OrderIntent | None:
    """Rebuild OrderIntent from a persisted JSON-safe dict. None if incomplete."""
    if not isinstance(data, dict):
        return None
    token_id = str(data.get("token_id") or "")
    side_raw = str(data.get("side") or "").upper()
    if not token_id or side_raw not in ("BUY", "SELL"):
        return None
    try:
        price = float(data["price"])
        size = float(data["size"])
    except (KeyError, TypeError, ValueError):
        return None
    if price <= 0 or size <= 0:
        return None
    return OrderIntent(
        token_id=token_id,
        side=Side.BUY if side_raw == "BUY" else Side.SELL,
        price=price,
        size=size,
        market_question=str(data.get("market_question") or ""),
        reason=str(data.get("reason") or ""),
        kind=str(data.get("kind") or ""),
        tick_size=data.get("tick_size"),
        lot_size=data.get("lot_size"),
        min_order_size=data.get("min_order_size"),
        fak=bool(data.get("fak", False)),
        max_price=data.get("max_price"),
        min_price=data.get("min_price"),
        entry_price=data.get("entry_price"),
        unwind_max_slip=data.get("unwind_max_slip"),
        entry_fee=data.get("entry_fee"),
        fee_rate=data.get("fee_rate"),
        fee_exponent=data.get("fee_exponent"),
        fee_schedule_missing=bool(data.get("fee_schedule_missing", False)),
        amount_price=data.get("amount_price"),
    )


def is_definite_client_reject(exc_or_msg) -> bool:
    """True when the error proves the order never reached matching / was refused locally.

    Used after a remote place_* call has begun: only these stay ordinary rejects.
    Everything else (HTTP 5xx, transport errors, ambiguous SDK failures) is unknown.
    """
    if exc_or_msg is None:
        return False
    text = f"{type(exc_or_msg).__name__} {exc_or_msg}".lower() if isinstance(exc_or_msg, BaseException) else str(exc_or_msg).lower()
    compact = text.replace(" ", "")
    if "insufficientliquidity" in compact:
        return True
    if "pre_check" in text or "precheck" in text:
        return True
    # Official balance / allowance refusals: request was not accepted for matching.
    if "not enough balance" in text or "balance is not enough" in text:
        return True
    if "not enough balance / allowance" in text or "not enough balance/allowance" in compact:
        return True
    if "insufficient balance" in text or "insufficient funds" in text:
        return True
    if ("allowance" in text and ("not enough" in text or "insufficient" in text)):
        return True
    if "polyapiexception" in compact and "invalid" in text and "order" in text:
        # Narrow: some SDK validation errors before send. Keep conservative.
        if "price" in text or "size" in text or "tick" in text or "minimum" in text:
            return True
    return False


@dataclass
class FillResult:
    """Fail-closed view of an execution response."""
    filled: bool
    filled_size: float
    reason: str
    taking_amount: float | None = None  # USDC received on a sell, shares received on a buy
    making_amount: float | None = None  # shares sold, or USDC paid on a buy


_FILLED_STATUSES = {
    "matched", "filled", "fully_filled", "confirmed",
    "partial", "partially_filled", "partial_fill",
}
_UNFILLED_STATUSES = {
    "live", "open", "delayed", "unmatched", "resting",
    "rejected", "cancelled", "canceled", "expired", "invalid",
    "failed", "unfilled",
}
# Live/open/delayed/resting may still be working at the exchange.
# The rest of _UNFILLED_STATUSES are terminal: the order is done and unfilled.
_RESTING_UNFILLED_STATUSES = {"live", "open", "delayed", "resting"}
_TERMINAL_UNFILLED_STATUSES = _UNFILLED_STATUSES - _RESTING_UNFILLED_STATUSES


def _as_dict(resp) -> dict | None:
    if isinstance(resp, dict):
        return resp
    if resp is None:
        return None
    if hasattr(resp, "to_dict") and callable(resp.to_dict):
        try:
            data = resp.to_dict()
            if isinstance(data, dict):
                return data
        except Exception:
            return None
    if hasattr(resp, "__dict__"):
        data = {k: v for k, v in vars(resp).items() if not k.startswith("_")}
        return data or None
    return None


_NO_MATCH_MARKERS = (
    "no orders found to match",
)


def _exec_nests(data: dict) -> list[dict]:
    """Top-level payload plus common CLOB wrappers that hide fill fields."""
    views = [data]
    for key in ("order", "data", "response", "result", "payload"):
        nest = data.get(key)
        if isinstance(nest, dict):
            views.append(nest)
    return views


def _merge_exec_payload(data: dict) -> dict:
    """Flatten nested fill fields so a wrapped matched order is still booked.

    Zero / empty top-level values yield to a nested positive size or amount.
    """
    merged = dict(data)
    for view in _exec_nests(data)[1:]:
        for key, value in view.items():
            if key in ("order", "data", "response", "result", "payload") and isinstance(value, dict):
                continue
            current = merged.get(key)
            if current in (None, "", 0, "0", 0.0) and value not in (None, ""):
                merged[key] = value
            elif key not in merged:
                merged[key] = value
    return merged


def _exec_error_text(data: dict) -> str:
    parts = []
    for view in _exec_nests(data):
        for key in ("message", "error", "errorMsg", "error_message", "reason"):
            value = view.get(key)
            if value:
                parts.append(str(value))
    return " ".join(parts).lower()


def _first_number(data: dict, keys: tuple[str, ...]) -> float | None:
    for key in keys:
        if key in data and data[key] is not None:
            try:
                return float(data[key])
            except (TypeError, ValueError):
                continue
    return None


def _size_from_trades(data: dict) -> float | None:
    trades = data.get("trades") or data.get("fills") or data.get("matched_trades")
    if not isinstance(trades, list) or not trades:
        return None
    total = 0.0
    seen = False
    for row in trades:
        if not isinstance(row, dict):
            continue
        qty = _first_number(row, ("size", "filled_size", "size_matched", "matched_size", "quantity", "amount"))
        if qty is not None:
            total += qty
            seen = True
    return total if seen else None


def extract_order_id(resp) -> str | None:
    """Best-effort order id from an execution response. Never invents a fill."""
    data = _as_dict(resp)
    if not data:
        return None
    for key in ("order_id", "orderID", "orderId", "id"):
        value = data.get(key)
        if value:
            return str(value)
    for nest_key in ("order", "data", "response"):
        nest = data.get(nest_key)
        if isinstance(nest, dict):
            for key in ("order_id", "orderID", "orderId", "id"):
                value = nest.get(key)
                if value:
                    return str(value)
    return None


def _zero_fill_contradiction(data: dict, intent: OrderIntent, status: str,
                            taking_amount, making_amount) -> str:
    """Return a reason when a zero-share response contradicts itself, else ""."""
    if status in _FILLED_STATUSES:
        return f"status={status} with zero size"
    side = str(getattr(getattr(intent, "side", None), "value", getattr(intent, "side", "")) or "").upper()
    try:
        cash_side = taking_amount if side == "SELL" else making_amount
        cash_side = None if cash_side is None else float(cash_side)
    except (TypeError, ValueError):
        cash_side = None
    # Cash contradiction applies even for canceled / unfilled / no-match exits.
    if cash_side is not None and math.isfinite(cash_side) and cash_side > 0:
        return "zero shares but positive cash amount"
    # Positive sizes reported elsewhere in the body also contradict zero.
    for key in ("size_matched", "sizeMatched", "matched_size", "filledSize", "filled_size"):
        try:
            v = data.get(key)
            if v is not None:
                fv = float(v)
                if math.isfinite(fv) and fv > 0:
                    return f"{key} positive"
        except (TypeError, ValueError):
            continue
    return ""


_SHARE_SIZE_KEYS = (
    "filled_size", "size_matched", "sizeMatched", "matched_size",
    "size_filled", "filledSize", "filledQty",
)

_AMOUNT_KEYS = (
    "taking_amount", "takingAmount", "making_amount", "makingAmount",
)

_NUMERIC_FIELD_KEYS = _SHARE_SIZE_KEYS + _AMOUNT_KEYS


def _invalid_numeric_fields(data: dict) -> str:
    """Return a reason when a present numeric field is unparseable / negative / non-finite."""
    if not isinstance(data, dict):
        return ""
    for key in _NUMERIC_FIELD_KEYS:
        if key not in data or data.get(key) is None:
            continue
        raw = data.get(key)
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return f"{key} unparseable"
        if not math.isfinite(value):
            return f"{key} non-finite"
        if value < 0:
            return f"{key} negative"
    return ""


def _share_side_conflict(data: dict, intent: OrderIntent, taking_amount, making_amount) -> str:
    """Return a reason when share-side fields disagree.

    Share-side fields: filled_size and every size alias, plus taking_amount for
    BUY (shares received) and making_amount for SELL (shares sold). Conflict when
    one is positive while another is explicitly zero, or when two different
    positive values disagree (e.g. filled_size=5 and taking_amount=4).
    """
    side = str(getattr(getattr(intent, "side", None), "value", getattr(intent, "side", "")) or "").upper()
    values: list[tuple[str, float]] = []
    for key in _SHARE_SIZE_KEYS:
        if key not in data or data.get(key) is None:
            continue
        try:
            value = float(data.get(key))
        except (TypeError, ValueError):
            continue
        if math.isfinite(value):
            values.append((key, value))
    if side == "SELL":
        if making_amount is not None:
            try:
                value = float(making_amount)
                if math.isfinite(value):
                    values.append(("making_amount", value))
            except (TypeError, ValueError):
                pass
    elif taking_amount is not None:
        try:
            value = float(taking_amount)
            if math.isfinite(value):
                values.append(("taking_amount", value))
        except (TypeError, ValueError):
            pass
    positives = [(k, v) for k, v in values if v > 0]
    zeros = [k for k, v in values if v == 0]
    if positives and zeros:
        return f"{zeros[0]}=0 but {positives[0][0]}>0"
    if len(positives) >= 2:
        ref_k, ref_v = positives[0]
        for key, value in positives[1:]:
            if abs(value - ref_v) > 1e-6:
                return f"{ref_k}={ref_v} != {key}={value}"
    return ""


# Size aliases in the order the user channel / REST detail reads them
# (user_ws._first_number starts at size_matched, unlike the place response).
_USER_SIZE_ALIAS_ORDER = (
    "size_matched", "sizeMatched", "matched_size", "filled_size",
    "size_filled", "filledSize", "filledQty",
)


def contradictory_order_fields(data: dict, intent) -> str:
    """Shared contradiction check for user events, REST snapshots and REST details.

    Returns a reason when the numeric fields of one order event / detail cannot
    describe a single fill result, else "". Present-but-invalid numbers are
    handled separately (invalid_order_numeric_fields); this assumes they were
    already rejected.

    Contradictions:
    - one share-size alias explicitly 0 while another is positive;
    - explicit zero share size while the share-side amount (BUY taking_amount,
      SELL making_amount) or the cash-side amount is positive;
    - two positive share-size aliases that disagree AND the share-side amount is
      absent or equals the size the caller would apply (the first alias).
      When the share-side amount is present but disagrees with the first alias,
      the existing share/amount check defers the fill to unconfirmed and keeps
      the lock, which is preserved unchanged.
    A share-side amount that merely lags the reported size (e.g. size_matched=5,
    taking_amount=4 with no second size alias) is NOT a contradiction here.
    """
    if not isinstance(data, dict):
        return ""
    side = str(getattr(getattr(intent, "side", None), "value", getattr(intent, "side", "")) or "").upper()
    is_sell = side == "SELL"
    sizes: list[tuple[str, float]] = []
    for key in _USER_SIZE_ALIAS_ORDER:
        if key not in data or data.get(key) is None or data.get(key) == "":
            continue
        if isinstance(data.get(key), bool):
            continue
        try:
            value = float(data.get(key))
        except (TypeError, ValueError, OverflowError):
            continue
        if math.isfinite(value) and value >= 0:
            sizes.append((key, value))

    def _amt(*keys):
        for key in keys:
            if key in data and data.get(key) is not None and data.get(key) != "":
                if isinstance(data.get(key), bool):
                    return None
                try:
                    v = float(data.get(key))
                except (TypeError, ValueError, OverflowError):
                    return None
                return v if math.isfinite(v) else None
        return None

    making = _amt("making_amount", "makingAmount")
    taking = _amt("taking_amount", "takingAmount")
    share_amt = making if is_sell else taking
    cash_amt = taking if is_sell else making
    share_name = "making_amount" if is_sell else "taking_amount"
    cash_name = "taking_amount" if is_sell else "making_amount"

    positives = [(k, v) for k, v in sizes if v > 0]
    zeros = [k for k, v in sizes if v == 0]
    if positives and zeros:
        return f"contradictory zero fill ({zeros[0]}=0 but {positives[0][0]}>0)"
    if zeros and not positives:
        if share_amt is not None and share_amt > 0:
            return f"contradictory zero fill ({zeros[0]}=0 but {share_name}>0)"
        if cash_amt is not None and cash_amt > 0:
            return "contradictory zero fill (zero shares but positive cash amount)"
    if not sizes:
        # No share-size alias at all: an explicit zero share-side amount with a
        # positive cash amount is still contradictory only if a size is known;
        # without a size the caller already refuses to terminalise. Nothing here.
        return ""
    if len(positives) >= 2:
        ref_k, ref_v = positives[0]
        for key, value in positives[1:]:
            if abs(value - ref_v) > 1e-6:
                chosen = sizes[0][1]
                if share_amt is not None and abs(share_amt - chosen) > 1e-6:
                    # Share-side amount disagrees with the applied size: the
                    # existing increment check defers to unconfirmed (locked).
                    return ""
                return f"contradictory share fields ({ref_k}={ref_v} != {key}={value})"
    return ""


def interpret_execution(resp, intent: OrderIntent) -> FillResult:
    """Decide whether a response is a real fill. Ambiguous results are not fills.

    Dry-run responses explicitly flagged dry_run=True and success=True are
    simulated fills. If filled_size is present (FAK partial), only that size
    is booked; the remainder is treated as cancelled, never as a resting order.
    A live response with only success=True (order accepted / posted) is not a fill.
    """
    data = _as_dict(resp)
    if not data:
        return FillResult(False, 0.0, "non-dict or empty execution response")

    # Explicit dry-run simulated fill (never used as a live success shortcut).
    if data.get("dry_run") is True and data.get("success") is True:
        if "filled_size" in data and data.get("filled_size") is not None:
            try:
                filled = float(data["filled_size"])
            except (TypeError, ValueError):
                filled = 0.0
            if filled <= 0:
                return FillResult(False, 0.0, "dry_run_fak_no_fill")
            # 超填按实际成交份额记账，不得裁成意图数量。
            booked = filled
            reason = "dry_run_fak_fill" if data.get("fak") else "dry_run_partial_fill"
            # Carry the simulated USDC paid/received so the ledger books the
            # actual simulated spend (e.g. an amount-sized buy that filled
            # more shares at a better price) instead of shares x quoted price.
            sim_taking = _first_number(data, ("taking_amount",))
            sim_making = _first_number(data, ("making_amount",))
            if data.get("fak") and sim_taking is not None and sim_making is not None \
                    and sim_taking > 0 and sim_making > 0:
                return FillResult(True, booked, reason,
                                  taking_amount=sim_taking, making_amount=sim_making)
            return FillResult(True, booked, reason)
        return FillResult(True, float(intent.size), "dry_run_assumed_fill")

    # Unwrap nested CLOB payloads so a matched fill is booked even when the
    # immediate top-level body looks ambiguous.
    data = _merge_exec_payload(data)
    status = str(data.get("status") or data.get("order_status") or data.get("orderStatus") or "").strip().lower()
    taking_amount = _first_number(data, ("taking_amount", "takingAmount"))
    making_amount = _first_number(data, ("making_amount", "makingAmount"))
    filled_size = _first_number(data, (
        "filled_size", "size_matched", "sizeMatched", "matched_size",
        "size_filled", "filledSize", "filledQty",
    ))
    if filled_size is None:
        # FAK buys report shares in taking_amount; FAK sells report shares in making_amount.
        side = getattr(intent.side, "value", intent.side)
        if str(side).upper() == "SELL" and making_amount is not None:
            filled_size = making_amount
        elif str(side).upper() != "SELL" and taking_amount is not None:
            filled_size = taking_amount
    if filled_size is None:
        filled_size = _size_from_trades(data)

    # Present-but-invalid numerics (unparseable / negative / NaN / Inf) are
    # unknown — never ordinary zero-fill retry.
    invalid = _invalid_numeric_fields(data)
    if invalid:
        return FillResult(False, 0.0, f"execution_result_unknown: {invalid}")
    for label, value in (
        ("filled_size", filled_size),
        ("taking_amount", taking_amount),
        ("making_amount", making_amount),
    ):
        if value is None:
            continue
        if not math.isfinite(value) or value < 0:
            return FillResult(False, 0.0, f"execution_result_unknown: {label} invalid")

    # Share-side and cash contradictions must run before ordinary zero-fill
    # exits (no match, canceled/unfilled), which would otherwise treat the
    # response as a definite zero fill and allow an ordinary retry.
    share_conflict = _share_side_conflict(data, intent, taking_amount, making_amount)
    if share_conflict:
        kind = (
            "contradictory zero fill"
            if "=0 but" in share_conflict
            else "contradictory share fields"
        )
        return FillResult(
            False, 0.0,
            f"execution_result_unknown: {kind} ({share_conflict})",
        )

    err_text = _exec_error_text(data)
    no_match = any(marker in err_text for marker in _NO_MATCH_MARKERS)
    # A clearly matched positive fill wins over a wrapper error string.
    has_positive_fill = (
        filled_size is not None and filled_size > 0 and status not in _UNFILLED_STATUSES
    )

    looks_zero_path = (
        (no_match and not has_positive_fill)
        or status in _UNFILLED_STATUSES
        or (filled_size is not None and filled_size == 0)
    )
    if looks_zero_path or (filled_size is not None and filled_size <= 0):
        contradiction = _zero_fill_contradiction(
            data, intent, status, taking_amount, making_amount,
        )
        if contradiction:
            return FillResult(
                False, 0.0,
                f"execution_result_unknown: contradictory zero fill ({contradiction})",
            )

    if no_match and not has_positive_fill:
        return FillResult(False, 0.0, "no orders found to match")
    # status=live / size 0 is not a fill (user channel confirms later if needed).
    if status in _UNFILLED_STATUSES:
        return FillResult(False, 0.0, f"status={status}")
    if filled_size is not None:
        if filled_size < 0:
            return FillResult(
                False, 0.0,
                "execution_result_unknown: filled_size negative",
            )
        if filled_size == 0:
            # Exact zero only (negatives / NaN already rejected above).
            return FillResult(False, 0.0, f"filled_size={filled_size}")
        # 超填（例如意图 6.41、成交 6.7776）按实际份额记账。
        booked = float(filled_size)
        return FillResult(
            True, booked, f"filled_size={booked} status={status or 'n/a'}",
            taking_amount=taking_amount, making_amount=making_amount,
        )
    if status in _FILLED_STATUSES:
        # Status claims a fill but no quantity was given — do not assume full size.
        return FillResult(False, 0.0, f"status={status} but no filled size")
    if is_execution_unknown(data):
        msg = str(data.get("message") or data.get("reason") or "unknown")
        return FillResult(False, 0.0, f"execution_result_unknown: {msg}")
    if data.get("success") is True or data.get("ok") is True:
        # Accepted ACK without order status / fill size / fill amounts: outcome
        # unknown — must not enter ordinary reject cooldown / retry.
        return FillResult(
            False, 0.0,
            "execution_result_unknown: success ack without fill size/status",
        )
    # EXEC_ERROR with a network-ish message is unknown even without the flag.
    code = str(data.get("code") or "").upper()
    msg = str(data.get("message") or data.get("reason") or "")
    if code == "EXEC_ERROR" and is_network_result_unknown(msg):
        return FillResult(False, 0.0, f"execution_result_unknown: {msg}")
    # Definite local/business rejects (balance, allowance, InsufficientLiquidity,
    # pre-check, invalid price/size): ordinary reject, not result-unknown.
    if code == "EXEC_ERROR" and msg and is_definite_client_reject(msg):
        return FillResult(False, 0.0, msg)
    if msg and is_definite_client_reject(msg) and data.get("ok") is False:
        return FillResult(False, 0.0, msg)
    # After a remote place call, generic EXEC_ERROR that is not a definite
    # client/business reject (e.g. HTTP 500) is result-unknown.
    if code == "EXEC_ERROR" and msg and not is_definite_client_reject(msg):
        return FillResult(False, 0.0, f"execution_result_unknown: {msg}")
    if code in {"EXEC_UNKNOWN", "RESULT_UNKNOWN", "SUBMIT_UNKNOWN"}:
        return FillResult(False, 0.0, f"execution_result_unknown: {msg or code}")
    # Remaining ambiguous bodies: treat as unknown, not ordinary miss.
    return FillResult(False, 0.0, "execution_result_unknown: ambiguous execution response")


def is_definite_zero_fill_reason(reason: str | None) -> bool:
    """True when interpret_execution has already shown the order is done and unfilled.

    Definite FAK / cancelled zeros (status=unfilled, filled_size=0, no match,
    status=canceled, and other terminal unfilled statuses) qualify. Ambiguous
    acks such as success=True without a fill size, a missing payload, or a
    still-resting status=live/open/delayed/resting do not.
    """
    if reason is None:
        return False
    text = str(reason).strip()
    if not text:
        return False
    lowered = text.lower()
    if "no orders found to match" in lowered:
        return True
    if lowered == "dry_run_fak_no_fill":
        return True
    if lowered.startswith("filled_size="):
        raw = text.split("=", 1)[1].split()[0]
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return False
        # Only a validated exact zero is definite; negatives / NaN / Inf are not.
        return math.isfinite(value) and value == 0.0
    if lowered.startswith("status="):
        if "but no filled size" in lowered:
            return False
        status = lowered[len("status="):].split()[0].strip()
        return status in _TERMINAL_UNFILLED_STATUSES
    return False


_NETWORK_UNKNOWN_MARKERS = (
    "timed out",
    "timeout",
    "read timed out",
    "connect timeout",
    "connection reset",
    "connection aborted",
    "connection refused",  # may be before send; still treat unknown if raised mid-call
    "broken pipe",
    "incomplete read",
    "remotely closed",
    "temporarily unavailable",
    "network is unreachable",
    "name or service not known",
    "nodename nor servname",
    "ssl",
    "eof occurred",
    "connection error",
    "server disconnected",
    "protocol error",
)


def is_network_result_unknown(exc_or_msg) -> bool:
    """True when an exception/message means the send may have reached the exchange.

    Read timeouts, connection drops mid-request, and similar errors do not prove
    the order was rejected or never accepted. Callers must not treat these as
    ordinary misses that clear submitting and enter a short cooldown retry.
    """
    if exc_or_msg is None:
        return False
    if isinstance(exc_or_msg, BaseException):
        name = type(exc_or_msg).__name__.lower()
        text = f"{name} {exc_or_msg}".lower()
        if "timeout" in name or name.endswith("timeout"):
            return True
        if "connection" in name or name in {
            "oserror", "ioerror", "brokenpipeerror", "connectionreseterror",
            "connectionabortederror", "connectionrefusederror", "timeouterror",
            "incompleteread", "chunkedencodingerror",
        }:
            # ConnectionRefusedError often means never connected; still fail-closed
            # as unknown once place_* has been entered (request may be ambiguous).
            return True
    else:
        text = str(exc_or_msg).lower()
    if not text.strip():
        return False
    # Definite client-side rejects that never hit the matching engine.
    if "insufficientliquidity" in text.replace(" ", "").lower():
        return False
    if "pre_check" in text or "precheck" in text:
        return False
    return any(marker in text for marker in _NETWORK_UNKNOWN_MARKERS)


def is_execution_unknown(resp) -> bool:
    """True when a place response means 'sent, outcome unknown'."""
    data = _as_dict(resp)
    if not data:
        return False
    if data.get("result_unknown") is True:
        return True
    code = str(data.get("code") or "").upper()
    if code in {"EXEC_UNKNOWN", "RESULT_UNKNOWN", "SUBMIT_UNKNOWN"}:
        return True
    reason = str(data.get("message") or data.get("reason") or "")
    if code == "EXEC_ERROR" and is_network_result_unknown(reason):
        return True
    return False



def _fak_exception_is_no_match(exc_or_msg) -> bool:
    """True when a FAK place exception is the official unmatched/killed miss."""
    if exc_or_msg is None:
        return False
    text = str(exc_or_msg).lower()
    return any(marker in text for marker in _NO_MATCH_MARKERS)


def unknown_execution_response(exc_or_msg) -> dict:
    """Build the standard unknown-result payload for place_* exception paths."""
    msg = str(exc_or_msg)
    return {
        "ok": False,
        "code": "EXEC_UNKNOWN",
        "message": msg,
        "result_unknown": True,
        "reason": f"execution_result_unknown: {msg}",
    }


def _side_is_sell(intent) -> bool:
    if intent is None:
        return False
    return str(getattr(intent.side, "value", intent.side) or "").upper() == "SELL"


def official_amounts_usable(intent, making_amount, taking_amount) -> bool:
    """True when the official USDC paid/received for this fill is known and positive.

    A create-order ack with making/taking 0 is not a usable amount (and, with
    status=live, is not a fill). Fee is already included in the official amount.
    """
    # Every present amount must be parseable, not bool, finite and non-negative;
    # otherwise the pair is not usable (e.g. making_amount=inf must never reach
    # the ledger, where float("inf") > 0 would otherwise pass).
    if _amount_field_invalid(making_amount) or _amount_field_invalid(taking_amount):
        return False
    try:
        making = None if making_amount is None or making_amount == "" else float(making_amount)
        taking = None if taking_amount is None or taking_amount == "" else float(taking_amount)
    except (TypeError, ValueError, OverflowError):
        return False
    if _side_is_sell(intent):
        return taking is not None and math.isfinite(taking) and taking > 0
    return making is not None and math.isfinite(making) and making > 0


def _amount_field_invalid(value) -> bool:
    """True when a present amount is bool / unparseable / non-finite / negative."""
    if value is None or value == "":
        return False
    if isinstance(value, bool):
        return True
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return True
    return (not math.isfinite(number)) or number < 0


def official_amount_invalid(value) -> bool:
    """Public alias: present amount is bool / unparseable / non-finite / negative."""
    return _amount_field_invalid(value)


def extract_official_fill_amounts(payload, intent=None) -> dict:
    """Pull filled size / making / taking from an official order or trade body."""
    data = _as_dict(payload)
    if not data:
        return {"filled_size": None, "making_amount": None, "taking_amount": None}
    data = _merge_exec_payload(data)
    making = _first_number(data, ("making_amount", "makingAmount"))
    taking = _first_number(data, ("taking_amount", "takingAmount"))
    filled = _first_number(data, (
        "filled_size", "size_matched", "sizeMatched", "matched_size",
        "size_filled", "filledSize", "filledQty",
    ))
    if filled is None:
        if _side_is_sell(intent) and making is not None:
            filled = making
        elif not _side_is_sell(intent) and taking is not None:
            filled = taking
        else:
            filled = _size_from_trades(data)
    trades = data.get("trades") or data.get("fills") or data.get("matched_trades")
    if isinstance(trades, list) and trades:
        trade_making = 0.0
        trade_taking = 0.0
        seen_m = seen_t = False
        for row in trades:
            if not isinstance(row, dict):
                continue
            m = _first_number(row, ("making_amount", "makingAmount"))
            t = _first_number(row, ("taking_amount", "takingAmount"))
            if m is not None:
                trade_making += m
                seen_m = True
            if t is not None:
                trade_taking += t
                seen_t = True
        if making is None and seen_m:
            making = trade_making
        if taking is None and seen_t:
            taking = trade_taking
    return {"filled_size": filled, "making_amount": making, "taking_amount": taking}


def _amounts_from_lookup_payload(found, intent):
    making = taking = None
    if isinstance(found, dict):
        extracted = extract_official_fill_amounts(found, intent)
        making = found.get("making_amount", found.get("makingAmount", extracted["making_amount"]))
        taking = found.get("taking_amount", found.get("takingAmount", extracted["taking_amount"]))
        if making is None:
            making = extracted["making_amount"]
        if taking is None:
            taking = extracted["taking_amount"]
    elif isinstance(found, (tuple, list)) and len(found) >= 2:
        making, taking = found[0], found[1]
    return making, taking


def resolve_fill_amounts(intent, making_amount, taking_amount, *,
                         lookup=None, order_id=None,
                         booked_making=None, booked_taking=None,
                         lookup_attempts: int = 3):
    """Prefer the official USDC paid/received, including later order/trade lookups.

    `lookup(order_id, intent)` may return a dict or (making, taking). Cumulative
    official amounts are converted to an increment using booked_making/taking.
    The lookup is retried up to lookup_attempts times. If it is still unusable,
    the original values are returned; the live caller must not book quote+fee.
    """
    # Raw amounts: an invalid present value (unparseable / bool / NaN / Inf /
    # negative) is never usable and never carried forward.
    raw_invalid = _amount_field_invalid(making_amount) or _amount_field_invalid(taking_amount)
    if not raw_invalid and official_amounts_usable(intent, making_amount, taking_amount):
        return making_amount, taking_amount
    attempts = max(1, int(lookup_attempts or 1))
    last_making = None if raw_invalid else making_amount
    last_taking = None if raw_invalid else taking_amount
    for _ in range(attempts):
        found = None
        if callable(lookup) and order_id:
            try:
                found = lookup(order_id, intent)
            except Exception:
                found = None
        making, taking = _amounts_from_lookup_payload(found, intent)
        if making is None and taking is None:
            making, taking = last_making, last_taking
        # Lookup result validation: invalid lookup amounts are dropped entirely
        # (treated as "no official amount"), so the caller defers / keeps waiting.
        if _amount_field_invalid(making) or _amount_field_invalid(taking):
            last_making, last_taking = None, None
            if not (callable(lookup) and order_id):
                break
            continue
        if making is not None and booked_making is not None and not _amount_field_invalid(booked_making):
            try:
                making = float(making) - float(booked_making)
            except (TypeError, ValueError):
                pass
        if taking is not None and booked_taking is not None and not _amount_field_invalid(booked_taking):
            try:
                taking = float(taking) - float(booked_taking)
            except (TypeError, ValueError):
                pass
        # Increment validation after subtracting already-booked amounts.
        if _amount_field_invalid(making) or _amount_field_invalid(taking):
            last_making, last_taking = None, None
            if not (callable(lookup) and order_id):
                break
            continue
        if official_amounts_usable(intent, making, taking):
            return making, taking
        last_making, last_taking = making, taking
        # Nothing more to retry if there is no lookup.
        if not (callable(lookup) and order_id):
            break
    return last_making, last_taking


def should_book_official_fill(intent, making_amount, taking_amount, *, dry_run: bool = False) -> bool:
    """Live fills book only when official USDC paid/received is known.

    Dry-run may still book a simulated or quoted amount. Live must not fall
    back to quote+fee; wait for a later official making or leave the fill
    unbooked (fail closed), rather than invent a cost.
    """
    if dry_run:
        return True
    return official_amounts_usable(intent, making_amount, taking_amount)


def _format_order_line(record: dict) -> str:
    return json.dumps(record, ensure_ascii=False, default=str) + "\n"



DEFAULT_UNWIND_MAX_SLIP = Decimal("0.05")


def unwind_sell_hard_floor(entry_price, slip=None, **fee_kwargs) -> Decimal | None:
    """Lowest sell price allowed for an unwind.

    Price-only form is entry_price - slip. When fee kwargs are supplied
    (shares, entry_fee, fee_rate, ...), raise the floor so round-trip taker
    fees stay inside the same slip protection. Missing fee schedules return
    None (fail closed). Unknown/empty fee kwargs keep the legacy price-only
    floor for callers that have not yet attached fee fields.
    """
    from polymarket_arb_paper.fees import fee_aware_unwind_sell_floor

    cap = DEFAULT_UNWIND_MAX_SLIP if slip is None else Decimal(str(slip))
    if cap < 0:
        cap = Decimal("0")
    use_fees = bool(fee_kwargs) and (
        fee_kwargs.get("fee_schedule_missing")
        or fee_kwargs.get("fee_rate") is not None
        or fee_kwargs.get("shares") is not None
    )
    if use_fees:
        return fee_aware_unwind_sell_floor(
            entry_price,
            cap,
            fee_kwargs.get("shares"),
            fee_kwargs.get("entry_fee") or 0,
            fee_kwargs.get("fee_rate") or 0,
            fee_kwargs.get("fee_exponent") or Decimal("1"),
            fee_schedule_missing=bool(fee_kwargs.get("fee_schedule_missing")),
            tick=fee_kwargs.get("tick") or Decimal("0.01"),
        )
    floor = Decimal(str(entry_price)) - cap
    if floor <= 0:
        floor = Decimal("0.001")
    return floor


def unwind_buy_hard_ceiling(entry_price, slip=None) -> Decimal:
    """Highest buy-back price allowed for an unwind: entry_price + slip cap."""
    cap = DEFAULT_UNWIND_MAX_SLIP if slip is None else Decimal(str(slip))
    if cap < 0:
        cap = Decimal("0")
    ceil = Decimal(str(entry_price)) + cap
    if ceil >= 1:
        ceil = Decimal("0.999")
    return ceil


def _intent_fee_kwargs(intent) -> dict:
    """Fee fields from an unwind intent, if present."""
    if getattr(intent, "fee_schedule_missing", False):
        return {"fee_schedule_missing": True}
    rate = getattr(intent, "fee_rate", None)
    if rate is None:
        return {}
    return {
        "shares": getattr(intent, "size", None),
        "entry_fee": getattr(intent, "entry_fee", None) or 0,
        "fee_rate": rate,
        "fee_exponent": getattr(intent, "fee_exponent", None) or Decimal("1"),
        "fee_schedule_missing": False,
        "tick": getattr(intent, "tick_size", None) or Decimal("0.01"),
    }


def effective_unwind_sell_floor(intent) -> Decimal | None:
    """Combine this step's min_price with the entry-price slip/fee floor.

    An unwind sell must never be priced worse than the fee-aware hard floor.
    Missing fee schedules fail closed (None).
    """
    floor = None
    min_price = getattr(intent, "min_price", None)
    if min_price is not None:
        floor = Decimal(str(min_price))
    kind = str(getattr(intent, "kind", "") or "")
    entry = getattr(intent, "entry_price", None)
    if kind == "unwind" and entry is not None:
        hard = unwind_sell_hard_floor(
            entry,
            getattr(intent, "unwind_max_slip", None),
            **_intent_fee_kwargs(intent),
        )
        if hard is None:
            return None
        floor = hard if floor is None else max(floor, hard)
    return floor


def _dry_run_taker_fee_usdc(intent: OrderIntent, shares: float, price: float) -> float:
    """Taker fee for a dry-run buy fill; 0 when the intent has no fee schedule."""
    rate = getattr(intent, "fee_rate", None)
    if rate is None:
        return 0.0
    try:
        from polymarket_arb_paper.fees import d, taker_fee
        exp = getattr(intent, "fee_exponent", None)
        if exp is None:
            exp = 1
        fee = taker_fee(d(shares), d(price), d(rate), d(exp))
        return float(fee) if fee > 0 else 0.0
    except Exception:
        return 0.0


def simulate_fak_fill(intent: OrderIntent, book_levels=None) -> dict:
    """Simulate a FAK fill: take available size down to the floor, cancel the rest.

    book_levels is a list of (price, size) from best to worse: bids for a sell,
    asks for a buy. With no book, the paper path fills the full size at the
    intended price (or reports a zero fill if the caller set filled_size=0).
    The response is never a resting live/open order.
    """
    wanted = float(intent.size)
    side = str(getattr(intent.side, "value", intent.side)).upper()
    sell_floor = effective_unwind_sell_floor(intent) if side == "SELL" else None
    buy_cap = None
    if side != "SELL":
        buy_cap = float(intent.max_price) if intent.max_price is not None else None
        entry = getattr(intent, "entry_price", None)
        if str(getattr(intent, "kind", "") or "") == "unwind" and entry is not None:
            hard = float(unwind_buy_hard_ceiling(entry, getattr(intent, "unwind_max_slip", None)))
            buy_cap = hard if buy_cap is None else min(buy_cap, hard)
    if book_levels is None:
        px = float(intent.price)
        # No book: only fill at the intended price if it already respects the cap.
        if side == "SELL" and sell_floor is not None and px < float(sell_floor) - 1e-12:
            filled = 0.0
            avg = px
        elif side != "SELL" and buy_cap is not None and px > buy_cap + 1e-12:
            filled = 0.0
            avg = px
        else:
            filled = wanted
            avg = px
    else:
        floor = float(sell_floor) if sell_floor is not None else None
        cap = buy_cap
        filled = 0.0
        notional = 0.0
        remaining = wanted
        for px, sz in book_levels:
            px, sz = float(px), float(sz)
            if side == "SELL":
                if floor is not None and px < floor - 1e-12:
                    break
            else:
                if cap is not None and px > cap + 1e-12:
                    break
            take = min(remaining, sz)
            if take <= 0:
                continue
            filled += take
            notional += take * px
            remaining -= take
            if remaining <= 1e-12:
                break
        avg = (notional / filled) if filled > 0 else float(intent.price)
    cancelled = max(0.0, wanted - filled)
    success = True
    status = "matched" if cancelled <= 1e-12 and filled > 0 else ("partial" if filled > 0 else "unfilled")
    data = {
        "success": success,
        "fak": True,
        "order_type": "FAK",
        "filled_size": filled,
        "cancelled_size": cancelled,
        "status": status,
        "resting": False,
    }
    if side == "SELL":
        data["making_amount"] = filled
        data["taking_amount"] = filled * avg
    else:
        data["taking_amount"] = filled
        # Fee-inclusive USDC paid, matching live official making_amount.
        spent = filled * avg
        fee = _dry_run_taker_fee_usdc(intent, filled, avg) if filled > 0 else 0.0
        data["making_amount"] = spent + fee
        if fee > 0:
            data["fee_amount"] = fee
    return data


# Same staleness threshold as main.BOOK_STALE_SEC: a quote older than this,
# or whose time cannot be confirmed, is stale.
DRY_RUN_BOOK_STALE_SEC = 30


def fak_buy_amount_basis(intent: OrderIntent, cap, tick=None):
    """Price used to size the USDC amount of a FAK buy.

    Default (amount_price unset, e.g. first leg): the cap, i.e. the historical
    amount = size x cap. When intent.amount_price is set (second leg: the
    current executable ask), use it, floored to tick like the cap, but never
    above the cap. An invalid amount_price falls back to the cap.
    """
    from decimal import ROUND_DOWN
    raw = getattr(intent, "amount_price", None)
    if raw is None:
        return cap
    try:
        basis = Decimal(str(raw))
    except Exception:
        return cap
    if not basis.is_finite() or basis <= 0:
        return cap
    try:
        tick_d = Decimal(str(tick)) if tick is not None else None
    except Exception:
        tick_d = None
    if tick_d is not None and Decimal("0") < tick_d < Decimal("1"):
        basis = (basis / tick_d).to_integral_value(rounding=ROUND_DOWN) * tick_d
    if basis <= 0:
        return cap
    return min(basis, cap)


def dry_run_fak_buy_amount(intent: OrderIntent):
    """USDC amount a live FAK buy would submit: size x cap (or size x
    amount_price when set), cap floored to tick, amount floored to cents.
    Mirrors LiveExecutor._place_fak (read-only mirror).

    Returns (amount, cap) as Decimals.
    """
    from decimal import ROUND_DOWN
    price = Decimal(str(intent.price))
    cap = Decimal(str(intent.max_price)) if intent.max_price is not None else price
    tick = getattr(intent, "tick_size", None)
    try:
        tick = Decimal(str(tick)) if tick is not None else None
    except Exception:
        tick = None
    if tick is not None and Decimal("0") < tick < Decimal("1"):
        cap = (cap / tick).to_integral_value(rounding=ROUND_DOWN) * tick
    entry = getattr(intent, "entry_price", None)
    if str(getattr(intent, "kind", "") or "") == "unwind" and entry is not None:
        hard = Decimal(str(unwind_buy_hard_ceiling(entry, getattr(intent, "unwind_max_slip", None))))
        cap = min(cap, hard)
    basis = fak_buy_amount_basis(intent, cap, tick)
    amount = (Decimal(str(intent.size)) * basis).quantize(Decimal("0.01"), rounding=ROUND_DOWN)
    return amount, cap


def simulate_fak_buy_by_amount(intent: OrderIntent, book_levels) -> dict:
    """Dry-run FAK buy sized by USDC amount, like the live market FAK buy.

    Spends `amount = size x cap` against observed asks (best first). Shares
    at each level = min(level size, remaining amount / level price). Stops
    when the amount is used up or a level is above the cap. Shares received
    may exceed the intended size (overfill); they are kept, not clipped.
    """
    amount, cap = dry_run_fak_buy_amount(intent)
    wanted = float(intent.size)
    remaining = amount
    filled = Decimal("0")
    spent = Decimal("0")
    for px, sz in book_levels or []:
        px = Decimal(str(px))
        sz = Decimal(str(sz))
        if px <= 0 or sz <= 0:
            continue
        if px > cap:
            break
        if remaining <= 0:
            break
        level_cost = px * sz
        if level_cost <= remaining:
            take = sz
            cost = level_cost
        else:
            take = remaining / px
            cost = remaining
        filled += take
        spent += cost
        remaining -= cost
        if remaining <= Decimal("0.000000001"):
            remaining = Decimal("0")
            break
    filled_f = float(filled)
    spent_f = float(spent)
    amount_left = float(remaining)
    if filled_f <= 0:
        status = "unfilled"
    elif remaining <= 0:
        status = "matched"
    else:
        status = "partial"
    avg_px = (spent_f / filled_f) if filled_f > 0 else float(cap)
    fee = _dry_run_taker_fee_usdc(intent, filled_f, avg_px) if filled_f > 0 else 0.0
    out = {
        "success": True,
        "fak": True,
        "order_type": "FAK",
        "filled_size": filled_f,
        "cancelled_size": max(0.0, wanted - filled_f),
        "status": status,
        "resting": False,
        "taking_amount": filled_f,
        # Fee-inclusive so dry-run cash matches live official making.
        "making_amount": spent_f + fee,
        "buy_amount_usdc": float(amount),
        "buy_amount_unspent": amount_left,
        "buy_cap": float(cap),
        "overfill_size": max(0.0, filled_f - wanted),
    }
    if fee > 0:
        out["fee_amount"] = fee
    return out


class DryRunExecutor:
    """纸面执行器：按意图模拟成交，记录到 orders.jsonl。

    FAK 单只吃到下限/上限之内的量，剩余视为立即取消，不留挂单。
    未提供盘口时，纸面路径按意图价全额成交（仍标记 fak，resting=False）。
    """
    def __init__(self, log_path="orders.jsonl"):
        self.log_path = Path(log_path)
        self._record_sink = None
        # Optional [(price, size), ...] used by tests to model partial FAK fills.
        self.fak_book_levels = None
        # Dry-run book-walk: when True and no explicit fak_book_levels, FAK
        # fills walk the observed book of intent.token_id (asks for a buy,
        # bids for a sell). The runtime binds the BookStore in dry-run only.
        self.use_observed_book = False
        self._book_source = None

    def bind_book_source(self, source) -> None:
        """Read observed books from *source* (BookStore or callable token->Book)."""
        self._book_source = source
        self.use_observed_book = True

    def _observed_book(self, token_id: str):
        src = self._book_source
        if src is None:
            return None
        getter = getattr(src, "get", None)
        if callable(getter):
            return getter(str(token_id))
        if callable(src):
            return src(str(token_id))
        return None

    def _simulate_fak(self, intent: OrderIntent, levels) -> dict:
        side = str(getattr(intent.side, "value", intent.side)).upper()
        if side != "SELL" and levels is not None:
            return simulate_fak_buy_by_amount(intent, levels)
        return simulate_fak_fill(intent, levels)

    def observed_fak_levels(self, intent: OrderIntent):
        """Snapshot [(price, size), ...] best first from the observed book.

        Returns (levels, note). levels == [] means the book was observed but
        has no liquidity on that side (FAK fills nothing). levels is None when
        no usable book was observed (missing or too old): fail closed.
        """
        book = None
        for _ in range(3):
            try:
                book = self._observed_book(intent.token_id)
                if book is None:
                    return None, "no_observed_book"
                side = str(getattr(intent.side, "value", intent.side)).upper()
                raw = dict(book.bids if side == "SELL" else book.asks)
                from polymarket_arb_paper.books import book_is_stale
                stale = book_is_stale(book, time.time(), DRY_RUN_BOOK_STALE_SEC)
                break
            except RuntimeError:
                # Book mutated by the event loop while copying in a worker thread.
                continue
        else:
            return None, "book_snapshot_failed"
        if stale:
            return None, "observed_book_stale"
        levels = sorted(
            ((float(px), float(sz)) for px, sz in raw.items() if float(sz) > 0),
            key=lambda lv: lv[0],
            reverse=(str(getattr(intent.side, "value", intent.side)).upper() == "SELL"),
        )
        return levels, "observed_book"

    def set_record_sink(self, sink) -> None:
        """If set, order records are handed to the sink instead of a sync append."""
        self._record_sink = sink

    def _emit_record(self, record: dict) -> None:
        line = _format_order_line(record)
        if self._record_sink is not None:
            self._record_sink(line)
            return
        with self.log_path.open("a", encoding="utf-8") as f:
            f.write(line)

    def place_limit_order(self, intent: OrderIntent) -> dict:
        from order_guard import prepare_order, precheck_response

        prepared, err = prepare_order(intent)
        if err:
            record = {
                "ts": time.strftime("%Y-%m-%dT%H:%M:%S"),
                "mode": "DRY_RUN",
                "precheck": True,
                "error": err,
                **asdict(intent),
                "side": intent.side.value,
            }
            self._emit_record(record)
            print(f"[DRY-RUN] PRE_CHECK 拒绝: {err}")
            return precheck_response(err, dry_run=True)
        intent = prepared
        order_id = f"dry-{uuid.uuid4().hex[:12]}"
        book_note = None
        if intent.fak:
            levels = self.fak_book_levels
            if levels is None and self.use_observed_book:
                levels, book_note = self.observed_fak_levels(intent)
                if levels is None:
                    # No usable observed book: do not assume a fill at the
                    # intended price. FAK is treated as killed (zero fill).
                    result = simulate_fak_fill(intent, [])
                    result["reason"] = f"dry_run_fak_no_book:{book_note}"
                    print(f"[DRY-RUN] FAK 没有可用的观察盘口（{book_note}），按未成交处理")
                else:
                    result = self._simulate_fak(intent, levels)
            else:
                result = self._simulate_fak(intent, levels)
            result.update({"order_id": order_id, "dry_run": True})
            if book_note is not None:
                result["book_source"] = book_note
                result["book_levels_used"] = len(levels) if levels is not None else 0
        else:
            result = {"success": True, "order_id": order_id, "dry_run": True, "filled_size": float(intent.size), "resting": False}
        record = {
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S"),
            "mode": "DRY_RUN",
            "order_id": order_id,
            **asdict(intent),
            "side": intent.side.value,
            "response": {k: result[k] for k in result if k != "order_id"},
        }
        self._emit_record(record)
        print(f"[DRY-RUN] {intent.side.value} {intent.size} @ {intent.price} "
              f"token={intent.token_id[:16]}... | {intent.reason}")
        return result


def _relayer_api_key_from_env():
    """Build a RelayerApiKey from RELAYER_API_KEY + RELAYER_API_KEY_ADDRESS.

    Returns None (original client behaviour) when either is missing/blank or
    when the SDK rejects the pair. Logs only whether it is attached; never the
    key or the address.
    """
    import os

    key = str(os.getenv('RELAYER_API_KEY') or '').strip()
    address = str(os.getenv('RELAYER_API_KEY_ADDRESS') or '').strip()
    if not key and not address:
        return None
    if not key or not address:
        missing = 'RELAYER_API_KEY' if not key else 'RELAYER_API_KEY_ADDRESS'
        print(f'[LIVE] Relayer key 未启用：缺少 {missing}，按原方式创建客户端')
        return None
    try:
        from polymarket import RelayerApiKey
        return RelayerApiKey(key=key, address=address)
    except Exception as e:  # noqa: BLE001
        print(f'[LIVE] Relayer key 无法使用（{type(e).__name__}），按原方式创建客户端')
        return None


class LiveExecutor:
    """实盘执行器：基于官方统一 SDK（polymarket-client，import 名为 polymarket）。

    SecureClient.create() 一步完成 L1 认证、L2 API 凭证派生、钱包类型识别：
    Deposit Wallet 账户自动走 POLY_1271 / ERC-7739 包裹签名，并按市场版本
    自动选择交易合约域。旧版 py-clob-client-v2 对 Deposit Wallet 账户会签错
    订单（invalid POLY_1271 signature: signature does not match order hash），
    已弃用，勿用。
    调用方必须用 interpret_execution() 做失败即关闭的成交确认：
    只有响应里明确给出已成交数量时才记入影子账本。
    """
    def __init__(self, cfg, log_path="orders.jsonl"):
        try:
            from polymarket import SecureClient
        except ImportError:
            raise ImportError(
                "实盘模式需要官方统一 SDK：pip install polymarket-client\n"
                "（需要 Python >= 3.11；旧 SDK py-clob-client-v2 对 Deposit Wallet 不可用）"
            )
        create_kwargs = dict(
            private_key=cfg.private_key,
            wallet=cfg.funder_address or None,
        )
        # Relayer key (gasless merge/redeem). Only attached when BOTH the key
        # and the signer address are configured; otherwise keep the original
        # behaviour so ordinary order placement still starts. Never printed.
        relayer_key = _relayer_api_key_from_env()
        if relayer_key is not None:
            create_kwargs['api_key'] = relayer_key
        client = SecureClient.create(**create_kwargs)
        self.client = client
        self.relayer_key_attached = relayer_key is not None
        # Official user-channel auth fields only; never printed.
        creds = client.credentials
        self.user_ws_auth = {
            "apiKey": str(creds.key),
            "secret": str(creds.secret),
            "passphrase": str(creds.passphrase),
        }
        # 只打印钱包类型，不打印地址或密钥。
        print(f"[LIVE] 钱包类型: {client.wallet_type}")
        self.log_path = Path(log_path)
        self._record_sink = None
        # token_id -> (tick_size: Decimal, min_order_size: float)；只缓存成功结果
        self._meta_cache: dict = {}

    def set_record_sink(self, sink) -> None:
        self._record_sink = sink

    def _emit_record(self, record: dict) -> None:
        line = _format_order_line(record)
        if self._record_sink is not None:
            self._record_sink(line)
            return
        with self.log_path.open("a", encoding="utf-8") as f:
            f.write(line)

    def _market_meta(self, token_id: str):
        """获取市场 tick 与最小单量（官方 /book 元数据）。失败返回 None（fail-closed）。"""
        if token_id in self._meta_cache:
            return self._meta_cache[token_id]
        try:
            from decimal import Decimal
            book = self.client.get_order_book(token_id=token_id)
            tick = Decimal(str(book.tick_size))
            raw_min = getattr(book, "min_order_size", None)
            min_size = float(str(raw_min)) if raw_min not in (None, "") else 0.0
            meta = (tick, min_size)
        except Exception:
            return None
        self._meta_cache[token_id] = meta
        return meta

    def _normalize(self, intent: OrderIntent):
        """下单前本地校验与舍入：对齐 tick 网格、限制金额/份额精度、检查最小单量。

        交易所硬上限：金额最多 4 位小数、份额最多 2 位小数。
        无法取得官方 tick/min size 元数据时返回 (None, None, 原因)：调用方必须
        拒绝这一笔（fail-closed），不得退回 intent 原价格/数量继续下单。
        """
        from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP
        meta = self._market_meta(intent.token_id)
        if meta is None:
            return None, None, "无法取得官方 tick/min size 元数据，拒绝下单（fail-closed）"
        tick, min_size = meta
        if tick <= 0 or tick >= 1:
            return None, None, f"非法 tick size: {tick}"
        units = (Decimal(str(intent.price)) / tick).to_integral_value(rounding=ROUND_HALF_UP)
        price = units * tick
        if price <= 0:
            price = tick
        elif price >= 1:
            price = Decimal(1) - tick
        price_dp = max(0, -price.as_tuple().exponent)
        size_dp = max(0, min(2, 4 - price_dp))
        quantum = Decimal(1).scaleb(-size_dp)
        size = Decimal(str(intent.size)).quantize(quantum, rounding=ROUND_DOWN)
        if size <= 0:
            return None, None, f"数量按精度舍入后为 0（原始 {intent.size}）"
        if min_size > 0 and size < Decimal(str(min_size)):
            return None, None, f"低于市场最小单量 {min_size} 份（舍入后 {size} 份）"
        if intent.side == Side.BUY and size * price < Decimal("1"):
            return None, None, f"买入名义额低于 $1（约 {size * price}）"
        return price, size, None

    def place_limit_order(self, intent: OrderIntent) -> dict:
        from decimal import Decimal
        from order_guard import prepare_order, precheck_response

        prepared, err = prepare_order(intent)
        if err:
            record = {
                "ts": time.strftime("%Y-%m-%dT%H:%M:%S"),
                "mode": "LIVE",
                "precheck": True,
                "error": err,
                **asdict(intent),
                "side": intent.side.value,
            }
            self._emit_record(record)
            print(f"[LIVE] PRE_CHECK 拒绝: {err}")
            return precheck_response(err, dry_run=False)
        intent = prepared
        price, size, norm_err = self._normalize(intent)
        if norm_err:
            record = {
                "ts": time.strftime("%Y-%m-%dT%H:%M:%S"),
                "mode": "LIVE",
                "precheck": True,
                "error": norm_err,
                **asdict(intent),
                "side": intent.side.value,
            }
            self._emit_record(record)
            print(f"[LIVE] PRE_CHECK 拒绝: {norm_err}")
            return precheck_response(norm_err, dry_run=False)
        if price is None or size is None:
            # No official metadata (or no normalized values): do not fall back
            # to the intent's own price/size. Refuse this order.
            reason = "无法取得官方 tick/min size 元数据，拒绝下单（fail-closed）"
            record = {
                "ts": time.strftime("%Y-%m-%dT%H:%M:%S"),
                "mode": "LIVE",
                "precheck": True,
                "error": reason,
                **asdict(intent),
                "side": intent.side.value,
            }
            self._emit_record(record)
            print(f"[LIVE] PRE_CHECK 拒绝: {reason}")
            return precheck_response(reason, dry_run=False)
        if intent.fak:
            data = self._place_fak(intent, price, size)
        else:
            try:
                resp = self.client.place_limit_order(
                    token_id=intent.token_id,
                    price=price,
                    size=size,
                    side=intent.side.value,
                )
                data = resp.model_dump() if hasattr(resp, "model_dump") else resp
            except Exception as e:
                # Remote place already attempted: only definite client rejects
                # stay ordinary EXEC_ERROR; HTTP 5xx / transport / other → unknown.
                if is_definite_client_reject(e):
                    data = {"ok": False, "code": "EXEC_ERROR", "message": str(e)}
                else:
                    data = unknown_execution_response(e)
            if isinstance(data, dict):
                if data.get("ok") is True and str(data.get("status", "")).lower() == "matched":
                    # 限价完全撮合：优先用响应里的实际数量，没有再退回下单量。
                    if data.get("filled_size") is None:
                        data["filled_size"] = float(size)
        record = {
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S"),
            "mode": "LIVE",
            "response": data,
            **asdict(intent),
            "side": intent.side.value,
        }
        self._emit_record(record)
        print(f"[LIVE] 下单响应: {data}")
        return data

    def _place_fak(self, intent: OrderIntent, price, size) -> dict:
        """FAK 市价单：立即成交（可部分），剩余立刻取消，绝不留挂单。

        买入按 USDC 金额（amount = size × max_price；第二腿设了 amount_price 时
        改为 size × 当前可成交价），max_price 封顶成交价；
        卖出按份额（shares），min_price 保底成交价。成交份额从响应换算：
        买入 filled = taking_amount（拿到的份额），卖出 filled = making_amount。
        超填保留实际数量，不裁成意图数量。
        """
        from decimal import Decimal, ROUND_DOWN
        try:
            if intent.side == Side.BUY:
                cap = Decimal(str(intent.max_price)) if intent.max_price is not None else price
                meta = self._market_meta(intent.token_id)
                if meta is not None:
                    tick = meta[0]
                    cap = (cap / tick).to_integral_value(rounding=ROUND_DOWN) * tick
                    if cap <= 0:
                        return {"ok": False, "code": "PRE_CHECK", "message": "FAK 买入上限价对齐 tick 后为 0"}
                basis = fak_buy_amount_basis(
                    intent, cap, meta[0] if meta is not None else None,
                )
                amount = (Decimal(str(size)) * basis).quantize(Decimal("0.01"), rounding=ROUND_DOWN)
                if amount < Decimal("1"):
                    return {"ok": False, "code": "PRE_CHECK",
                            "message": f"FAK 买入金额低于 $1（约 {amount}）"}
                resp = self.client.place_market_order(
                    token_id=intent.token_id,
                    side="BUY",
                    amount=amount,
                    max_price=cap,
                    order_type="FAK",
                )
            else:
                from decimal import ROUND_CEILING
                floor = effective_unwind_sell_floor(intent)
                if floor is not None:
                    meta = self._market_meta(intent.token_id)
                    if meta is not None:
                        tick = meta[0]
                        # Round the sell floor up so tick alignment cannot
                        # walk below the entry-price slip cap.
                        floor = (floor / tick).to_integral_value(rounding=ROUND_CEILING) * tick
                        if floor <= 0:
                            floor = tick
                    if intent.kind == "unwind" and intent.entry_price is not None:
                        hard = unwind_sell_hard_floor(
                            intent.entry_price, intent.unwind_max_slip,
                            **_intent_fee_kwargs(intent),
                        )
                        if hard is None:
                            return {
                                "ok": False,
                                "code": "PRE_CHECK",
                                "message": "FAK 撤腿缺少费率日程，fail-closed",
                            }
                        if floor < hard:
                            return {
                                "ok": False,
                                "code": "PRE_CHECK",
                                "message": "FAK 撤腿下限低于入场价滑点/费用上限",
                            }
                elif intent.kind == "unwind" and intent.entry_price is not None:
                    floor = unwind_sell_hard_floor(
                        intent.entry_price, intent.unwind_max_slip,
                        **_intent_fee_kwargs(intent),
                    )
                    if floor is None:
                        return {
                            "ok": False,
                            "code": "PRE_CHECK",
                            "message": "FAK 撤腿缺少费率日程，fail-closed",
                        }
                resp = self.client.place_market_order(
                    token_id=intent.token_id,
                    side="SELL",
                    shares=size,
                    min_price=floor,
                    order_type="FAK",
                )
            data = resp.model_dump() if hasattr(resp, "model_dump") else resp
        except Exception as e:
            # Remote FAK already attempted. Only definite client/business rejects
            # (e.g. InsufficientLiquidity) stay EXEC_ERROR; HTTP 5xx / timeouts /
            # other ambiguous failures are EXEC_UNKNOWN — do not ordinary-retry.
            # Official FAK "no orders found to match" is a killed, unmatched
            # order: definite zero fill. Do not tag it EXEC_UNKNOWN, or the
            # missing order id leaves the market locked and occupies a
            # MAX_PENDING_LEGS slot until a manual clear.
            if _fak_exception_is_no_match(e):
                data = {
                    "ok": False,
                    "code": "EXEC_ERROR",
                    "message": str(e),
                    "filled_size": 0.0,
                    "fak": True,
                }
            elif is_definite_client_reject(e):
                data = {"ok": False, "code": "EXEC_ERROR", "message": str(e)}
            else:
                data = unknown_execution_response(e)
        if isinstance(data, dict):
            data = _merge_exec_payload(data)
        if isinstance(data, dict) and data.get("ok") is True:
            data = dict(data)
            data["fak"] = True
            data["order_type"] = "FAK"
            data["resting"] = False
            # Do NOT coalesce missing fill fields with "or 0". Missing amounts must
            # leave filled_size unset so interpret_execution / place handling treat
            # the ACK as result-unknown. Only set filled_size when an official
            # quantity field is present (including an explicit zero) or when the
            # response already carries filled_size / unmatched evidence.
            if "filled_size" not in data or data.get("filled_size") is None:
                raw = None
                if intent.side == Side.BUY:
                    if "taking_amount" in data and data.get("taking_amount") is not None:
                        raw = data.get("taking_amount")
                    elif "takingAmount" in data and data.get("takingAmount") is not None:
                        raw = data.get("takingAmount")
                else:
                    if "making_amount" in data and data.get("making_amount") is not None:
                        raw = data.get("making_amount")
                    elif "makingAmount" in data and data.get("makingAmount") is not None:
                        raw = data.get("makingAmount")
                if raw is None:
                    for key in ("size_matched", "sizeMatched", "matched_size", "filledSize"):
                        if key in data and data.get(key) is not None:
                            raw = data.get(key)
                            break
                if raw is not None:
                    try:
                        data["filled_size"] = float(raw)
                    except (TypeError, ValueError):
                        # Unparseable quantity: leave unset → unknown, not zero-fill.
                        data.pop("filled_size", None)
                # else: leave filled_size absent (ambiguous ACK)
            err_text = str(data.get("message") or data.get("error") or data.get("reason") or "").lower()
            status = str(data.get("status") or data.get("order_status") or "").strip().lower()
            if data.get("filled_size") is None and (
                status in {"unfilled", "unmatched"}
                or "no orders found to match" in err_text
                or "no match" in err_text
            ):
                data["filled_size"] = 0.0
        return data

    def probe_collateral_allowance_usdc(self):
        """Read collateral allowance as USDC.

        Returns (amount, evidence) when a clearly positive numeric allowance is
        present; otherwise (None, ""). Does not log addresses or wallet ids.
        A positive amount alone does not authorize releasing sell-side halts or
        under-covered buy halts — callers must apply those rules.
        """
        client = getattr(self, "client", None)
        getter = getattr(client, "get_balance_allowance", None) if client is not None else None
        if not callable(getter):
            return None, ""
        try:
            bal = getter(asset_type="COLLATERAL")
        except TypeError:
            try:
                bal = getter()
            except Exception:
                return None, ""
        except Exception:
            return None, ""
        allowances = None
        if isinstance(bal, dict):
            allowances = bal.get("allowances") or bal.get("allowance")
        else:
            allowances = getattr(bal, "allowances", None)
            if allowances is None:
                allowances = getattr(bal, "allowance", None)
        values = []
        if isinstance(allowances, dict):
            values = list(allowances.values())
        elif allowances is not None and not isinstance(allowances, (list, tuple, dict)):
            values = [allowances]
        elif isinstance(allowances, (list, tuple)):
            values = list(allowances)
        best = None
        for raw in values:
            try:
                if raw is None or raw == "":
                    continue
                s = str(raw).strip()
                n = float(int(s) / 1e6) if s.isdigit() else float(s)
                if n > 0 and (best is None or n > best):
                    best = n
            except (TypeError, ValueError):
                continue
        if best is None:
            return None, ""
        return best, f"allowance re-check ok (collateral allowance usdc={best})"

    def probe_allowance_ok(self):
        """Re-check collateral allowance after an insufficient_allowance halt.

        Returns (True, evidence) only when the API reports a clearly positive
        allowance amount. Missing fields or errors return (False, ""). Callers
        that release halts must still restrict to covered buy-side keys.
        """
        amount, evidence = self.probe_collateral_allowance_usdc()
        if amount is None or amount <= 0 or not evidence:
            return False, ""
        return True, evidence

    def fetch_account_snapshot(self):
        """拉取交易所真实持仓与 USDC 余额，供影子账本对账。

        返回 (sizes, cash, marks)。sizes/cash 失败时为 None；marks 为
        {token_id: {"price": float|None, "value": float|None}}，供识别
        已结算、市值为 0 的输家遗留仓。不改账本现金。
        持仓分页会走完整 paginator；无法确认已经读完时失败关闭，不用第一页冒充全量。
        """
        sizes = None
        cash = None
        marks: dict = {}
        try:
            items, complete = collect_paginated_items(self.client.list_positions())
            if items is None or not complete:
                raise RuntimeError("持仓分页不完整，拒绝用第一页对账")
            sizes = {}
            for p in items:
                row = open_order_as_dict(p) or {}
                token = str(
                    row.get("asset_id") or row.get("assetId")
                    or row.get("token_id") or row.get("tokenId") or ""
                )
                qty = row.get("current_size", row.get("currentSize", row.get("size")))
                if token and qty is not None:
                    try:
                        sizes[token] = float(qty)
                    except (TypeError, ValueError):
                        continue
                    price = _first_number(row, (
                        "current_price", "currentPrice", "price", "cur_price",
                    ))
                    value = _first_number(row, (
                        "current_value", "currentValue", "value", "cur_value",
                        "market_value", "marketValue",
                    ))
                    marks[token] = {"price": price, "value": value}
                    basis = position_cost_basis(row)
                    if basis is not None:
                        marks[token]["cost_basis"] = basis
        except Exception as e:  # noqa: BLE001
            print(f"[对账] 拉取持仓失败: {e}")
            sizes = None
        try:
            bal = self.client.get_balance_allowance(asset_type="COLLATERAL")
            raw = getattr(bal, "balance", None)
            if raw is None and isinstance(bal, dict):
                raw = bal.get("balance")
            if raw is not None:
                cash = float(raw) / 1e6   # USDC 6 位精度 base units
        except Exception as e:  # noqa: BLE001
            print(f"[对账] 拉取余额失败: {e}")
        if sizes is not None:
            self._last_position_marks = marks
        else:
            self._last_position_marks = None
        return sizes, cash, marks

    def fetch_official_fill_amounts(self, order_id: str, intent=None):
        """Look up official USDC paid/received for an order already accepted live.

        Adapter for the official polymarket-client (0.20.x / 0.23.x):
          * get_order(*, order_id) -> OpenOrder: has size_matched but no
            making/taking amounts, so it can prove shares, never cash.
          * list_account_trades(*, asset_id=...) -> ClobTrade: attributed to
            this order via taker_order_id (taker) or maker_orders[].order_id
            (maker). It carries size/price/fee_rate_bps but no fee-inclusive
            cash amount, and fee_rate_bps does not prove the fee actually
            charged, so it is used as share evidence only.
        Returns a dict with making_amount/taking_amount only when the official
        payload itself carries usable official amounts; otherwise None, and the
        caller keeps the fill unconfirmed and the market locked.
        """
        oid = str(order_id or "")
        if not oid:
            return None
        client = getattr(self, "client", None)
        if client is None:
            return None

        def _amounts_if_usable(payload):
            if payload is None:
                return None
            extracted = extract_official_fill_amounts(payload, intent)
            if extracted["making_amount"] is None and extracted["taking_amount"] is None:
                return None
            if official_amounts_usable(intent, extracted.get("making_amount"), extracted.get("taking_amount")):
                return extracted
            return None

        order_row = None
        get_order = getattr(client, "get_order", None)
        if callable(get_order):
            try:
                order_row = get_order(order_id=oid)
            except Exception:
                order_row = None
            found = _amounts_if_usable(order_row)
            if found is not None:
                return found

        trades_fn = getattr(client, "list_account_trades", None)
        if callable(trades_fn):
            asset = None
            if order_row is not None:
                od = open_order_as_dict(order_row) or {}
                asset = od.get("asset_id") or od.get("token_id")
            if asset is None and intent is not None:
                asset = getattr(intent, "token_id", None)
            try:
                raw = trades_fn(asset_id=str(asset)) if asset else trades_fn()
            except Exception:
                raw = None
            items, complete = collect_paginated_items(raw) if raw is not None else (None, False)
            if items is not None and complete:
                mine = []
                shares = 0.0
                usable_amounts = True
                making = taking = 0.0
                for row in items:
                    part = _account_trade_share_for_order(row, oid)
                    if part is None:
                        continue
                    mine.append(row)
                    shares += part
                    amt = _amounts_if_usable(row)
                    if amt is None:
                        usable_amounts = False
                    else:
                        making += float(amt.get("making_amount") or 0.0)
                        taking += float(amt.get("taking_amount") or 0.0)
                if mine and usable_amounts and official_amounts_usable(intent, making, taking):
                    return {"making_amount": making, "taking_amount": taking, "filled_size": shares}
                if mine:
                    warned = self.__dict__.setdefault("_fill_amount_unproven_warned", set())
                    if oid not in warned:
                        warned.add(oid)
                        print(
                            f"[执行] 订单成交金额无法由官方记录证明（账户成交记录只有份额/价格/费率，"
                            f"没有含费成交金额），保持 unconfirmed 与市场锁，需人工核对成交金额"
                        )
        return None

    def fetch_order_detail(self, order_id: str):
        """Fetch one official order body by id, or None if the lookup fails.

        Used after reconnect when a locally tracked non-terminal order is missing
        from the open-order snapshot: do not assume cancel/zero-fill; query first.
        Returns a plain dict with at least status / size fields when found.
        """
        oid = str(order_id or "")
        if not oid:
            return None
        client = getattr(self, "client", None)
        if client is None:
            return None
        for name in ("get_order", "get_order_by_id"):
            fn = getattr(client, name, None)
            if not callable(fn):
                continue
            raw = None
            try:
                raw = fn(oid)
            except TypeError:
                try:
                    raw = fn(order_id=oid)
                except Exception:
                    raw = None
            except Exception:
                raw = None
            if raw is None:
                continue
            data = _as_dict(raw)
            if data:
                return _merge_exec_payload(data)
            if isinstance(raw, dict):
                return _merge_exec_payload(raw)
        return None

    def fetch_official_inventory_costs(self, official_sizes=None):
        """Look up official USDC cost of current holdings from the trade history.

        Uses the same SDK trade/order methods as fetch_official_fill_amounts
        (get_trades / list_trades and close name variants) and walks the full
        paginator. Returns a token_id -> cost map, or None if the list cannot
        be confirmed complete. An empty complete list is {} , not a failure.
        Partial pages are discarded; they must not be used as a full history.
        """
        client = getattr(self, "client", None)
        trade_costs = None
        if client is not None:
            for name in ("get_trades", "list_trades", "get_order_trades"):
                fn = getattr(client, name, None)
                if not callable(fn):
                    continue
                try:
                    raw = fn()
                except TypeError:
                    try:
                        raw = fn(**{})
                    except Exception:
                        trade_costs = None
                        break
                except Exception:
                    trade_costs = None
                    break
                items, complete = collect_paginated_items(raw)
                if items is None or not complete:
                    trade_costs = None
                    break
                trade_costs = inventory_costs_from_official_trades(items, official_sizes=official_sizes)
                break
        position_costs = self._position_costs_from_snapshot(official_sizes)
        if trade_costs is None:
            return position_costs if position_costs else None
        merged = dict(trade_costs)
        for token, cost in (position_costs or {}).items():
            merged.setdefault(token, cost)
        return merged

    def _position_costs_from_snapshot(self, official_sizes=None):
        """Fee-inclusive remaining cost per token from official Position rows.

        Uses the basis stored by fetch_account_snapshot (marks[token]
        ["cost_basis"]). Only rows whose documented identity
        total_cost_usdc == entry_cost_usdc + entry_fees_usdc holds, and whose
        current_size equals the reconciled official size, are used.
        """
        marks = getattr(self, "_last_position_marks", None)
        if not isinstance(marks, dict) or not marks:
            return {}
        out: dict = {}
        for token, rec in marks.items():
            if not isinstance(rec, dict):
                continue
            basis = rec.get("cost_basis")
            if not isinstance(basis, dict):
                continue
            try:
                cur = float(basis["current_size"])
                total_cost = Decimal(str(basis["total_cost_usdc"]))
                total_size = float(basis["total_size"])
            except Exception:
                continue
            if not (math.isfinite(cur) and cur > 0 and math.isfinite(total_size) and total_size > 0):
                continue
            if official_sizes is not None:
                try:
                    off = official_sizes.get(token, official_sizes.get(str(token)))
                    if off is None or abs(float(off) - cur) > 1e-6:
                        continue
                except Exception:
                    continue
            if total_cost <= 0:
                continue
            # Official Position samples show that after a partial sell,
            # entry_cost_usdc / total_cost_usdc already reflect the remaining
            # inventory. Re-multiplying by current_size/total_size would shrink
            # the basis again. Until a user-account read-only sample confirms
            # otherwise: only trust the cost when current_size == total_size
            # (full lifetime buy still held). Otherwise keep missing_cost.
            if abs(total_size - cur) > 1e-9:
                continue
            cost = total_cost
            if cost > 0:
                out[str(token)] = cost
        return out

    def fetch_official_market_activity(self, condition_id=None, token_ids=None):
        """Complete official activity rows (TRADE/REDEEM/...) for one market, read-only.

        Used to decide whether a no-order-id unknown submission shows up in the
        official record. Prefers data-api list_activity(condition_id,
        full_history=True); falls back to CLOB list_account_trades(market=...).
        Returns (rows, complete). complete is False when no source could be read
        completely; callers must keep the lock in that case. An empty complete
        list is ([], True).
        """
        client = getattr(self, "client", None)
        if client is None:
            return None, False
        cid = str(condition_id or "") or None
        attempts = []
        if cid and callable(getattr(client, "list_activity", None)):
            attempts.append(lambda: client.list_activity(condition_id=cid, full_history=True))
        if cid and callable(getattr(client, "list_account_trades", None)):
            attempts.append(lambda: client.list_account_trades(market=cid))
        if not cid:
            tokens = [str(t) for t in (token_ids or []) if t]
            fn = getattr(client, "list_account_trades", None)
            if tokens and callable(fn):
                def _by_tokens():
                    out = []
                    for tok in tokens:
                        items, complete = collect_paginated_items(fn(asset_id=tok))
                        if items is None or not complete:
                            raise RuntimeError("account trades incomplete")
                        out.extend(items)
                    return out
                attempts.append(_by_tokens)
        for make in attempts:
            try:
                raw = make()
            except Exception:
                continue
            items, complete = collect_paginated_items(raw)
            if items is None or not complete:
                continue
            rows = []
            bad = False
            for it in items:
                row = open_order_as_dict(it)
                if not isinstance(row, dict):
                    bad = True
                    break
                rows.append(row)
            if bad:
                continue
            return rows, True
        return None, False

    def fetch_open_orders(self):
        """Best-effort open-order snapshot after a user-channel reconnect.

        Uses only methods the installed SDK actually exposes. Does not invent
        REST paths. Returns None when the snapshot cannot be taken or paging
        cannot be confirmed complete.
        """
        client = getattr(self, "client", None)
        if client is None:
            return None
        for name in ("list_open_orders", "get_orders", "get_open_orders"):
            fn = getattr(client, name, None)
            if not callable(fn):
                continue
            try:
                raw = fn()
            except TypeError:
                return None
            except Exception:
                return None
            items, complete = collect_paginated_items(raw)
            if items is None or not complete:
                return None
            out = []
            for order in items:
                row = open_order_as_dict(order)
                if row:
                    out.append(row)
            # Empty list is a complete snapshot of zero open orders, not a failure.
            return out
        return None

    def cancel_order(self, order_id: str):
        """Cancel one official order by id, if the client exposes cancel_order.

        Uses only client.cancel_order (order_id=...). Does not call cancel_all
        or invent a REST path. Returns a dict, or None if the method is missing.
        """
        oid = str(order_id or "")
        if not oid:
            return None
        client = getattr(self, "client", None)
        fn = getattr(client, "cancel_order", None) if client is not None else None
        if not callable(fn):
            return None
        try:
            resp = fn(order_id=oid)
        except TypeError:
            try:
                resp = fn(oid)
            except Exception as e:  # noqa: BLE001
                return {"ok": False, "error": str(e)}
        except Exception as e:  # noqa: BLE001
            return {"ok": False, "error": str(e)}
        data = open_order_as_dict(resp) or ({"raw": resp} if resp is not None else {})
        canceled = data.get("canceled") if isinstance(data, dict) else None
        not_canceled = data.get("not_canceled") if isinstance(data, dict) else None
        if canceled is not None:
            ids = [str(x) for x in canceled]
            if oid in ids:
                data = dict(data)
                data["ok"] = True
                return data
            data = dict(data)
            data["ok"] = False
            if isinstance(not_canceled, dict) and oid in not_canceled:
                data["error"] = str(not_canceled.get(oid) or "not canceled")
            return data
        if data.get("ok") is False or data.get("error"):
            return data
        # Ambiguous success: fail closed rather than assume the order is gone.
        data = dict(data)
        data.setdefault("ok", False)
        data.setdefault("error", "cancel response did not list the order as canceled")
        return data


    def submit_position_tx(self, op: str, *, condition_id: str, shares=None,
                           metadata: str | None = None) -> dict:
        """Submit a merge/redeem without waiting for confirmation.

        Returns {"submitted": bool, "handle": obj|None, "transaction_id",
        "transaction_hash", "shares": hint, "error"}. submitted=False means the
        SDK call raised, so the transaction may or may not have been sent
        (unknown outcome). Does not print ids.
        """
        cid = str(condition_id or "").strip()
        if not cid:
            return {"submitted": False, "not_sent": True, "handle": None, "error": "missing condition_id"}
        client = getattr(self, "client", None)
        shares_hint = None
        if op == "merge":
            amount = shares_to_base_units(shares)
            if amount <= 0:
                return {"submitted": False, "not_sent": True, "handle": None, "error": "merge amount rounds to 0"}
            shares_hint = float(base_units_to_shares(amount))
            fn = getattr(client, "merge_positions", None) if client is not None else None
            if not callable(fn):
                return {"submitted": False, "not_sent": True, "handle": None, "error": "SDK missing merge_positions"}
            meta = metadata if metadata is not None else f"Merge {amount} base units"
            kwargs = {"condition_id": cid, "amount": amount, "metadata": meta}
        elif op == "redeem":
            fn = getattr(client, "redeem_positions", None) if client is not None else None
            if not callable(fn):
                return {"submitted": False, "not_sent": True, "handle": None, "error": "SDK missing redeem_positions"}
            meta = metadata if metadata is not None else "Redeem resolved positions"
            kwargs = {"condition_id": cid, "metadata": meta}
        else:
            return {"submitted": False, "not_sent": True, "handle": None, "error": f"unknown position op {op}"}
        try:
            handle = fn(**kwargs)
        except Exception as e:  # noqa: BLE001
            out = {"submitted": False, "handle": None, "error": str(e), "shares": shares_hint}
            if chain_submit_refusal_not_sent(e):
                # The SDK refused before anything was sent (e.g. missing
                # Builder/Relayer API key). Record as failed, not unknown.
                out["not_sent"] = True
            return out
        tid, thash = _handle_tx_ids(handle)
        return {
            "submitted": True,
            "handle": handle,
            "transaction_id": tid,
            "transaction_hash": thash,
            "shares": shares_hint,
            "error": None,
        }

    def wait_position_tx(self, handle, *, shares_hint=None) -> dict:
        """Wait for a previously submitted merge/redeem handle."""
        if handle is None:
            return {"ok": False, "status": "unknown", "shares": shares_hint, "error": "empty merge/redeem handle"}
        result = self._wait_position_tx(handle, shares_hint=shares_hint)
        if result.get("ok"):
            result["status"] = "confirmed"
        else:
            result["status"] = _classify_tx_wait_error(result.get("error_type"), result.get("error"))
        return result

    def query_position_tx(self, *, transaction_id=None, transaction_hash=None, handle=None) -> dict:
        """One-shot status query for an earlier merge/redeem.

        status: confirmed | failed | pending | unknown. Uses the in-memory
        handle's transport when available, else the SDK client's relayer/rpc.
        Never submits anything.
        """
        tid = str(transaction_id) if transaction_id else None
        thash = str(transaction_hash) if transaction_hash else None
        if handle is not None:
            h_tid, h_hash = _handle_tx_ids(handle)
            tid = tid or h_tid
            thash = thash or h_hash
        relayer = getattr(handle, "_relayer", None) if handle is not None else None
        rpc = getattr(handle, "_rpc", None) if handle is not None else None
        client = getattr(self, "client", None)
        ctx = getattr(client, "_ctx", None) if client is not None else None
        if relayer is None and ctx is not None:
            relayer = getattr(ctx, "relayer", None)
        if rpc is None and ctx is not None:
            rpc = getattr(ctx, "rpc", None)
        if tid and relayer is not None and callable(getattr(relayer, "get_json", None)):
            try:
                data = relayer.get_json(f"/v1/account/transactions/{tid}")
            except Exception as e:  # noqa: BLE001
                return {"status": "unknown", "error": f"{type(e).__name__}"}
            state = None
            if isinstance(data, dict):
                state = data.get("state")
            else:
                state = getattr(data, "state", None)
            state = str(getattr(state, "value", state) or "").upper()
            if state == "STATE_CONFIRMED":
                return {"status": "confirmed"}
            if state in ("STATE_FAILED", "STATE_INVALID"):
                return {"status": "failed"}
            if state in ("STATE_NEW", "STATE_EXECUTED", "STATE_MINED"):
                return {"status": "pending"}
            return {"status": "unknown", "error": "unrecognized relayer state"}
        if thash and rpc is not None and callable(getattr(rpc, "eth_get_transaction_receipt", None)):
            try:
                receipt = rpc.eth_get_transaction_receipt(thash)
            except Exception as e:  # noqa: BLE001
                return {"status": "unknown", "error": f"{type(e).__name__}"}
            if receipt is None:
                return {"status": "pending"}
            status = receipt.get("status") if isinstance(receipt, dict) else None
            if status in ("0x1", 1):
                return {"status": "confirmed"}
            if status in ("0x0", 0):
                return {"status": "failed"}
            return {"status": "unknown", "error": "unrecognized receipt status"}
        return {"status": "unknown", "error": "no transaction id/hash or no query transport"}

    def merge_positions(self, *, condition_id: str, shares, metadata: str | None = None) -> dict:
        """Merge complementary YES/NO inventory back to collateral via official SDK.

        `shares` is the human share count from the ledger. Converted to base units.
        Returns {"ok": bool, "shares": float|None, "error": str|None, ...}.
        Does not invent non-SDK endpoints. Callers must book ledger cash only on ok.
        """
        cid = str(condition_id or "").strip()
        if not cid:
            return {"ok": False, "shares": None, "error": "missing condition_id"}
        amount = shares_to_base_units(shares)
        if amount <= 0:
            return {"ok": False, "shares": None, "error": "merge amount rounds to 0"}
        client = getattr(self, "client", None)
        fn = getattr(client, "merge_positions", None) if client is not None else None
        if not callable(fn):
            return {"ok": False, "shares": None, "error": "SDK missing merge_positions"}
        meta = metadata if metadata is not None else f"Merge {amount} base units"
        try:
            handle = fn(condition_id=cid, amount=amount, metadata=meta)
        except Exception as e:  # noqa: BLE001
            return {"ok": False, "shares": None, "error": str(e)}
        return self._wait_position_tx(handle, shares_hint=float(base_units_to_shares(amount)))

    def redeem_positions(self, *, condition_id: str, metadata: str | None = None) -> dict:
        """Redeem a resolved condition via official SDK. Book ledger only on ok."""
        cid = str(condition_id or "").strip()
        if not cid:
            return {"ok": False, "shares": None, "error": "missing condition_id"}
        client = getattr(self, "client", None)
        fn = getattr(client, "redeem_positions", None) if client is not None else None
        if not callable(fn):
            return {"ok": False, "shares": None, "error": "SDK missing redeem_positions"}
        meta = metadata if metadata is not None else "Redeem resolved positions"
        try:
            handle = fn(condition_id=cid, metadata=meta)
        except Exception as e:  # noqa: BLE001
            return {"ok": False, "shares": None, "error": str(e)}
        return self._wait_position_tx(handle, shares_hint=None)

    @staticmethod
    def _wait_position_tx(handle, *, shares_hint) -> dict:
        """Wait for a Sync*TransactionHandle; treat raised errors as failure."""
        if handle is None:
            return {"ok": False, "shares": shares_hint, "error": "empty merge/redeem handle"}
        wait = getattr(handle, "wait", None)
        try:
            if callable(wait):
                outcome = wait()
            else:
                outcome = handle
        except Exception as e:  # noqa: BLE001
            tid, thash = _handle_tx_ids(handle)
            return {
                "ok": False, "shares": shares_hint, "error": str(e),
                "error_type": type(e).__name__,
                "transaction_id": tid, "transaction_hash": thash,
            }
        tx_hash = getattr(outcome, "transaction_hash", None)
        if tx_hash is None and isinstance(outcome, dict):
            tx_hash = outcome.get("transaction_hash") or outcome.get("transactionHash")
        # Official wait() returns TransactionOutcome only on terminal success;
        # failures raise. Presence of an outcome object means ok.
        return {
            "ok": True,
            "shares": shares_hint,
            "error": None,
            "transaction_hash": str(tx_hash) if tx_hash is not None else None,
        }








# SDK refusals raised locally before any relayer request is sent. The SDK's
# UserInputError is documented as "input fails SDK validation before a request
# is sent"; only these gasless-configuration refusals are treated as proof.
_CHAIN_NOT_SENT_MARKERS = (
    "Gasless transactions require a Builder API Key or Relayer API Key",
    "EOA wallets do not use the relayer in this SDK version",
    "EOA wallets are not supported by the relayer in this SDK version",
)


def chain_submit_refusal_not_sent(exc: BaseException) -> bool:
    """True when a merge/redeem submit exception proves nothing was sent."""
    names = {cls.__name__ for cls in type(exc).__mro__}
    if "UserInputError" not in names:
        return False
    text = str(exc)
    return any(marker in text for marker in _CHAIN_NOT_SENT_MARKERS)

def _handle_tx_ids(handle) -> tuple[str | None, str | None]:
    """Best-effort (transaction_id, transaction_hash) from an SDK tx handle."""
    if handle is None:
        return None, None
    tid = getattr(handle, "transaction_id", None)
    thash = getattr(handle, "transaction_hash", None)
    if isinstance(handle, dict):
        tid = tid or handle.get("transaction_id") or handle.get("transactionID")
        thash = thash or handle.get("transaction_hash") or handle.get("transactionHash")
    return (str(tid) if tid else None, str(thash) if thash else None)


def _classify_tx_wait_error(error_type, error_text) -> str:
    """failed only for an explicit terminal failure; everything else unknown."""
    name = str(error_type or "")
    if name == "TransactionFailedError":
        return "failed"
    return "unknown"


TOKEN_BASE_DECIMALS = 1_000_000


def shares_to_base_units(shares) -> int:
    """Convert share quantity to CTF/USDC base units (6 decimals), rounding down."""
    from decimal import Decimal, ROUND_DOWN
    qty = Decimal(str(shares))
    if qty <= 0:
        return 0
    scaled = (qty * Decimal(TOKEN_BASE_DECIMALS)).to_integral_value(rounding=ROUND_DOWN)
    return int(scaled)


def base_units_to_shares(amount: int):
    from decimal import Decimal
    return Decimal(int(amount)) / Decimal(TOKEN_BASE_DECIMALS)


def open_order_as_dict(row) -> dict | None:
    """Normalize an SDK order/position object or dict. Never invents fields."""
    if row is None:
        return None
    if isinstance(row, dict):
        return row
    if hasattr(row, "model_dump") and callable(row.model_dump):
        try:
            data = row.model_dump()
            if isinstance(data, dict):
                return data
        except Exception:
            pass
    if hasattr(row, "to_dict") and callable(row.to_dict):
        try:
            data = row.to_dict()
            if isinstance(data, dict):
                return data
        except Exception:
            pass
    if hasattr(row, "__dict__"):
        data = {k: v for k, v in vars(row).items() if not k.startswith("_")}
        return data or None
    return None


def _page_items(page) -> list:
    if page is None:
        return []
    if isinstance(page, list):
        return page
    items = getattr(page, "items", None)
    if items is None and isinstance(page, dict):
        items = page.get("items")
    if items is None:
        return []
    return list(items)


def _page_limit_reached(page) -> bool:
    if page is None:
        return False
    if isinstance(page, dict):
        return bool(page.get("limit_reached") or page.get("limitReached"))
    return bool(getattr(page, "limit_reached", False) or getattr(page, "limitReached", False))


def _page_next_cursor(page):
    if page is None:
        return None
    if isinstance(page, dict):
        cursor = page.get("next_cursor", page.get("nextCursor"))
    else:
        cursor = getattr(page, "next_cursor", None)
        if cursor is None:
            cursor = getattr(page, "nextCursor", None)
    if cursor in (None, "", False):
        return None
    return cursor


def collect_paginated_items(source) -> tuple[list | None, bool]:
    """Walk an official SDK paginator or a bare list.

    Returns (items, complete). complete is False when another page may exist
    but cannot be fetched; callers must fail closed rather than use a partial
    inventory snapshot. A single page with no next_cursor is complete.
    """
    if source is None:
        return None, False
    if isinstance(source, list):
        return list(source), True
    if isinstance(source, tuple):
        return list(source), True

    def _pages_complete(pages: list) -> tuple[list | None, bool]:
        items = []
        for page in pages:
            if _page_limit_reached(page):
                return None, False
            items.extend(_page_items(page))
        return items, True

    # Official paginator: walk first_page + from_cursor so limit_reached and
    # a missing continuation are visible. Iteration is the fallback.
    if hasattr(source, "first_page") and callable(source.first_page):
        items = []
        try:
            page = source.first_page()
        except Exception:
            return None, False
        seen = set()
        while page is not None:
            if _page_limit_reached(page):
                return None, False
            items.extend(_page_items(page))
            cursor = _page_next_cursor(page)
            if not cursor:
                return items, True
            marker = str(cursor)
            if marker in seen:
                return None, False
            seen.add(marker)
            if not hasattr(source, "from_cursor") or not callable(source.from_cursor):
                return None, False
            try:
                nxt = source.from_cursor(cursor)
                page = nxt.first_page() if hasattr(nxt, "first_page") else nxt
            except Exception:
                return None, False
        return items, True

    if hasattr(source, "__iter__") and not isinstance(source, (str, bytes, dict)):
        try:
            pages = list(source)
        except TypeError:
            pages = None
        except Exception:
            return None, False
        else:
            if pages is not None:
                # A flat list of row objects (no .items page wrapper) is complete.
                if pages and all(not hasattr(p, "items") and not (isinstance(p, dict) and "items" in p) for p in pages):
                    return pages, True
                return _pages_complete(pages)

    if hasattr(source, "iter_items") and callable(source.iter_items):
        try:
            items = list(source.iter_items())
        except Exception:
            return None, False
        return items, True

    items = _page_items(source)
    if items or getattr(source, "items", None) is not None or (isinstance(source, dict) and "items" in source):
        if _page_limit_reached(source) or _page_next_cursor(source):
            return None, False
        return items, True
    return None, False



def _trade_row_token(row: dict) -> str:
    return str(
        row.get("asset_id") or row.get("assetId")
        or row.get("token_id") or row.get("tokenId") or ""
    )


def _trade_row_side(row: dict) -> str | None:
    raw = row.get("side") or row.get("trader_side") or row.get("traderSide") or ""
    side = str(raw).upper()
    if side in ("BUY", "SELL"):
        return side
    return None


def position_cost_basis(row) -> dict | None:
    """Verified fee-inclusive cost basis of one official Position row, or None.

    Official /v2/positions contract (Polymarket docs, SDK Position docstring):
      entry_cost_usdc  fee-EXCLUSIVE entry basis
      entry_fees_usdc  attributed BUY fees, disclosure only
      total_cost_usdc  gross fee-INCLUSIVE basis == entry_cost_usdc + entry_fees_usdc
      total_size       lifetime bought shares (WAC denominator), not the balance
      current_size     shares currently held
    The ledger books official fee-inclusive making amounts, so only
    total_cost_usdc matches its basis. The row is used only when the documented
    identity holds (within 1e-6 USDC); otherwise None (caller stays missing_cost).

    Callers must not prorate by current_size/total_size: after a partial sell
    the cost fields already appear to be the remaining basis. Use the cost only
    when current_size == total_size (or keep missing_cost).
    """
    data = open_order_as_dict(row) if not isinstance(row, dict) else row
    if not isinstance(data, dict):
        return None

    def num(key):
        v = data.get(key)
        if v is None or isinstance(v, bool):
            return None
        try:
            f = float(v)
        except (TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(f) or f < 0:
            return None
        return f

    entry = num("entry_cost_usdc")
    fees = num("entry_fees_usdc")
    total = num("total_cost_usdc")
    cur = num("current_size")
    tsize = num("total_size")
    if None in (entry, fees, total, cur, tsize):
        return None
    if abs(total - (entry + fees)) > 1e-6:
        return None
    if cur <= 0 or tsize <= 0 or cur > tsize + 1e-6:
        return None
    return {
        "current_size": cur,
        "total_size": tsize,
        "entry_cost_usdc": entry,
        "entry_fees_usdc": fees,
        "total_cost_usdc": total,
    }


def _account_trade_share_for_order(row, order_id: str):
    """Shares of one ClobTrade attributable to order_id, or None if not ours.

    Taker: trade.taker_order_id == order_id -> trade.size.
    Maker: maker_orders entries whose order_id == order_id -> matched_amount.
    Failed trades are ignored.
    """
    data = open_order_as_dict(row) if not isinstance(row, dict) else row
    if not isinstance(data, dict):
        return None
    status = str(data.get("status") or "").upper()
    if "FAILED" in status:
        return None
    oid = str(order_id)
    total = None
    if str(data.get("taker_order_id") or "") == oid:
        try:
            total = float(data.get("size"))
        except (TypeError, ValueError):
            return None
    makers = data.get("maker_orders") or ()
    for m in makers:
        md = open_order_as_dict(m) if not isinstance(m, dict) else m
        if not isinstance(md, dict):
            continue
        if str(md.get("order_id") or "") == oid:
            try:
                amt = float(md.get("matched_amount"))
            except (TypeError, ValueError):
                continue
            total = amt if total is None else total + amt
    return total


def inventory_costs_from_official_trades(rows, official_sizes=None) -> dict | None:
    """Build token_id -> official USDC cost of remaining inventory from trades.

    Uses only official making/taking amounts (the same source as live fill
    booking). Does not invent costs from mark, mid, or quote*size. Buys
    without a usable making amount make that token unreliable (omitted).
    If official_sizes is given, a token is omitted when trade-implied
    remaining size does not match the official holding (cannot be a reliable
    cost for those shares). Returns {} when the complete trade list is empty.
    Returns None only if `rows` itself is unusable (caller should fail closed
    rather than treat this as "no costs").
    """
    if rows is None:
        return None
    if not isinstance(rows, (list, tuple)):
        return None
    bought_size: dict[str, float] = {}
    bought_usdc: dict[str, float] = {}
    sold_size: dict[str, float] = {}
    unreliable: set[str] = set()
    for raw in rows:
        row = _as_dict(raw) or {}
        if not row:
            continue
        token = _trade_row_token(row)
        if not token:
            # A complete history with an unattributable trade is not reliable.
            return None
        side = _trade_row_side(row)
        dummy = OrderIntent(token_id=token, side=Side.SELL if side == "SELL" else Side.BUY, price=0.5, size=0.0)
        extracted = extract_official_fill_amounts(row, dummy if side else None)
        making, taking, filled = extracted["making_amount"], extracted["taking_amount"], extracted["filled_size"]
        if side == "BUY":
            size = taking if taking is not None else filled
            if size is None or size <= 0:
                unreliable.add(token)
                continue
            if making is None or making <= 0:
                unreliable.add(token)
                continue
            bought_size[token] = bought_size.get(token, 0.0) + float(size)
            bought_usdc[token] = bought_usdc.get(token, 0.0) + float(making)
        elif side == "SELL":
            size = making if making is not None else filled
            if size is None or size <= 0:
                # A sell with no size cannot be applied; remaining cost would be wrong.
                unreliable.add(token)
                continue
            sold_size[token] = sold_size.get(token, 0.0) + float(size)
        else:
            unreliable.add(token)

    costs: dict[str, Decimal] = {}
    tokens = set(bought_size) | set(sold_size) | set(unreliable)
    if official_sizes:
        tokens.update(str(t) for t, s in official_sizes.items() if s is not None and float(s) > 0)
    for token in tokens:
        if token in unreliable:
            continue
        bought = bought_size.get(token, 0.0)
        sold = sold_size.get(token, 0.0)
        remaining = bought - sold
        usdc = bought_usdc.get(token, 0.0)
        if official_sizes is not None and token in {str(t) for t in official_sizes}:
            try:
                official = float(official_sizes[token])
            except (TypeError, ValueError, KeyError):
                try:
                    official = float(official_sizes[str(token)])
                except (TypeError, ValueError, KeyError):
                    official = None
            if official is not None and official > 0:
                if remaining <= 0 or abs(remaining - official) > 1e-6:
                    continue
        if remaining <= 1e-12 or bought <= 1e-12 or usdc <= 0:
            continue
        # Average cost of remaining shares; sells reduce remaining size only.
        cost = usdc * remaining / bought
        if cost > 0:
            costs[token] = Decimal(str(cost))
    return costs


OPEN_ORDERS_SNAPSHOT_ATTEMPTS = 3


def fetch_complete_open_orders(fetcher, *, attempts: int = OPEN_ORDERS_SNAPSHOT_ATTEMPTS,
                               sleep_sec: float = 0.0):
    """Retry an official open-order snapshot until paging is complete.

    Returns (rows, None) when the snapshot is complete (rows may be empty).
    Returns (None, reason) if every attempt failed or paging was incomplete.
    `fetcher` should be LiveExecutor.fetch_open_orders (None = failed / incomplete).
    """
    tries = max(1, int(attempts or 1))
    last_reason = "未完成订单快照不可用"
    delay = float(sleep_sec or 0.0)
    for i in range(tries):
        if not callable(fetcher):
            return None, "执行器没有 fetch_open_orders，无法取得完整未完成订单快照"
        try:
            snapshot = fetcher()
        except Exception as e:  # noqa: BLE001
            last_reason = f"拉取未完成订单失败: {e}"
            snapshot = None
        if snapshot is None:
            last_reason = last_reason if "失败" in last_reason else "未完成订单分页不完整或快照不可用"
        elif isinstance(snapshot, list):
            return snapshot, None
        else:
            return [snapshot], None
        if delay > 0 and i + 1 < tries:
            time.sleep(delay)
    return None, last_reason


def build_executor(cfg, log_path="orders.jsonl"):
    if cfg.dry_run:
        print("模式：DRY-RUN（模拟成交，不下单）")
        return DryRunExecutor(log_path=log_path)
    cfg.validate()
    print("模式：LIVE（真实下单！）")
    return LiveExecutor(cfg, log_path=log_path)
