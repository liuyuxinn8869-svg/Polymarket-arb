"""Taker fee math from the official Polymarket formula and live feeSchedule.

Official docs (https://docs.polymarket.com/trading/fees), fetched this run:
    fee = C × feeRate × p × (1 - p)
rounded to 5 decimal places (smallest charge 0.00001 USDC).

Market Details says to read feeSchedule.{rate, exponent, takerOnly} per market.
The 2026-03-31 changelog says fee calculation should use feeSchedule, not a
hard-coded category rate.

When exponent == 1, the generalized form
    fee = C × rate × (p × (1 - p)) ** exponent
matches the published formula. Official docs (same page) list a 0.05 rate for
BTC 5m/15m up/down and 0.01 for other crypto markets. This desk still reads
each market's live feeSchedule and does not hard-code either category rate.

Maker rebates and any taker-rebate tier are not applied: this paper desk has
no account and no rebate tier. Merge/redeem are modeled at 1:1 pUSD with $0
protocol fee (official manage-positions pages document the 1:1 exchange and
do not list a protocol fee; on-chain gas is not modeled).
"""

from __future__ import annotations

from decimal import ROUND_HALF_UP, Decimal
from typing import Any

FEE_QUANT = Decimal("0.00001")
SHARE_QUANT = Decimal("0.01")


def d(x: Any) -> Decimal:
    if isinstance(x, Decimal):
        return x
    return Decimal(str(x))


def round_fee(amount: Decimal) -> Decimal:
    quantized = d(amount).quantize(FEE_QUANT, rounding=ROUND_HALF_UP)
    if quantized < FEE_QUANT:
        return Decimal("0")
    return quantized


def floor_shares(shares: Decimal) -> Decimal:
    return d(shares).quantize(SHARE_QUANT, rounding="ROUND_DOWN")


def ceil_shares(shares: Decimal) -> Decimal:
    return d(shares).quantize(SHARE_QUANT, rounding="ROUND_UP")


def taker_fee(shares: Decimal, price: Decimal, rate: Decimal, exponent: Decimal = Decimal("1")) -> Decimal:
    """Return the taker fee in USDC for a fill of `shares` at `price`."""
    shares = d(shares)
    price = d(price)
    rate = d(rate)
    exponent = d(exponent)
    if shares <= 0 or rate <= 0:
        return Decimal("0")
    if price < 0 or price > 1:
        raise ValueError(f"price out of range: {price}")
    price_component = (price * (Decimal("1") - price)) ** exponent
    return round_fee(shares * rate * price_component)


def residual_after_fees(
    shares: Decimal,
    up_ask: Decimal,
    down_ask: Decimal,
    rate: Decimal,
    exponent: Decimal = Decimal("1"),
) -> dict[str, Decimal]:
    """Locked residual if both legs fill at the given asks and then merge."""
    shares = d(shares)
    up_ask = d(up_ask)
    down_ask = d(down_ask)
    fee_up = taker_fee(shares, up_ask, rate, exponent)
    fee_down = taker_fee(shares, down_ask, rate, exponent)
    cost = shares * up_ask + shares * down_ask + fee_up + fee_down
    merge_credit = shares  # 1 Up + 1 Down → 1 pUSD; $0 protocol fee
    residual = merge_credit - cost
    return {
        "shares": shares,
        "up_ask": up_ask,
        "down_ask": down_ask,
        "gross_sum": up_ask + down_ask,
        "gross_gap": Decimal("1") - (up_ask + down_ask),
        "fee_up": fee_up,
        "fee_down": fee_down,
        "fee_total": fee_up + fee_down,
        "cost": cost,
        "merge_credit": merge_credit,
        "residual": residual,
    }


def unwind_proceeds(shares: Decimal, bid: Decimal, rate: Decimal, exponent: Decimal = Decimal("1")) -> dict[str, Decimal]:
    """Taker sell at the displayed bid (immediate unwind of a one-leg fill)."""
    shares = d(shares)
    bid = d(bid)
    fee = taker_fee(shares, bid, rate, exponent)
    proceeds = shares * bid - fee
    return {"shares": shares, "bid": bid, "fee": fee, "proceeds": proceeds}


def fee_aware_unwind_sell_floor(
    entry_price,
    slip,
    shares,
    entry_fee,
    fee_rate,
    fee_exponent=Decimal("1"),
    *,
    fee_schedule_missing: bool = False,
    tick=Decimal("0.01"),
) -> Decimal | None:
    """Lowest unwind sell price that keeps round-trip taker fees inside the slip cap.

    Price-only protection is ``entry - slip``. After the already-paid buy taker
    fee and the sell taker fee at price ``p``, net proceeds must still satisfy::

        shares * p - sell_fee >= shares * (entry - slip) + entry_fee

    which is the same as keeping total loss vs entry cost within ``shares * slip``.
    The returned floor is never below ``entry - slip`` (fees raise the floor; they
    never relax the price slip). Missing fee schedules fail closed (``None``).
    """
    if fee_schedule_missing:
        return None
    entry = d(entry_price)
    slip_d = d(slip)
    if slip_d < 0:
        slip_d = Decimal("0")
    shares_d = d(shares)
    if shares_d <= 0:
        return None
    entry_fee_d = d(entry_fee)
    if entry_fee_d < 0:
        entry_fee_d = Decimal("0")
    rate = d(fee_rate)
    exp = d(fee_exponent)
    tick_d = d(tick)
    if tick_d <= 0 or tick_d >= 1:
        tick_d = Decimal("0.01")

    price_only = entry - slip_d
    if price_only <= 0:
        price_only = tick_d
    target = shares_d * (entry - slip_d) + entry_fee_d

    from decimal import ROUND_CEILING

    p = (price_only / tick_d).to_integral_value(rounding=ROUND_CEILING) * tick_d
    if p <= 0:
        p = tick_d
    # Walk up the tick grid until net-of-sell-fee clears the protected target.
    while p <= Decimal("0.99"):
        sell_fee = taker_fee(shares_d, p, rate, exp)
        net = shares_d * p - sell_fee
        if net >= target:
            return p if p >= price_only else price_only
        p += tick_d
    return None
