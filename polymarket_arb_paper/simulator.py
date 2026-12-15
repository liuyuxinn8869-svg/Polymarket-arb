"""Paper fill rules for complementary UP+DOWN taker arbitrage.

A snapshot is never a guaranteed FOK fill. Two models run on the same books:

1) Optimistic: if both best-ask sizes are >= the trade size and the
   fee-adjusted residual is strictly positive, assume both legs fill at
   those best asks and merge immediately. Depth beyond the best ask is
   ignored. The same (up_hash, down_hash) pair is consumed once.

2) Conservative: a single snapshot never completes both legs. If a
   fee-positive gap is seen, fill only the thinner ask (smaller displayed
   size; ties go to Up). On the next observed book for that market, either
   complete the second leg at the *new* best ask and merge, or immediately
   unwind the first leg at the then-best bid. Completing is chosen only when
   the second-leg size is sufficient and the locked residual is at least as
   good as unwinding. Partial bids unwind what is displayed and leave the
   rest for later books. No new conservative entry is opened while a one-leg
   position is outstanding on that market.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from .books import Book
from .fees import d, ceil_shares, floor_shares, residual_after_fees, taker_fee, unwind_proceeds
from .ledger import Ledger
from .markets import Market
from .timeutil import iso, now


@dataclass
class PendingLeg:
    market_key: str
    filled_side: str
    other_side: str
    shares: Decimal
    entry_price: Decimal
    entry_fee: Decimal
    entry_hash_pair: str
    opened_at: str


@dataclass
class SimState:
    last_opt_hash: dict[str, str] = field(default_factory=dict)
    last_con_hash: dict[str, str] = field(default_factory=dict)
    pending: dict[str, PendingLeg] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "last_opt_hash": self.last_opt_hash,
            "last_con_hash": self.last_con_hash,
            "pending": {
                k: {
                    "market_key": v.market_key,
                    "filled_side": v.filled_side,
                    "other_side": v.other_side,
                    "shares": str(v.shares),
                    "entry_price": str(v.entry_price),
                    "entry_fee": str(v.entry_fee),
                    "entry_hash_pair": v.entry_hash_pair,
                    "opened_at": v.opened_at,
                }
                for k, v in self.pending.items()
            },
        }


def hash_pair(up: Book, down: Book) -> str:
    return f"{up.hash or 'none'}|{down.hash or 'none'}"


def position_budget(cash: Decimal, equity: Decimal, size_fraction: Decimal | None) -> Decimal:
    """Spendable budget for one open.

    If size_fraction is None, the only cap is remaining cash (original desk).
    Otherwise each open may spend at most size_fraction * current equity,
    and never more than remaining cash.
    """
    cash = d(cash)
    if size_fraction is None:
        return cash
    frac = d(size_fraction)
    if frac <= 0:
        return Decimal("0")
    cap = d(equity) * frac
    if cap < 0:
        cap = Decimal("0")
    return min(cash, cap)


def _first_leg_price(up_px: Decimal, up_sz: Decimal, down_px: Decimal, down_sz: Decimal) -> Decimal:
    # Thinner displayed ask; ties go to Up (same rule as conservative entry).
    if up_sz < down_sz or up_sz == down_sz:
        return up_px
    return down_px


def max_tradeable_shares(
    up: Book,
    down: Book,
    market: Market,
    cash: Decimal,
    budget: Decimal | None = None,
    cost_mode: str = "both_legs",
) -> tuple[Decimal, str]:
    ua = up.best_ask()
    da = down.best_ask()
    if not ua or not da:
        return Decimal("0"), "missing_ask"
    up_px, up_sz = ua
    down_px, down_sz = da
    min_size = market.min_order_size
    displayed = floor_shares(min(up_sz, down_sz))
    if displayed < min_size:
        return Decimal("0"), "displayed_size_below_min_order"
    cash = d(cash)
    if cash <= 0:
        return Decimal("0"), "no_cash"
    spend = cash if budget is None else min(cash, d(budget))
    if spend <= 0:
        return Decimal("0"), "size_fraction_cannot_cover_min_order"
    gross = up_px + down_px
    if gross <= 0:
        return Decimal("0"), "invalid_prices"
    if cost_mode == "first_leg":
        first_px = _first_leg_price(up_px, up_sz, down_px, down_sz)
        if first_px <= 0:
            return Decimal("0"), "invalid_prices"
        s = floor_shares(min(displayed, spend / first_px))
    elif cost_mode == "both_legs":
        s = floor_shares(min(displayed, spend / gross))
    else:
        raise ValueError(f"unknown cost_mode: {cost_mode}")

    def leg_cost(shares: Decimal) -> Decimal:
        if cost_mode == "first_leg":
            px = _first_leg_price(up_px, up_sz, down_px, down_sz)
            return shares * px + taker_fee(shares, px, market.fee_rate, market.fee_exponent)
        quote = residual_after_fees(shares, up_px, down_px, market.fee_rate, market.fee_exponent)
        return quote["cost"]

    # Each buy must meet the exchange ~$1 minimum notional (Up and Down),
    # otherwise the cheap second leg is rejected after the first already filled.
    min_buy_notional = Decimal("1")
    notional_need = min_size
    for px in (up_px, down_px):
        if px > 0:
            need = ceil_shares(min_buy_notional / px)
            if need > notional_need:
                notional_need = need
    if s > 0 and s < notional_need:
        if notional_need <= displayed and leg_cost(notional_need) <= spend:
            s = notional_need
        else:
            return Decimal("0"), "both_legs_cannot_meet_min_buy_notional"

    while s >= max(min_size, notional_need):
        if leg_cost(s) <= spend:
            if s < displayed:
                if budget is not None and d(budget) < cash:
                    return s, "ok_capped_by_size_fraction"
                return s, "ok_capped_by_cash"
            return s, "ok_capped_by_displayed_size"
        s = floor_shares(s - Decimal("0.01"))
    if s > 0 and s < notional_need:
        return Decimal("0"), "both_legs_cannot_meet_min_buy_notional"
    if budget is not None and d(budget) < cash:
        return Decimal("0"), "size_fraction_cannot_cover_min_order"
    return Decimal("0"), "cash_cannot_cover_min_plus_fees"


def observe_gap(
    market: Market,
    up: Book,
    down: Book,
    cash: Decimal,
    budget: Decimal | None = None,
) -> dict[str, Any] | None:
    ua = up.best_ask()
    da = down.best_ask()
    if not ua or not da:
        return None
    up_px, up_sz = ua
    down_px, down_sz = da
    gross_sum = up_px + down_px
    if gross_sum >= 1:
        return None
    shares, reason = max_tradeable_shares(up, down, market, cash, budget=budget, cost_mode="both_legs")
    quote = None
    if shares > 0:
        quote = residual_after_fees(shares, up_px, down_px, market.fee_rate, market.fee_exponent)
    else:
        # Still report residual at the displayed min(size) even if untradeable,
        # using min(displayed, 1 share unit of min_order) for illustration.
        probe = floor_shares(min(up_sz, down_sz, market.min_order_size))
        if probe > 0:
            quote = residual_after_fees(probe, up_px, down_px, market.fee_rate, market.fee_exponent)
    ub = up.best_bid()
    db = down.best_bid()
    rec = {
        "kind": "opportunity",
        "market_key": market.key(),
        "slug": market.slug,
        "tf": market.tf,
        "observed_at": iso(now()),
        "up_ask": str(up_px),
        "up_ask_size": str(up_sz),
        "down_ask": str(down_px),
        "down_ask_size": str(down_sz),
        "up_bid": str(ub[0]) if ub else None,
        "up_bid_size": str(ub[1]) if ub else None,
        "down_bid": str(db[0]) if db else None,
        "down_bid_size": str(db[1]) if db else None,
        "gross_sum": str(gross_sum),
        "gross_gap": str(Decimal("1") - gross_sum),
        "fee_rate": str(market.fee_rate),
        "fee_exponent": str(market.fee_exponent),
        "tradeable_shares": str(shares),
        "size_reason": reason,
        "hash_pair": hash_pair(up, down),
        "up_source": up.source,
        "down_source": down.source,
        "up_received_at": up.received_at,
        "down_received_at": down.received_at,
        "up_exchange_ts_ms": up.exchange_ts_ms,
        "down_exchange_ts_ms": down.exchange_ts_ms,
    }
    if quote:
        rec.update({k: str(v) for k, v in quote.items()})
        rec["fee_positive"] = bool(quote["residual"] > 0)
    else:
        rec["fee_positive"] = False
    return rec


def _trade_record(model: str, action: str, market: Market, **extra: Any) -> dict[str, Any]:
    rec = {
        "kind": "trade",
        "model": model,
        "action": action,
        "market_key": market.key(),
        "slug": market.slug,
        "tf": market.tf,
        "at": iso(now()),
    }
    rec.update(extra)
    return rec


def apply_optimistic(
    market: Market,
    up: Book,
    down: Book,
    ledger: Ledger,
    state: SimState,
    size_fraction: Decimal | None = None,
    marks: dict[str, dict[str, Decimal | None]] | None = None,
) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    pair = hash_pair(up, down)
    if state.last_opt_hash.get(market.key()) == pair:
        return events
    state.last_opt_hash[market.key()] = pair
    if not market.accepting_orders:
        return events
    equity = ledger.mark_equity(marks or {})
    budget = position_budget(ledger.cash, equity, size_fraction)
    shares, reason = max_tradeable_shares(
        up, down, market, ledger.cash, budget=budget, cost_mode="both_legs"
    )
    if shares <= 0:
        return events
    ua, da = up.best_ask(), down.best_ask()
    assert ua and da
    quote = residual_after_fees(shares, ua[0], da[0], market.fee_rate, market.fee_exponent)
    if quote["residual"] <= 0:
        return events
    ledger.buy(market.key(), "Up", shares, ua[0], quote["fee_up"])
    ledger.buy(market.key(), "Down", shares, da[0], quote["fee_down"])
    ledger.merge(market.key(), shares)
    events.append(
        _trade_record(
            "optimistic",
            "both_legs_fill_and_merge",
            market,
            shares=str(shares),
            up_ask=str(ua[0]),
            down_ask=str(da[0]),
            fee_up=str(quote["fee_up"]),
            fee_down=str(quote["fee_down"]),
            residual=str(quote["residual"]),
            hash_pair=pair,
            size_reason=reason,
            cash_cap=str(budget),
            equity=str(equity),
            size_fraction=str(size_fraction) if size_fraction is not None else None,
            cash_after=str(ledger.cash),
        )
    )
    return events


def _complete_or_unwind(
    market: Market,
    up: Book,
    down: Book,
    ledger: Ledger,
    pending: PendingLeg,
) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    other_book = down if pending.filled_side == "Up" else up
    held_book = up if pending.filled_side == "Up" else down
    other_ask = other_book.best_ask()
    held_bid = held_book.best_bid()
    shares = pending.shares
    entry_cost = shares * pending.entry_price + pending.entry_fee

    can_complete = False
    complete_residual = None
    fee_other = None
    if other_ask and other_ask[1] >= shares and market.accepting_orders:
        fee_other = taker_fee(shares, other_ask[0], market.fee_rate, market.fee_exponent)
        complete_cost = entry_cost + shares * other_ask[0] + fee_other
        complete_residual = shares - complete_cost
        can_complete = True

    unwind_pnl = None
    unwind_info = None
    unwind_size = Decimal("0")
    if held_bid and held_bid[1] > 0:
        unwind_size = min(shares, held_bid[1])
        # If only a partial bid is posted, compare completing vs selling the
        # *full* intended size only when the full size is displayed.
        unwind_info = unwind_proceeds(unwind_size, held_bid[0], market.fee_rate, market.fee_exponent)
        # PnL vs entry is only exact for a full unwind.
        if unwind_size == shares:
            unwind_pnl = unwind_info["proceeds"] - entry_cost

    should_complete = False
    if can_complete and complete_residual is not None:
        if unwind_pnl is None:
            # No full unwind available; completing a locked residual is
            # preferred when residual >= 0. A negative residual with no
            # unwind still completes only if residual is better than
            # holding an unhedged leg (we do not assume that). If residual
            # is negative and we cannot fully unwind, skip complete and try
            # a partial unwind.
            should_complete = complete_residual >= 0
        else:
            should_complete = complete_residual >= unwind_pnl

    if should_complete and other_ask is not None and fee_other is not None:
        ledger.buy(market.key(), pending.other_side, shares, other_ask[0], fee_other)
        ledger.merge(market.key(), shares)
        events.append(
            _trade_record(
                "conservative",
                "second_leg_fill_and_merge",
                market,
                shares=str(shares),
                first_leg=pending.filled_side,
                first_price=str(pending.entry_price),
                first_fee=str(pending.entry_fee),
                second_leg=pending.other_side,
                second_ask=str(other_ask[0]),
                second_fee=str(fee_other),
                residual=str(complete_residual),
                cash_after=str(ledger.cash),
                compared_unwind_pnl=str(unwind_pnl) if unwind_pnl is not None else None,
            )
        )
        return events

    if unwind_info is not None and unwind_size > 0:
        proceeds = ledger.sell(market.key(), pending.filled_side, unwind_size, held_bid[0], unwind_info["fee"])
        pnl = proceeds - (unwind_size / shares * entry_cost if shares else Decimal("0"))
        remaining = shares - unwind_size
        events.append(
            _trade_record(
                "conservative",
                "unwind_partial" if remaining > 0 else "unwind_full",
                market,
                shares_sold=str(unwind_size),
                shares_remaining=str(remaining),
                first_leg=pending.filled_side,
                bid=str(held_bid[0]),
                fee=str(unwind_info["fee"]),
                proceeds=str(proceeds),
                approx_pnl=str(pnl),
                cash_after=str(ledger.cash),
                reason="second_leg_unavailable_or_worse",
            )
        )
        if remaining > 0:
            pending.shares = remaining
            # Leave pending in place for the caller.
            events.append({"kind": "pending_remains", "market_key": market.key(), "shares": str(remaining)})
        return events

    events.append(
        _trade_record(
            "conservative",
            "hold_no_bid_to_unwind",
            market,
            shares=str(shares),
            first_leg=pending.filled_side,
        )
    )
    return events


def apply_conservative(
    market: Market,
    up: Book,
    down: Book,
    ledger: Ledger,
    state: SimState,
    size_fraction: Decimal | None = None,
    marks: dict[str, dict[str, Decimal | None]] | None = None,
) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    pair = hash_pair(up, down)
    key = market.key()
    pending = state.pending.get(key)

    if pending is not None:
        if state.last_con_hash.get(key) == pair:
            # Same book as when we entered or last evaluated; wait for a change.
            return events
        state.last_con_hash[key] = pair
        ev = _complete_or_unwind(market, up, down, ledger, pending)
        events.extend(ev)
        stays = any(
            e.get("kind") == "pending_remains" or e.get("action") == "hold_no_bid_to_unwind"
            for e in ev
        )
        if not stays:
            state.pending.pop(key, None)
        return events

    # No pending: maybe open a one-leg fill on a new hash.
    if state.last_con_hash.get(key) == pair:
        return events
    state.last_con_hash[key] = pair
    if not market.accepting_orders:
        return events
    equity = ledger.mark_equity(marks or {})
    budget = position_budget(ledger.cash, equity, size_fraction)
    # With an explicit equity fraction, cap the first-leg debit only.
    # Without one, keep the original two-leg cash affordability rule.
    cost_mode = "first_leg" if size_fraction is not None else "both_legs"
    shares, reason = max_tradeable_shares(
        up, down, market, ledger.cash, budget=budget, cost_mode=cost_mode
    )
    if shares <= 0:
        return events
    ua, da = up.best_ask(), down.best_ask()
    assert ua and da
    quote = residual_after_fees(shares, ua[0], da[0], market.fee_rate, market.fee_exponent)
    if quote["residual"] <= 0:
        return events
    # Thinner displayed ask is assumed to be the binding / more fragile leg.
    if ua[1] < da[1] or (ua[1] == da[1]):
        filled_side, other_side, px, fee = "Up", "Down", ua[0], quote["fee_up"]
    else:
        filled_side, other_side, px, fee = "Down", "Up", da[0], quote["fee_down"]
    ledger.buy(key, filled_side, shares, px, fee)
    state.pending[key] = PendingLeg(
        market_key=key,
        filled_side=filled_side,
        other_side=other_side,
        shares=shares,
        entry_price=px,
        entry_fee=fee,
        entry_hash_pair=pair,
        opened_at=iso(now()),
    )
    events.append(
        _trade_record(
            "conservative",
            "first_leg_fill",
            market,
            shares=str(shares),
            first_leg=filled_side,
            first_price=str(px),
            first_fee=str(fee),
            other_leg=other_side,
            hash_pair=pair,
            size_reason=reason,
            cash_cap=str(budget),
            equity=str(equity),
            size_fraction=str(size_fraction) if size_fraction is not None else None,
            observed_residual_if_both_filled=str(quote["residual"]),
            cash_after=str(ledger.cash),
        )
    )
    return events


def e_action_is_hold(events: list[dict[str, Any]]) -> bool:
    return any(e.get("action") == "hold_no_bid_to_unwind" for e in events)


def marks_from_books(books_by_market: dict[str, dict[str, Book]]) -> dict[str, dict[str, Decimal | None]]:
    out: dict[str, dict[str, Decimal | None]] = {}
    for key, pair in books_by_market.items():
        up = pair.get("Up")
        down = pair.get("Down")
        ub = up.best_bid() if up else None
        db = down.best_bid() if down else None
        out[key] = {"Up": ub[0] if ub else None, "Down": db[0] if db else None}
    return out
