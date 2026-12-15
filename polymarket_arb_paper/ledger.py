from __future__ import annotations

import json
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any

from .fees import d
from .timeutil import iso, now

STARTING_CASH = Decimal("10000")
MONEY_QUANT = Decimal("0.000001")


def _q(x: Decimal) -> Decimal:
    return d(x).quantize(MONEY_QUANT)


@dataclass
class Position:
    up: Decimal = Decimal("0")
    down: Decimal = Decimal("0")
    up_cost: Decimal = Decimal("0")    # cash paid (price * shares + fees) for current Up
    down_cost: Decimal = Decimal("0")  # cash paid for current Down

    def is_flat(self) -> bool:
        return self.up == 0 and self.down == 0


@dataclass
class Ledger:
    name: str
    cash: Decimal = STARTING_CASH
    starting_cash: Decimal = STARTING_CASH
    positions: dict[str, Position] = field(default_factory=dict)
    realized_pnl: Decimal = Decimal("0")
    fees_paid: Decimal = Decimal("0")
    n_trades: int = 0
    n_merges: int = 0
    n_unwinds: int = 0
    n_redeems: int = 0
    updated_at: str = ""

    def _pos(self, market_key: str) -> Position:
        if market_key not in self.positions:
            self.positions[market_key] = Position()
        return self.positions[market_key]

    def note_fee(self, fee: Decimal) -> None:
        """Accumulate a reporting-only fee that was already embedded in cash flow.

        Official making/taking amounts are fee-inclusive, so buy/sell book the
        net cash with fee=0. Call this afterward so fees_paid still rises for
        reports without debiting cash a second time.
        """
        fee = d(fee)
        if fee <= 0:
            return
        self.fees_paid = _q(self.fees_paid + fee)
        self.updated_at = iso(now())

    def buy(self, market_key: str, side: str, shares: Decimal, price: Decimal, fee: Decimal) -> None:
        shares, price, fee = d(shares), d(price), d(fee)
        cost = _q(shares * price + fee)
        if cost > self.cash:
            raise RuntimeError(f"{self.name}: insufficient cash {self.cash} for cost {cost}")
        self.cash = _q(self.cash - cost)
        self.fees_paid = _q(self.fees_paid + fee)
        pos = self._pos(market_key)
        if side == "Up":
            pos.up += shares
            pos.up_cost = _q(pos.up_cost + cost)
        elif side == "Down":
            pos.down += shares
            pos.down_cost = _q(pos.down_cost + cost)
        else:
            raise ValueError(side)
        self.n_trades += 1
        self.updated_at = iso(now())

    def sell(self, market_key: str, side: str, shares: Decimal, price: Decimal, fee: Decimal) -> Decimal:
        shares, price, fee = d(shares), d(price), d(fee)
        pos = self._pos(market_key)
        held = pos.up if side == "Up" else pos.down
        if shares > held:
            raise RuntimeError(f"{self.name}: cannot sell {shares} {side} of {market_key}, have {held}")
        proceeds = _q(shares * price - fee)
        self.cash = _q(self.cash + proceeds)
        self.fees_paid = _q(self.fees_paid + fee)
        if side == "Up":
            allocated = _q(pos.up_cost * shares / held) if held else Decimal("0")
            pos.up -= shares
            pos.up_cost = _q(pos.up_cost - allocated)
            if pos.up == 0:
                pos.up_cost = Decimal("0")
        else:
            allocated = _q(pos.down_cost * shares / held) if held else Decimal("0")
            pos.down -= shares
            pos.down_cost = _q(pos.down_cost - allocated)
            if pos.down == 0:
                pos.down_cost = Decimal("0")
        self.realized_pnl = _q(self.realized_pnl + proceeds - allocated)
        if pos.is_flat():
            self.positions.pop(market_key, None)
        self.n_trades += 1
        self.n_unwinds += 1
        self.updated_at = iso(now())
        return proceeds

    def merge(self, market_key: str, shares: Decimal) -> Decimal:
        shares = d(shares)
        pos = self._pos(market_key)
        if shares > pos.up or shares > pos.down:
            raise RuntimeError(f"{self.name}: cannot merge {shares} on {market_key}: {pos}")
        up_alloc = _q(pos.up_cost * shares / pos.up) if pos.up else Decimal("0")
        down_alloc = _q(pos.down_cost * shares / pos.down) if pos.down else Decimal("0")
        pos.up -= shares
        pos.down -= shares
        pos.up_cost = _q(pos.up_cost - up_alloc)
        pos.down_cost = _q(pos.down_cost - down_alloc)
        if pos.up == 0:
            pos.up_cost = Decimal("0")
        if pos.down == 0:
            pos.down_cost = Decimal("0")
        credit = _q(shares)
        self.cash = _q(self.cash + credit)
        self.realized_pnl = _q(self.realized_pnl + credit - up_alloc - down_alloc)
        self.n_merges += 1
        if pos.is_flat():
            self.positions.pop(market_key, None)
        self.updated_at = iso(now())
        return credit

    def redeem(self, market_key: str, winning_side: str, shares: Decimal) -> Decimal:
        shares = d(shares)
        pos = self._pos(market_key)
        if winning_side == "Up":
            if shares > pos.up:
                raise RuntimeError("redeem exceeds Up inventory")
            win_alloc = _q(pos.up_cost * shares / pos.up) if pos.up else Decimal("0")
            lose_alloc = _q(pos.down_cost)
            pos.up -= shares
            pos.up_cost = _q(pos.up_cost - win_alloc)
            if pos.up == 0:
                pos.up_cost = Decimal("0")
            pos.down = Decimal("0")
            pos.down_cost = Decimal("0")
        elif winning_side == "Down":
            if shares > pos.down:
                raise RuntimeError("redeem exceeds Down inventory")
            win_alloc = _q(pos.down_cost * shares / pos.down) if pos.down else Decimal("0")
            lose_alloc = _q(pos.up_cost)
            pos.down -= shares
            pos.down_cost = _q(pos.down_cost - win_alloc)
            if pos.down == 0:
                pos.down_cost = Decimal("0")
            pos.up = Decimal("0")
            pos.up_cost = Decimal("0")
        else:
            raise ValueError(winning_side)
        credit = _q(shares)
        self.cash = _q(self.cash + credit)
        self.realized_pnl = _q(self.realized_pnl + credit - win_alloc - lose_alloc)
        self.n_redeems += 1
        if pos.is_flat():
            self.positions.pop(market_key, None)
        self.updated_at = iso(now())
        return credit

    def write_off_losing(self, market_key: str, losing_side: str, shares: Decimal) -> None:
        """Drop losing leftover shares at official settlement price 0. No cash credit."""
        shares = d(shares)
        pos = self._pos(market_key)
        if losing_side == "Up":
            if shares > pos.up:
                raise RuntimeError("write-off exceeds Up inventory")
            allocated = _q(pos.up_cost * shares / pos.up) if pos.up else Decimal("0")
            pos.up -= shares
            pos.up_cost = _q(pos.up_cost - allocated)
            if pos.up == 0:
                pos.up_cost = Decimal("0")
        elif losing_side == "Down":
            if shares > pos.down:
                raise RuntimeError("write-off exceeds Down inventory")
            allocated = _q(pos.down_cost * shares / pos.down) if pos.down else Decimal("0")
            pos.down -= shares
            pos.down_cost = _q(pos.down_cost - allocated)
            if pos.down == 0:
                pos.down_cost = Decimal("0")
        else:
            raise ValueError(losing_side)
        self.realized_pnl = _q(self.realized_pnl - allocated)
        if pos.is_flat():
            self.positions.pop(market_key, None)
        self.updated_at = iso(now())

    def grant_shares(self, market_key: str, side: str, shares: Decimal, cost: Decimal | None = None) -> None:
        """Add shares already paid for (or recovered from an unbooked fill).

        Does not debit cash, increment n_trades, or invent fees. Use this
        when the exchange already holds (or has redeemed) inventory the
        shadow book missed, so a later redeem/merge can credit $1/share.
        """
        shares = d(shares)
        if shares <= 0:
            return
        added_cost = d("0") if cost is None else d(cost)
        pos = self._pos(market_key)
        if side == "Up":
            pos.up += shares
            pos.up_cost = _q(pos.up_cost + added_cost)
        elif side == "Down":
            pos.down += shares
            pos.down_cost = _q(pos.down_cost + added_cost)
        else:
            raise ValueError(side)
        self.updated_at = iso(now())

    def apply_resolution(self, market_key: str, up_p: Decimal, down_p: Decimal) -> list[dict[str, Any]]:

        """Settle leftover inventory from official 1/0 outcomePrices.

        Winning leftovers are redeemed 1:1 for cash. Losing leftovers are
        written off at 0 and do not change cash. A Down-only loser is cleared
        without a redeem credit.
        """
        up_p, down_p = d(up_p), d(down_p)
        pos = self.positions.get(market_key)
        if not pos or pos.is_flat():
            return []
        if up_p + down_p != 1:
            return []
        if up_p == 1 and down_p == 0:
            winner, loser = "Up", "Down"
            win_shares, lose_shares = pos.up, pos.down
        elif down_p == 1 and up_p == 0:
            winner, loser = "Down", "Up"
            win_shares, lose_shares = pos.down, pos.up
        else:
            return []
        events: list[dict[str, Any]] = []
        if win_shares > 0:
            # redeem() also zeros any remaining losing inventory.
            credit = self.redeem(market_key, winner, win_shares)
            events.append({
                "action": "redeem",
                "side": winner,
                "shares": str(win_shares),
                "credit": str(credit),
                "cash_after": str(self.cash),
            })
        elif lose_shares > 0:
            self.write_off_losing(market_key, loser, lose_shares)
            events.append({
                "action": "expire_losing_zero",
                "side": loser,
                "shares": str(lose_shares),
                "credit": "0",
                "cash_after": str(self.cash),
            })
        return events

    def mark_equity(self, marks: dict[str, dict[str, Decimal | None]]) -> Decimal:
        """Mark inventory at provided bids. Missing marks count as 0 (disclosed)."""
        equity = self.cash
        for key, pos in self.positions.items():
            m = marks.get(key) or {}
            up_bid = m.get("Up")
            down_bid = m.get("Down")
            if pos.up and up_bid is not None:
                equity += pos.up * d(up_bid)
            if pos.down and down_bid is not None:
                equity += pos.down * d(down_bid)
        return _q(equity)

    def as_dict(self, marks: dict[str, dict[str, Decimal | None]] | None = None) -> dict[str, Any]:
        equity = self.mark_equity(marks or {})
        return {
            "name": self.name,
            "starting_cash": str(self.starting_cash),
            "cash": str(self.cash),
            "equity": str(equity),
            "realized_pnl": str(_q(self.realized_pnl)),
            "fees_paid": str(self.fees_paid),
            "n_trades": self.n_trades,
            "n_merges": self.n_merges,
            "n_unwinds": self.n_unwinds,
            "n_redeems": self.n_redeems,
            "open_positions": {
                k: {"Up": str(v.up), "Down": str(v.down)}
                for k, v in self.positions.items()
                if not v.is_flat()
            },
            "updated_at": self.updated_at or iso(now()),
        }

    def save(self, path: Path, marks: dict[str, dict[str, Decimal | None]] | None = None) -> None:
        from .persist import atomic_write_text

        atomic_write_text(path, json.dumps(self.as_dict(marks), indent=2) + "\n")


def new_pair(starting_cash: Decimal | None = None) -> dict[str, Ledger]:
    cash = starting_cash if starting_cash is not None else STARTING_CASH
    return {
        "optimistic": Ledger(name="optimistic", cash=cash, starting_cash=cash),
        "conservative": Ledger(name="conservative", cash=cash, starting_cash=cash),
    }
