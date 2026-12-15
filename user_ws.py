"""Official authenticated CLOB user WebSocket for live order/trade updates.

Official endpoint: wss://ws-subscriptions-clob.polymarket.com/ws/user
Subscribe immediately after connecting with CLOB API credentials:
{"auth": {"apiKey": "...", "secret": "...", "passphrase": "..."}, "type": "user"}
Send the text frame PING every 10 seconds; the server replies with PONG.

This channel is only for the live code path. It must not be started when
DRY_RUN is true, and dry-run must not require PRIVATE_KEY or these creds.
Never log credential values.
Fills are taken from size_matched (cumulative) on official order events,
never from a bare success flag. Trade events are not booked directly
because the same match can be published again as it settles (MATCHED → CONFIRMED).
"""
from __future__ import annotations

import asyncio
import json
import math
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

log = logging.getLogger("arb.user_ws")

USER_WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/user"
PING_EVERY = 10.0
OPEN_TIMEOUT = 10.0
STALE_AFTER = 30.0
MAX_QUEUE = 1024
APP_QUEUE_MAX = 256

_TERMINAL_ORDER_STATUSES = {
    "canceled",
    "cancelled",
    "unmatched",
    "expired",
    "rejected",
    "invalid",
    "failed",
}
_CANCEL_EVENT_TYPES = {"cancellation", "cancel"}


def should_start_user_feed(dry_run: bool, auth: dict | None) -> bool:
    """User WS starts only when live AND official auth fields are present."""
    if dry_run:
        return False
    if not isinstance(auth, dict):
        return False
    return all(auth.get(k) for k in ("apiKey", "secret", "passphrase"))


def clob_user_ws_auth(creds: Any) -> dict | None:
    """Map SDK or dict credentials to official user-channel auth fields.

    Official subscribe auth is {apiKey, secret, passphrase}.
    py-clob-client-v2 ApiCreds uses api_key, api_secret, api_passphrase.
    Returns None if any field is missing. Never logs values.
    """
    if creds is None:
        return None

    def _get(*keys: str) -> str | None:
        for key in keys:
            if isinstance(creds, dict):
                value = creds.get(key)
            else:
                value = getattr(creds, key, None)
            if value:
                return str(value)
        return None

    api_key = _get("apiKey", "api_key")
    secret = _get("secret", "api_secret")
    passphrase = _get("passphrase", "api_passphrase")
    if not api_key or not secret or not passphrase:
        return None
    return {"apiKey": api_key, "secret": secret, "passphrase": passphrase}


def build_user_feed(cfg, executor, on_message) -> UserFeed | None:
    """Construct a UserFeed only when DRY_RUN is false and creds exist."""
    dry_run = bool(getattr(cfg, "dry_run", True))
    auth = clob_user_ws_auth(getattr(executor, "user_ws_auth", None))
    if not should_start_user_feed(dry_run, auth):
        if dry_run:
            print("[用户通道] DRY-RUN 下不连接官方用户 WebSocket（该通道仅实盘订单/成交用，且需要登录凭证）")
        else:
            print("[用户通道] 未启动：缺少官方 CLOB API 凭证（apiKey/secret/passphrase）")
        return None
    return UserFeed(auth, on_message)


class UserFeed:
    def __init__(self, auth: dict, on_message: Callable[[dict], Awaitable[None] | None]):
        official = clob_user_ws_auth(auth)
        if not should_start_user_feed(False, official):
            raise ValueError("user websocket requires official CLOB apiKey, secret, and passphrase")
        assert official is not None
        self._auth = official
        self.on_message = on_message
        self.connected = False
        self.subscribed = False
        self.connected_at: float | None = None
        self.last_message_at: float | None = None
        self.last_pong_at: float | None = None
        self.last_error: str | None = None
        self.backpressured = False
        # Sticky until the main loop observes and clears it (reconnect must not
        # hide a backlog that the loop has not handled yet).
        self.backpressure_pending = False
        self.dropped_messages = 0
        self.reconnects = 0
        self._ingress: asyncio.Queue | None = None
        self._ws: Any = None
        self._on_reconnect: Callable[[], Awaitable[None] | None] | None = None

    def set_on_reconnect(self, cb: Callable[[], Awaitable[None] | None] | None) -> None:
        self._on_reconnect = cb

    def subscribe_payload(self) -> dict:
        return {"auth": dict(self._auth), "type": "user"}

    def _now(self) -> float:
        try:
            return asyncio.get_running_loop().time()
        except RuntimeError:
            return 0.0

    def is_healthy(self, now: float | None = None, stale_after: float = STALE_AFTER) -> bool:
        if self.backpressured:
            return False
        if not self.connected:
            return False
        now = self._now() if now is None else now
        last = self.last_message_at or self.last_pong_at
        if last is None:
            if self.connected_at is None:
                return False
            return (now - self.connected_at) < stale_after
        return (now - last) < stale_after

    async def force_reconnect(self) -> None:
        ws = self._ws
        if ws is None:
            return
        log.warning("closing stale user websocket to force reconnect")
        try:
            await asyncio.wait_for(ws.close(), timeout=5)
        except Exception as e:  # noqa: BLE001
            log.warning("close stale user websocket: %s", e)
            try:
                await ws.close()
            except Exception:  # noqa: BLE001
                pass

    async def run_forever(self, stop: asyncio.Event) -> None:
        delay = 1.0
        first = True
        while not stop.is_set():
            try:
                await self._session(stop)
                delay = 1.0
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                self.connected = False
                self.subscribed = False
                self.last_error = str(e)
                log.warning("user websocket session ended: %s", e)
                if not first:
                    self.reconnects += 1
                try:
                    await asyncio.wait_for(stop.wait(), timeout=min(delay, 30.0))
                except asyncio.TimeoutError:
                    pass
                delay = min(delay * 2, 30.0)
            else:
                if not stop.is_set():
                    self.reconnects += 1
                    try:
                        await asyncio.wait_for(stop.wait(), timeout=min(delay, 30.0))
                    except asyncio.TimeoutError:
                        pass
                    delay = min(delay * 2, 30.0)
            first = False

    async def _session(self, stop: asyncio.Event) -> None:
        import websockets

        log.info("connecting to %s", USER_WS_URL)
        async with websockets.connect(
            USER_WS_URL,
            ping_interval=None,  # official app-level PING every 10s
            open_timeout=OPEN_TIMEOUT,
            close_timeout=5,
            max_size=2**23,
            max_queue=MAX_QUEUE,
        ) as ws:
            self._ws = ws
            self.connected = True
            self.connected_at = self._now()
            self.last_message_at = None
            self.last_pong_at = None
            self.last_error = None
            self.subscribed = False
            # Official docs: send the subscription frame immediately after connecting.
            await ws.send(json.dumps(self.subscribe_payload()))
            self.subscribed = True
            log.info("user websocket subscribed")
            if self._on_reconnect is not None:
                result = self._on_reconnect()
                if asyncio.iscoroutine(result):
                    await result
            self._ingress = asyncio.Queue(maxsize=APP_QUEUE_MAX)
            # Current-session flag only; backpressure_pending stays sticky.
            self.backpressured = False
            ping_task = asyncio.create_task(self._ping_loop(stop))
            consumer_task = asyncio.create_task(self._consume_ingress(stop))
            try:
                async for raw in ws:
                    if stop.is_set():
                        break
                    now = self._now()
                    self.last_message_at = now
                    if raw == 'PONG' or raw == b'PONG':
                        self.last_pong_at = now
                        continue
                    try:
                        payload = json.loads(raw)
                    except json.JSONDecodeError:
                        log.warning('non-JSON user ws frame')
                        continue
                    messages = payload if isinstance(payload, list) else [payload]
                    for msg in messages:
                        if not isinstance(msg, dict):
                            continue
                        try:
                            self._ingress.put_nowait(msg)
                        except asyncio.QueueFull:
                            self.backpressured = True
                            self.backpressure_pending = True
                            self.dropped_messages += 1
                            log.warning(
                                'user ws slow consumer: ingress full (%s); marking backpressured and closing',
                                APP_QUEUE_MAX,
                            )
                            try:
                                await asyncio.wait_for(ws.close(), timeout=5)
                            except Exception as e:  # noqa: BLE001
                                log.warning('user slow-consumer close failed: %s', e)
                            return

            finally:
                ping_task.cancel()
                # Deliver any frames already queued before tearing down the
                # consumer, so a clean socket close does not drop the last book.
                q = self._ingress
                if q is not None:
                    while True:
                        try:
                            msg = q.get_nowait()
                        except asyncio.QueueEmpty:
                            break
                        result = self.on_message(msg)
                        if asyncio.iscoroutine(result):
                            await result
                consumer_task.cancel()
                try:
                    await ping_task
                except (asyncio.CancelledError, Exception):
                    pass
                try:
                    await consumer_task
                except (asyncio.CancelledError, Exception):
                    pass
                self.connected = False
                self.subscribed = False
                self._ws = None
                self._ingress = None

    async def _consume_ingress(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            q = self._ingress
            if q is None:
                return
            msg = await q.get()
            result = self.on_message(msg)
            if asyncio.iscoroutine(result):
                await result

    async def _ping_loop(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            await asyncio.sleep(PING_EVERY)
            ws = self._ws
            if ws is None:
                return
            if not self.is_healthy():
                log.warning("user websocket stale (no frame for %.1fs); closing", STALE_AFTER)
                try:
                    await asyncio.wait_for(ws.close(), timeout=5)
                except Exception as e:  # noqa: BLE001
                    log.warning("stale user close failed: %s", e)
                return
            try:
                await ws.send("PING")
            except Exception as e:  # noqa: BLE001
                log.warning("user PING failed: %s", e)
                return


def _event_type(msg: dict) -> str:
    et = msg.get("event_type") or msg.get("eventType")
    if et:
        return str(et).lower()
    if msg.get("topic") == "user" and msg.get("type"):
        return str(msg["type"]).lower()
    return ""


def _payload(msg: dict) -> dict:
    payload = msg.get("payload")
    if isinstance(payload, dict):
        return payload
    return msg


def _first_number(data: dict, keys: tuple[str, ...]) -> float | None:
    for key in keys:
        if key in data and data[key] is not None and data[key] != "":
            try:
                return float(data[key])
            except (TypeError, ValueError):
                continue
    return None


# Numeric fields read from user-channel order events, REST open-order snapshot
# rows and official order details. A field that is present but unparseable,
# negative, NaN or Inf must never be treated as zero / rejection / terminal.
_ORDER_SIZE_KEYS = (
    "size_matched", "sizeMatched", "matched_size", "filled_size",
    "size_filled", "filledSize", "filledQty",
)
_ORDER_AMOUNT_KEYS = (
    "making_amount", "makingAmount", "taking_amount", "takingAmount",
)
_ORDER_NUMERIC_KEYS = _ORDER_SIZE_KEYS + _ORDER_AMOUNT_KEYS


def invalid_order_numeric_fields(data: dict) -> str:
    """Return a reason when a present numeric field is unparseable / negative / non-finite.

    Missing, None and empty-string values are not invalid (they mean "absent").
    """
    if not isinstance(data, dict):
        return ""
    for key in _ORDER_NUMERIC_KEYS:
        if key not in data:
            continue
        raw = data.get(key)
        if raw is None or raw == "":
            continue
        if isinstance(raw, bool):
            return f"{key} unparseable"
        try:
            value = float(raw)
        except (TypeError, ValueError, OverflowError):
            return f"{key} unparseable"
        if not math.isfinite(value):
            return f"{key} non-finite"
        if value < 0:
            return f"{key} negative"
    return ""


def _present_size_field(data: dict) -> bool:
    """True when any matched-size field is present with a non-empty value."""
    if not isinstance(data, dict):
        return False
    for key in _ORDER_SIZE_KEYS:
        if key in data and data.get(key) is not None and data.get(key) != "":
            return True
    return False


def _order_id_from(data: dict) -> str | None:
    for key in ("id", "order_id", "orderId", "orderID"):
        value = data.get(key)
        if value:
            return str(value)
    return None


@dataclass
class TrackedLiveOrder:
    order_id: str
    intent: Any
    info: dict
    booked_size: float = 0.0
    booked_making: float | None = None
    booked_taking: float | None = None
    terminal: bool = False
    # Size actually booked into the ledger. Distinct from booked_size, which
    # apply_message advances as soon as the user channel reports size_matched,
    # even if official making is still missing and on_filled has not run.
    ledger_booked_size: float = 0.0
    # Independent evidence that the order finally finished (FAK place response,
    # official detail terminal status, user-channel terminal event). A FAK can
    # finish partially filled, so final_done is not implied by booked >= intended.
    final_done: bool = False
    # Cumulative official amounts OBSERVED on the user channel / REST detail.
    # Distinct from booked_making/booked_taking, which only advance after
    # strategy.on_filled() succeeded. Observed amounts must never be used as the
    # "already booked" base when converting a cumulative lookup to an increment.
    observed_making: float | None = None
    observed_taking: float | None = None


@dataclass
class UserFillDelta:
    order_id: str
    incremental_size: float
    cumulative_size: float
    terminal: bool
    rejected: bool
    reason: str
    intent: Any = None
    info: dict = field(default_factory=dict)
    making_amount: float | None = None
    taking_amount: float | None = None


class LiveFillTracker:
    """Track live orders and book fills from official user-channel size_matched."""

    def __init__(self) -> None:
        self.orders: dict[str, TrackedLiveOrder] = {}
        self._unknown_order_events: dict[str, list[dict]] = {}
        self._unknown_order_events_cap = 200

    def _buffer_unknown_order_event(self, order_id: str, data: dict) -> None:
        if not isinstance(data, dict):
            return
        buf = self._unknown_order_events.setdefault(str(order_id), [])
        buf.append(dict(data))
        if len(buf) > 20:
            del buf[:-20]
        if len(self._unknown_order_events) > self._unknown_order_events_cap:
            oldest = next(iter(self._unknown_order_events))
            self._unknown_order_events.pop(oldest, None)

    def register(self, order_id: str, intent, info: dict, booked_size: float = 0.0,
                 booked_making: float | None = None, booked_taking: float | None = None,
                 ledger_booked_size: float | None = None) -> None:
        oid = str(order_id)
        existing = self.orders.get(oid)
        if existing is not None:
            # Always merge. Never replace a tracked order (terminal or not) with a
            # fresh row that would wipe ledger_booked_size back to 0.
            if booked_size:
                existing.booked_size = max(existing.booked_size, float(booked_size or 0.0))
            if ledger_booked_size is not None:
                try:
                    existing.ledger_booked_size = max(
                        existing.ledger_booked_size, float(ledger_booked_size or 0.0),
                    )
                except (TypeError, ValueError):
                    pass
            if booked_making is not None:
                try:
                    making = float(booked_making)
                except (TypeError, ValueError):
                    making = None
                if making is not None:
                    prev = existing.booked_making
                    existing.booked_making = making if prev is None else max(prev, making)
            if booked_taking is not None:
                try:
                    taking = float(booked_taking)
                except (TypeError, ValueError):
                    taking = None
                if taking is not None:
                    prev = existing.booked_taking
                    existing.booked_taking = taking if prev is None else max(prev, taking)
            if intent is not None and existing.intent is None:
                existing.intent = intent
            elif intent is not None and existing.intent is not None:
                # Prefer non-empty kind/fak from the newer intent when upgrading.
                if not getattr(existing.intent, "kind", None) and getattr(intent, "kind", None):
                    existing.intent = intent
            if info:
                existing.info = {**(existing.info or {}), **info}
            # Incomplete FAK that was premature-terminalised: reopen so place
            # response can finish booking the remainder.
            if existing.terminal:
                use_intent = existing.intent or intent
                intended = float(getattr(use_intent, "size", 0) or 0)
                fak = bool(getattr(use_intent, "fak", False))
                if (
                    fak and intended > 0
                    and float(existing.ledger_booked_size or 0) + 1e-12 < intended
                    and not getattr(existing, "final_done", False)
                ):
                    existing.terminal = False
            return
        self.orders[oid] = TrackedLiveOrder(
            order_id=oid,
            intent=intent,
            info=info,
            booked_size=float(booked_size or 0.0),
            booked_making=None if booked_making is None else float(booked_making),
            booked_taking=None if booked_taking is None else float(booked_taking),
            ledger_booked_size=0.0 if ledger_booked_size is None else float(ledger_booked_size or 0.0),
        )

    def replay_buffered_order_events(self, order_id: str | None) -> list["UserFillDelta"]:
        """Re-apply user-channel order events that arrived before registration."""
        oid = str(order_id or "")
        if not oid:
            return []
        events = self._unknown_order_events.pop(oid, [])
        out: list[UserFillDelta] = []
        for data in events:
            out.extend(self._apply_order(data))
        return out

    def ledger_booked(self, order_id: str | None) -> float:
        tracked = self.orders.get(str(order_id or ""))
        if tracked is None:
            return 0.0
        try:
            return float(tracked.ledger_booked_size or 0.0)
        except (TypeError, ValueError):
            return 0.0

    def mark_ledger_booked(self, order_id: str | None, size: float,
                           making_amount=None, taking_amount=None,
                           terminal: bool | None = None) -> None:
        """Record that on_filled has booked this official size into the ledger.

        Updates booked_size so a later user-channel size_matched only emits the
        increment, and may mark the order terminal so the market leaves
        in_flight_market_keys (FAK fills often have no later message).
        """
        oid = str(order_id or "")
        tracked = self.orders.get(oid)
        if not oid or tracked is None:
            return
        try:
            sz = float(size or 0.0)
        except (TypeError, ValueError):
            sz = 0.0
        if sz > 0:
            tracked.booked_size = max(tracked.booked_size, sz)
            tracked.ledger_booked_size = max(tracked.ledger_booked_size, sz)
        if making_amount is not None:
            try:
                making = float(making_amount)
            except (TypeError, ValueError):
                making = None
            if making is not None:
                prev = tracked.booked_making
                tracked.booked_making = making if prev is None else max(prev, making)
        if taking_amount is not None:
            try:
                taking = float(taking_amount)
            except (TypeError, ValueError):
                taking = None
            if taking is not None:
                prev = tracked.booked_taking
                tracked.booked_taking = taking if prev is None else max(prev, taking)
        if terminal is True:
            tracked.terminal = True
            return
        if terminal is False:
            return
        intended = float(getattr(tracked.intent, "size", 0) or 0)
        # FAK alone must NOT terminalise while booked size is still below the
        # intended size: early user-channel partials would otherwise lock the
        # order as terminal, and a later place-response register/replay path
        # could lose ledger_booked or treat the full cumulative as to_book.
        if intended > 0 and tracked.booked_size + 1e-12 >= intended:
            tracked.terminal = True

    def in_flight_market_keys(self) -> set[str]:
        keys: set[str] = set()
        for order in self.orders.values():
            if order.terminal:
                continue
            key = order.info.get("market_key")
            if key:
                keys.add(str(key))
        return keys

    def apply_message(self, msg: dict) -> list[UserFillDelta]:
        if not isinstance(msg, dict):
            return []
        et = _event_type(msg)
        data = _payload(msg)
        if et == "order":
            return self._apply_order(data)
        # Trade events are not booked: MATCHED and later CONFIRMED would double-count.
        return []

    def apply_rest_order(self, data: dict) -> list[UserFillDelta]:
        """Apply an open-order snapshot after a user-channel reconnect (fail-closed)."""
        if not isinstance(data, dict):
            return []
        return self._apply_order(data)

    def _apply_order(self, data: dict) -> list[UserFillDelta]:
        oid = _order_id_from(data)
        if not oid:
            return []
        tracked = self.orders.get(oid)
        if tracked is None:
            # Order not registered yet (e.g. its submit response is still in
            # flight in a worker thread). Keep the raw event and replay it
            # when the order is registered, so no user-channel fill is lost.
            self._buffer_unknown_order_event(oid, data)
            return []
        if tracked.terminal:
            return []

        # Invalid numeric field (unparseable / negative / NaN / Inf): ignore the
        # event entirely. Do not touch booked_size, observed amounts or
        # terminal, and never emit a rejection. The order stays locked until a
        # valid official event / detail arrives.
        invalid = invalid_order_numeric_fields(data)
        if invalid:
            log.warning(
                "order event for %s has invalid numeric field (%s); ignored, keeping lock",
                oid, invalid,
            )
            return []

        # Contradictory fields (e.g. size_matched=0 but filled_size=4, zero
        # shares with positive cash, or size_matched=5 with filled_size=4 while
        # the share-side amount agrees with 5): result unknown. Ignore the event
        # before booked_size / observed amounts / terminal change; never reject.
        from execution import contradictory_order_fields
        conflict = contradictory_order_fields(data, tracked.intent)
        if conflict:
            log.warning(
                "order event for %s has contradictory fields (%s); ignored, keeping lock",
                oid, conflict,
            )
            return []

        status = str(data.get("status") or data.get("order_status") or data.get("orderStatus") or "").lower()
        ev = str(
            data.get("order_event_type")
            or data.get("orderEventType")
            or data.get("type")
            or ""
        ).lower()
        terminal = status in _TERMINAL_ORDER_STATUSES or ev in _CANCEL_EVENT_TYPES

        cumulative = _first_number(data, ("size_matched", "sizeMatched", "matched_size", "filled_size"))
        intended = float(getattr(tracked.intent, "size", 0) or 0)
        if cumulative is None:
            # canceled/expired/matched without a size field: do NOT invent a
            # zero-fill rejection or terminalise. Partial fills may exist; keep
            # the order locked until official size_matched / fills prove the
            # outcome. (Explicit size_matched=0 is handled below.)
            if terminal:
                return []
            return []

        if cumulative < 0:
            return []
        # Book the official matched size, including an overfill above the plan.
        if intended > 0 and cumulative + 1e-12 >= intended:
            terminal = True
        delta = cumulative - tracked.booked_size
        if delta < 0:
            delta = 0.0
        # delta <= 0 and not terminal: still inspect amounts below; a same-size
        # event may carry official amounts that were missing earlier.
        tracked.booked_size = max(tracked.booked_size, cumulative)
        making_inc = None
        taking_inc = None
        making_cum = _first_number(data, ("making_amount", "makingAmount"))
        taking_cum = _first_number(data, ("taking_amount", "takingAmount"))
        # Increments are measured against the previously observed cumulative
        # amounts (or the ledger-booked amounts if larger). Observation itself
        # never advances booked_making/booked_taking.
        if making_cum is not None:
            prev = _max_known(getattr(tracked, "observed_making", None), tracked.booked_making)
            making_inc = making_cum - (prev or 0.0)
            if making_inc < 0:
                making_inc = 0.0
            tracked.observed_making = making_cum if tracked.observed_making is None else max(tracked.observed_making, making_cum)
        if taking_cum is not None:
            prev = _max_known(getattr(tracked, "observed_taking", None), tracked.booked_taking)
            taking_inc = taking_cum - (prev or 0.0)
            if taking_inc < 0:
                taking_inc = 0.0
            tracked.observed_taking = taking_cum if tracked.observed_taking is None else max(tracked.observed_taking, taking_cum)
        zero_increment_update = False
        if delta <= 0:
            # Same-size event: keep amounts only when they add new information
            # (amounts arrived for an already reported size) or the event is terminal.
            if (making_inc is not None and making_inc > 0) or (taking_inc is not None and taking_inc > 0) or terminal:
                zero_increment_update = True
            else:
                making_inc = None
                taking_inc = None
        if terminal:
            tracked.terminal = True
        if delta <= 0 and not zero_increment_update:
            return []
        return [
            UserFillDelta(
                order_id=oid,
                incremental_size=delta,
                cumulative_size=cumulative,
                terminal=terminal,
                rejected=terminal and tracked.booked_size <= 0,
                reason=f"user_ws size_matched={cumulative} status={status or 'n/a'}",
                intent=tracked.intent,
                info=tracked.info,
                making_amount=making_inc,
                taking_amount=taking_inc,
            )
        ]

def _max_known(*values):
    known = []
    for v in values:
        if v is None:
            continue
        try:
            known.append(float(v))
        except (TypeError, ValueError):
            continue
    return max(known) if known else None


def _float_field(data: dict, keys: tuple[str, ...], default: float | None = None) -> float | None:
    value = _first_number(data, keys)
    return default if value is None else value


def _open_order_token(data: dict) -> str:
    return str(
        data.get("asset_id") or data.get("assetId")
        or data.get("token_id") or data.get("tokenId") or ""
    )


def _resolve_market_side(token_id: str, strategy, markets=None):
    mapped = None
    resolver = getattr(strategy, "_token_to_market_side", None)
    if callable(resolver):
        mapped = resolver(token_id)
    if mapped is not None:
        return mapped
    rows = []
    if isinstance(markets, dict):
        rows = list(markets.values())
    elif markets:
        rows = list(markets)
    for market in rows:
        if str(token_id) == str(getattr(market, "up_token", "") or ""):
            key = market.key()
            token_map = getattr(getattr(strategy, "state", None), "token_map", None)
            if isinstance(token_map, dict):
                token_map.setdefault(key, {"Up": market.up_token, "Down": market.down_token})
            return key, "Up"
        if str(token_id) == str(getattr(market, "down_token", "") or ""):
            key = market.key()
            token_map = getattr(getattr(strategy, "state", None), "token_map", None)
            if isinstance(token_map, dict):
                token_map.setdefault(key, {"Up": market.up_token, "Down": market.down_token})
            return key, "Down"
    return None


def _held_on_side(strategy, key: str, side: str):
    pos = getattr(getattr(strategy, "ledger", None), "positions", {}).get(key)
    if pos is None:
        return 0.0
    try:
        return float(pos.up if side == "Up" else pos.down)
    except (TypeError, ValueError):
        return 0.0


def _infer_open_order_kind(strategy, key: str, book_side: str, side: str) -> str:
    side_u = str(side or "").upper()
    if side_u == "SELL":
        return "unwind"
    pending = getattr(getattr(strategy, "state", None), "pending", {}).get(key)
    if pending is not None and getattr(pending, "other_side", None) == book_side:
        return "second_leg"
    pos = getattr(getattr(strategy, "ledger", None), "positions", {}).get(key)
    if pos is not None:
        held_up = getattr(pos, "up", 0) or 0
        held_down = getattr(pos, "down", 0) or 0
        if held_up > 0 and book_side == "Down":
            return "second_leg"
        if held_down > 0 and book_side == "Up":
            return "second_leg"
    return "first_leg"


def _entry_order_info(kind: str, key: str, book_side: str, shares, price) -> dict:
    other = "Down" if book_side == "Up" else "Up"
    if kind == "second_leg":
        return {
            "kind": "second_leg",
            "market_key": key,
            "other_side": book_side,
            "shares": str(shares),
            "price": str(price),
            "fee": "0",
        }
    if kind == "unwind":
        return {
            "kind": "unwind",
            "market_key": key,
            "filled_side": book_side,
            "shares": str(shares),
            "bid": str(price),
            "fee": "0",
            "fak": True,
        }
    return {
        "kind": "first_leg",
        "market_key": key,
        "filled_side": book_side,
        "other_side": other,
        "shares": str(shares),
        "price": str(price),
        "fee": "0",
    }


def adopt_open_entry_orders(orders, *, strategy, markets, tracker) -> list[dict]:
    """Register official in-flight orders into the tracking table / pending state.

    Returns a list of adoption records. BUY entry orders with an unmatched
    remainder are marked should_cancel=True so the caller can use the official
    cancel API if one is wired. Already-matched size that is missing from the
    shadow book is returned as fill deltas from the tracker.
    """
    from execution import OrderIntent, Side, open_order_as_dict

    adopted: list[dict] = []
    for raw in orders or []:
        data = open_order_as_dict(raw)
        if not data:
            continue
        oid = _order_id_from(data)
        if not oid:
            continue
        invalid = invalid_order_numeric_fields(data)
        if invalid:
            log.warning(
                "open-order snapshot row %s has invalid numeric field (%s); "
                "not applying its sizes, keeping tracking", oid, invalid,
            )
        existing = tracker.orders.get(oid)
        if invalid and existing is not None:
            # Already tracked: leave booked_size / observed amounts / terminal
            # untouched; the order stays in flight.
            adopted.append({
                "order_id": oid,
                "market_key": (existing.info or {}).get("market_key"),
                "kind": (existing.info or {}).get("kind") or getattr(existing.intent, "kind", ""),
                "intent": existing.intent,
                "info": existing.info,
                "size_matched": 0.0,
                "original_size": 0.0,
                "status": str(data.get("status") or "").lower(),
                "should_cancel": False,
                "deltas": [],
            })
            continue
        if existing is not None:
            deltas = tracker.apply_rest_order(data)
            adopted.append({
                "order_id": oid,
                "market_key": (existing.info or {}).get("market_key"),
                "kind": (existing.info or {}).get("kind") or getattr(existing.intent, "kind", ""),
                "intent": existing.intent,
                "info": existing.info,
                "size_matched": _float_field(data, ("size_matched", "sizeMatched", "matched_size", "filled_size"), 0.0) or 0.0,
                "original_size": _float_field(data, ("original_size", "originalSize", "size"), 0.0) or 0.0,
                "status": str(data.get("status") or "").lower(),
                "should_cancel": False,
                "deltas": deltas,
            })
            continue
        token_id = _open_order_token(data)
        mapped = _resolve_market_side(token_id, strategy, markets)
        if mapped is None:
            continue
        key, book_side = mapped
        side_raw = str(data.get("side") or "BUY").upper()
        try:
            side = Side(side_raw)
        except ValueError:
            continue
        original = _float_field(data, ("original_size", "originalSize", "size"), 0.0) or 0.0
        matched = _float_field(data, ("size_matched", "sizeMatched", "matched_size", "filled_size"), 0.0) or 0.0
        price = _float_field(data, ("price",), 0.0) or 0.0
        if not all(math.isfinite(v) and v >= 0 for v in (original, matched, price)):
            # e.g. original_size / price NaN or Inf: adopt for tracking only.
            invalid = invalid or "snapshot size/price non-finite or negative"
            original, matched, price = 0.0, 0.0, 0.0
        status = str(data.get("status") or data.get("order_status") or data.get("orderStatus") or "").lower()
        kind = _infer_open_order_kind(strategy, key, book_side, side_raw)
        remaining = original - matched if original > matched else 0.0
        live = status in {"", "live", "open", "delayed", "unmatched", "resting", "partial", "partially_filled"}
        should_cancel = side == Side.BUY and remaining > 1e-12 and live
        already = _held_on_side(strategy, key, book_side if kind != "second_leg" else book_side)
        booked_size = min(already, matched) if already > 0 and matched > 0 else 0.0
        intent = OrderIntent(
            token_id=token_id,
            side=side,
            price=float(price),
            size=float(original or matched),
            kind=kind,
            fak=False,
        )
        info = _entry_order_info(kind, key, book_side, original or matched, price)
        if invalid:
            # Register the open order so it is tracked / locks its market, but do
            # not derive booked size or fill deltas from invalid numbers.
            matched = 0.0
            booked_size = 0.0
            should_cancel = False
        tracker.register(oid, intent, info, booked_size=booked_size)
        if kind == "first_leg":
            note = getattr(strategy, "note_first_leg_submitted", None)
            if callable(note):
                note(key)
        deltas = [] if invalid else tracker.apply_rest_order(data)
        adopted.append({
            "order_id": oid,
            "market_key": key,
            "kind": kind,
            "intent": intent,
            "info": info,
            "size_matched": matched,
            "original_size": original,
            "status": status,
            "should_cancel": should_cancel,
            "deltas": deltas,
        })
    return adopted
