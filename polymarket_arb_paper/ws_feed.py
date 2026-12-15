"""Public, read-only CLOB market websocket.

Official endpoint: wss://ws-subscriptions-clob.polymarket.com/ws/market
Subscribe with asset IDs only. Send the text frame PING every 10 seconds.
This channel does not place orders.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable, Iterable
from typing import Any

log = logging.getLogger("arb.ws")

WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
PING_EVERY = 10.0
OPEN_TIMEOUT = 10.0
STALE_AFTER = 30.0
MAX_QUEUE = 1024
APP_QUEUE_MAX = 256


class MarketFeed:
    def __init__(self, on_message: Callable[[dict], Awaitable[None] | None]):
        self.on_message = on_message
        self.wanted: set[str] = set()
        self.subscribed: set[str] = set()
        self.connected = False
        self.connected_at: float | None = None
        self.last_message_at: float | None = None
        self.last_pong_at: float | None = None
        self.last_error: str | None = None
        self.backpressured = False
        # Sticky until the main loop observes and clears it. Reconnect must not
        # wipe this, or a reconnect that finishes before the loop runs would
        # hide the backlog and skip marking quotes stale.
        self.backpressure_pending = False
        self.dropped_messages = 0
        self._ws: Any = None
        self._lock = asyncio.Lock()
        self._ingress: asyncio.Queue | None = None

    def set_wanted(self, asset_ids: Iterable[str]) -> None:
        self.wanted = {str(a) for a in asset_ids if a}

    def _now(self) -> float:
        try:
            return asyncio.get_running_loop().time()
        except RuntimeError:
            return 0.0

    def is_healthy(self, now: float | None = None, stale_after: float = STALE_AFTER) -> bool:
        """True only if the socket is open and recently received a frame or is still in connect grace."""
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
        log.warning("closing stale websocket to force reconnect")
        try:
            await asyncio.wait_for(ws.close(), timeout=5)
        except Exception as e:  # noqa: BLE001
            log.warning("close stale websocket: %s", e)
            try:
                await ws.close()
            except Exception:  # noqa: BLE001
                pass

    async def run_forever(self, stop: asyncio.Event) -> None:
        delay = 1.0
        while not stop.is_set():
            try:
                await self._session(stop)
                delay = 1.0
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                self.connected = False
                self.last_error = str(e)
                log.warning("websocket session ended: %s", e)
            if stop.is_set():
                break
            # Back off after any disconnect, including a clean close, so a
            # immediately-closed socket cannot busy-loop.
            try:
                await asyncio.wait_for(stop.wait(), timeout=min(delay, 30.0))
            except asyncio.TimeoutError:
                pass
            delay = min(delay * 2, 30.0)

    async def _session(self, stop: asyncio.Event) -> None:
        import websockets

        log.info("connecting to %s", WS_URL)
        async with websockets.connect(
            WS_URL,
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
            self.subscribed = set()
            await self._sync_subscriptions()
            self._ingress = asyncio.Queue(maxsize=APP_QUEUE_MAX)
            # Current-session flag only. backpressure_pending stays set until
            # the main loop has marked quotes stale / forced reconnect.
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
                        log.warning('non-JSON ws frame: %s', raw[:200])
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
                                'market ws slow consumer: ingress full (%s); marking backpressured and closing',
                                APP_QUEUE_MAX,
                            )
                            try:
                                await asyncio.wait_for(ws.close(), timeout=5)
                            except Exception as e:  # noqa: BLE001
                                log.warning('slow-consumer close failed: %s', e)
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
                log.warning("websocket stale (no frame for %.1fs); closing", STALE_AFTER)
                try:
                    await asyncio.wait_for(ws.close(), timeout=5)
                except Exception as e:  # noqa: BLE001
                    log.warning("stale close failed: %s", e)
                return
            try:
                await ws.send("PING")
            except Exception as e:  # noqa: BLE001
                log.warning("PING failed: %s", e)
                return

    async def _sync_subscriptions(self) -> None:
        async with self._lock:
            ws = self._ws
            if ws is None:
                return
            wanted = set(self.wanted)
            to_add = wanted - self.subscribed
            to_drop = self.subscribed - wanted
            if to_add and not self.subscribed:
                await ws.send(
                    json.dumps(
                        {
                            "assets_ids": sorted(to_add),
                            "type": "market",
                            "initial_dump": True,
                            "level": 2,
                        }
                    )
                )
                self.subscribed |= to_add
                to_add = set()
            if to_add:
                await ws.send(json.dumps({"assets_ids": sorted(to_add), "operation": "subscribe"}))
                self.subscribed |= to_add
            if to_drop:
                await ws.send(json.dumps({"assets_ids": sorted(to_drop), "operation": "unsubscribe"}))
                self.subscribed -= to_drop

    async def resync(self) -> None:
        await self._sync_subscriptions()
