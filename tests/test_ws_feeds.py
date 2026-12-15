"""Unit tests for official market/user WebSocket wiring. No live network sockets."""
from __future__ import annotations

import asyncio
import json
import logging
import sys
import types
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from polymarket_arb_paper.fees import d
from polymarket_arb_paper.ws_feed import MarketFeed

from arb_strategy import ArbStrategy
from execution import OrderIntent, Side, extract_order_id, interpret_execution
from market_store import BookStore, rest_action
from user_ws import (
    USER_WS_URL,
    LiveFillTracker,
    UserFeed,
    build_user_feed,
    clob_user_ws_auth,
    should_start_user_feed,
)


class FakeWS:
    def __init__(self, frames=None, hold: asyncio.Event | None = None):
        self.sent: list = []
        self._frames = list(frames or [])
        self.closed = False
        self.hold = hold

    async def send(self, payload):
        self.sent.append(payload)

    async def close(self):
        self.closed = True
        if self.hold is not None:
            self.hold.set()

    def __aiter__(self):
        return self

    async def __anext__(self):
        if self._frames:
            return self._frames.pop(0)
        if self.hold is not None:
            await self.hold.wait()
        raise StopAsyncIteration


class FakeConnect:
    def __init__(self, ws: FakeWS):
        self.ws = ws
        self.kwargs = None
        self.calls = 0

    def __call__(self, *args, **kwargs):
        self.calls += 1
        self.kwargs = kwargs
        self.args = args
        return self

    async def __aenter__(self):
        return self.ws

    async def __aexit__(self, *exc):
        return False


def test_rest_action_polls_only_when_ws_is_down():
    # Healthy WS: no 2s poll, only 30s resync
    assert rest_action(True, 10.0, last_resync=9.0, last_poll=0.0, resync_sec=30, poll_sec=2) is None
    assert rest_action(True, 40.0, last_resync=9.0, last_poll=0.0, resync_sec=30, poll_sec=2) == "resync"
    # Down/stale WS: poll at POLL_INTERVAL
    assert rest_action(False, 1.5, last_resync=0.0, last_poll=0.0, resync_sec=30, poll_sec=2) is None
    assert rest_action(False, 2.0, last_resync=0.0, last_poll=0.0, resync_sec=30, poll_sec=2) == "poll"


def test_bookstore_applies_official_book_and_price_change():
    store = BookStore()
    ts = "1730000000000"
    touched = store.apply_ws_message(
        {
            "event_type": "book",
            "asset_id": "tok-up",
            "market": "0xabc",
            "bids": [{"price": "0.48", "size": "10"}],
            "asks": [{"price": "0.49", "size": "12"}],
            "hash": "h1",
            "timestamp": ts,
        }
    )
    assert touched == ["tok-up"]
    book = store.get("tok-up")
    assert book is not None
    assert book.source == "ws_book"
    assert book.hash == "h1"
    assert book.best_ask()[0] == d("0.49")
    assert book.exchange_ts_ms == int(ts)

    touched = store.apply_ws_message(
        {
            "event_type": "price_change",
            "timestamp": "1730000001000",
            "price_changes": [
                {"asset_id": "tok-up", "price": "0.49", "size": "0", "side": "SELL", "hash": "h2"},
                {"asset_id": "tok-up", "price": "0.50", "size": "8", "side": "SELL", "hash": "h2"},
            ],
        }
    )
    assert touched == ["tok-up", "tok-up"]
    book = store.get("tok-up")
    assert book.best_ask()[0] == d("0.50")
    assert book.hash == "h2"
    assert book.exchange_ts_ms == 1730000001000
    assert book.source == "ws_price_change"


def test_bookstore_accepts_payload_wrapper():
    store = BookStore()
    store.apply_ws_message(
        {
            "topic": "market",
            "type": "book",
            "payload": {
                "assetId": "tok-down",
                "conditionId": "0xdef",
                "bids": [{"price": "0.51", "size": "3"}],
                "asks": [{"price": "0.52", "size": "3"}],
                "hash": "hx",
                "timestamp": "100",
            },
        }
    )
    assert store.get("tok-down") is not None
    assert store.get("tok-down").best_bid()[0] == d("0.51")


def test_market_feed_sends_official_subscribe_and_delivers_book():
    frames = [
        json.dumps(
            {
                "event_type": "book",
                "asset_id": "t1",
                "bids": [],
                "asks": [],
                "hash": "h",
                "timestamp": "1",
            }
        )
    ]
    ws = FakeWS(frames)
    connect = FakeConnect(ws)
    received: list[dict] = []
    feed = MarketFeed(lambda msg: received.append(msg))
    feed.set_wanted(["t1", "t2"])

    async def _body():
        stop = asyncio.Event()
        fake_mod = types.ModuleType("websockets")
        fake_mod.connect = connect
        with patch.dict(sys.modules, {"websockets": fake_mod}):
            task = asyncio.create_task(feed.run_forever(stop))
            for _ in range(100):
                await asyncio.sleep(0.01)
                if received:
                    break
            stop.set()
            await asyncio.wait_for(task, timeout=2)

    asyncio.run(_body())
    assert connect.kwargs["ping_interval"] is None
    assert connect.args[0] == "wss://ws-subscriptions-clob.polymarket.com/ws/market"
    assert ws.sent, "expected a market subscribe frame"
    sub = json.loads(ws.sent[0])
    assert sub["type"] == "market"
    assert sorted(sub["assets_ids"]) == ["t1", "t2"]
    assert sub["initial_dump"] is True
    assert sub["level"] == 2
    assert received and received[0]["event_type"] == "book"


def test_market_feed_ping_and_reconnect_backoff(monkeypatch):
    monkeypatch.setattr("polymarket_arb_paper.ws_feed.PING_EVERY", 0.05)
    hold = asyncio.Event()
    ws = FakeWS(frames=[], hold=hold)
    connect = FakeConnect(ws)
    feed = MarketFeed(lambda _msg: None)
    feed.set_wanted(["t1"])

    async def _body():
        stop = asyncio.Event()
        fake_mod = types.ModuleType("websockets")
        fake_mod.connect = connect
        with patch.dict(sys.modules, {"websockets": fake_mod}):
            task = asyncio.create_task(feed.run_forever(stop))
            for _ in range(40):
                await asyncio.sleep(0.02)
                if any(s == "PING" for s in ws.sent):
                    break
            hold.set()
            stop.set()
            await asyncio.wait_for(task, timeout=2)

    asyncio.run(_body())
    assert "PING" in ws.sent
    # After the session ends, run_forever must wait (not busy-loop). One connect is enough here
    # because we set stop before the backoff wait finishes.
    assert connect.calls >= 1


def test_should_not_start_user_feed_in_dry_run():
    auth = {"apiKey": "k", "secret": "s", "passphrase": "p"}
    assert should_start_user_feed(True, auth) is False
    assert should_start_user_feed(False, auth) is True
    assert should_start_user_feed(False, None) is False
    assert should_start_user_feed(False, {"apiKey": "k"}) is False


def test_build_user_feed_skipped_in_dry_run_even_with_private_key(capsys):
    cfg = SimpleNamespace(dry_run=True, private_key="0xabc")
    executor = SimpleNamespace(user_ws_auth={"apiKey": "k", "secret": "s", "passphrase": "p"})
    feed = build_user_feed(cfg, executor, lambda _m: None)
    assert feed is None
    out = capsys.readouterr().out
    assert "DRY-RUN" in out
    assert "0xabc" not in out
    assert "apiKey" not in out


def test_clob_user_ws_auth_maps_sdk_and_official_names():
    official = clob_user_ws_auth({"apiKey": "K", "secret": "S", "passphrase": "P"})
    assert official == {"apiKey": "K", "secret": "S", "passphrase": "P"}
    sdk = clob_user_ws_auth(SimpleNamespace(api_key="K2", api_secret="S2", api_passphrase="P2"))
    assert sdk == {"apiKey": "K2", "secret": "S2", "passphrase": "P2"}
    assert clob_user_ws_auth({"apiKey": "K"}) is None


def test_user_feed_sends_official_subscribe_immediately(caplog):
    caplog.set_level(logging.INFO)
    hold = asyncio.Event()
    ws = FakeWS(frames=["PONG"], hold=hold)
    connect = FakeConnect(ws)
    received: list[dict] = []
    feed = UserFeed({"apiKey": "KEY-SECRET-TEST", "secret": "SUPER-SECRET", "passphrase": "PHRASE-SECRET"}, received.append)

    async def _body():
        stop = asyncio.Event()
        fake_mod = types.ModuleType("websockets")
        fake_mod.connect = connect
        with patch.dict(sys.modules, {"websockets": fake_mod}):
            task = asyncio.create_task(feed.run_forever(stop))
            for _ in range(50):
                await asyncio.sleep(0.01)
                if ws.sent:
                    break
            hold.set()
            stop.set()
            await asyncio.wait_for(task, timeout=2)

    asyncio.run(_body())
    assert connect.args[0] == USER_WS_URL
    assert connect.kwargs["ping_interval"] is None
    assert ws.sent, "subscription must be sent immediately"
    sub = json.loads(ws.sent[0])
    assert sub == {
        "auth": {"apiKey": "KEY-SECRET-TEST", "secret": "SUPER-SECRET", "passphrase": "PHRASE-SECRET"},
        "type": "user",
    }
    # Secrets must not appear in logs (payload is not logged).
    joined = "\n".join(r.getMessage() for r in caplog.records)
    assert "SUPER-SECRET" not in joined
    assert "PHRASE-SECRET" not in joined
    assert "KEY-SECRET-TEST" not in joined


def test_live_fill_tracker_uses_size_matched_and_ignores_success_and_trade_dupes():
    intent = OrderIntent(token_id="tok", side=Side.BUY, price=0.4, size=10, kind="first_leg")
    info = {"kind": "first_leg", "market_key": "eth-15m:1"}
    tracker = LiveFillTracker()
    tracker.register("ord-1", intent, info)

    # Bare success / trade settlement updates are not fills.
    assert tracker.apply_message({"success": True, "order_id": "ord-1"}) == []
    assert tracker.apply_message(
        {
            "event_type": "trade",
            "taker_order_id": "ord-1",
            "size": "10",
            "status": "MATCHED",
        }
    ) == []
    assert tracker.apply_message(
        {
            "event_type": "trade",
            "taker_order_id": "ord-1",
            "size": "10",
            "status": "CONFIRMED",
        }
    ) == []

    first = tracker.apply_message(
        {
            "event_type": "order",
            "id": "ord-1",
            "type": "UPDATE",
            "status": "LIVE",
            "original_size": "10",
            "size_matched": "4",
        }
    )
    assert len(first) == 1
    assert first[0].incremental_size == 4
    assert first[0].terminal is False
    assert first[0].rejected is False

    # Same cumulative value is not booked again.
    assert tracker.apply_message(
        {"event_type": "order", "id": "ord-1", "type": "UPDATE", "status": "LIVE", "size_matched": "4"}
    ) == []

    second = tracker.apply_message(
        {
            "event_type": "order",
            "id": "ord-1",
            "type": "UPDATE",
            "status": "MATCHED",
            "size_matched": "10",
        }
    )
    assert len(second) == 1
    assert second[0].incremental_size == 6
    assert second[0].cumulative_size == 10
    assert second[0].terminal is True
    assert tracker.orders["ord-1"].booked_size == 10


def test_live_fill_tracker_cancel_without_size_keeps_lock():
    """canceled/CANCELLATION without size_matched must NOT invent a zero reject."""
    intent = OrderIntent(token_id="tok", side=Side.BUY, price=0.4, size=10, kind="first_leg")
    info = {"kind": "first_leg", "market_key": "m1"}
    tracker = LiveFillTracker()
    tracker.register("ord-2", intent, info)
    deltas = tracker.apply_message(
        {"event_type": "order", "id": "ord-2", "type": "CANCELLATION", "status": "CANCELED"}
    )
    assert deltas == []
    assert tracker.orders["ord-2"].terminal is False
    assert "m1" in tracker.in_flight_market_keys()


def test_untracked_user_order_is_ignored():
    tracker = LiveFillTracker()
    assert tracker.apply_message(
        {"event_type": "order", "id": "unknown", "size_matched": "8", "status": "MATCHED"}
    ) == []


def test_extract_order_id_and_interpret_still_fail_closed():
    intent = OrderIntent(token_id="tok", side=Side.BUY, price=0.4, size=10)
    assert extract_order_id({"success": True, "orderID": "abc"}) == "abc"
    assert extract_order_id({"order": {"order_id": "xyz"}}) == "xyz"
    result = interpret_execution({"success": True, "orderID": "abc"}, intent)
    assert result.filled is False
    assert result.filled_size == 0


def test_first_leg_partial_fills_accumulate():
    cfg = SimpleNamespace(dry_run=False, starting_cash=100, size_fraction=0.05, entry_guard_sec=45, max_pending_legs=0)
    strat = ArbStrategy(cfg)
    intent = OrderIntent(token_id="down-token", side=Side.BUY, price=0.40, size=10, kind="first_leg")
    info = {
        "kind": "first_leg",
        "market_key": "eth-15m:1",
        "filled_side": "Down",
        "other_side": "Up",
        "shares": "10",
        "price": "0.40",
        "fee": "0.02",
    }
    strat.on_filled(info, intent, filled_size=4)
    strat.on_filled(info, intent, filled_size=6)
    pending = strat.state.pending["eth-15m:1"]
    assert pending.shares == d("10")
    assert pending.entry_price == d("0.40")
    # fees scale with each fill: 0.02 * 4/10 + 0.02 * 6/10 = 0.02
    assert pending.entry_fee == d("0.02")


def test_in_flight_blocks_only_open_tracked_orders():
    intent = OrderIntent(token_id="tok", side=Side.BUY, price=0.4, size=10, kind="first_leg")
    tracker = LiveFillTracker()
    tracker.register("ord-1", intent, {"market_key": "m1"})
    assert "m1" in tracker.in_flight_market_keys()
    # Cancel without size_matched keeps the lock (may have partial fills).
    tracker.apply_message(
        {"event_type": "order", "id": "ord-1", "type": "CANCELLATION", "status": "CANCELED"}
    )
    assert "m1" in tracker.in_flight_market_keys()
    # Explicit zero matched cancel releases in-flight.
    tracker.apply_message(
        {
            "event_type": "order", "id": "ord-1", "type": "CANCELLATION",
            "status": "CANCELED", "size_matched": "0",
        }
    )
    assert tracker.in_flight_market_keys() == set()
