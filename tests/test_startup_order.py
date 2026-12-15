"""Startup order: no evaluate until open-order snapshot and first reconcile."""
from __future__ import annotations

import asyncio
import threading
import time
from types import SimpleNamespace

from polymarket_arb_paper.books import Book
from polymarket_arb_paper.fees import d
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.timeutil import fmt, from_unix

from arb_strategy import PendingLeg
from state_io import uninstall_async_print


def _market(asset="eth", end_unix=None, tf="5m", **kwargs) -> Market:
    if end_unix is None:
        end_unix = int(time.time()) + 600
    vals = dict(
        tf=tf, asset=asset, slug=f"{asset}-updown-{tf}-test",
        title=f"{asset} Up or Down test", condition_id="0xabc",
        event_id="1", market_id="1", start_unix=1, end_unix=end_unix,
        start_shanghai=fmt(from_unix(1)), end_shanghai=fmt(from_unix(end_unix)),
        up_token=f"{asset}-up-token", down_token=f"{asset}-down-token",
        fees_enabled=True,
        fee_type="crypto_fees", fee_rate=d("0.01"), fee_exponent=d("1"),
        taker_only=True, rebate_rate=None, taker_base_fee=None,
        maker_base_fee=None, clob_base_fee=None, min_order_size=d("5"),
        tick_size=d("0.01"), accepting_orders=True, active=True, closed=False,
    )
    vals.update(kwargs)
    return Market(**vals)


def _book(asset, asks, bids, hash_="h1") -> Book:
    b = Book(asset_id=asset, hash=hash_, received_at=time.strftime("%Y-%m-%dT%H:%M:%S+08:00"))
    b.asks = {d(p): d(s) for p, s in asks}
    b.bids = {d(p): d(s) for p, s in bids}
    return b


def _make_runtime(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    import main as main_mod
    return main_mod.Runtime(run_root=tmp_path), main_mod


def _attach_live_hooks(rt, events, *, snapshot_probe=None):
    """Record orchestration and keep WebSockets off the network."""

    async def idle_ws(stop, label):
        events.append(label)
        await stop.wait()

    async def market_ws(stop):
        await idle_ws(stop, "market_ws_start")

    async def user_ws(stop):
        await idle_ws(stop, "user_ws_start")

    rt.feed.run_forever = market_ws
    rt.feed.connected = False
    rt.user_feed = SimpleNamespace(
        connected=False,
        is_healthy=lambda: False,
        force_reconnect=lambda: asyncio.sleep(0),
        run_forever=user_ws,
        set_on_reconnect=lambda cb: None,
    )

    async def refresh(_now_ts):
        events.append("refresh_markets")
        market = _market()
        rt.markets = {market.key(): market}
        rt.store.books = {
            market.up_token: _book(market.up_token, [("0.40", "10000")], [("0.39", "10000")], "u"),
            market.down_token: _book(market.down_token, [("0.45", "10000")], [("0.44", "10000")], "d"),
        }

    rt.refresh_markets = refresh
    rt.store.ingest_rest_token = lambda token: rt.store.books.get(token) or _book(
        token, [("0.50", "10")], [("0.49", "10")], "rest"
    )

    rt.executor.fetch_open_orders = lambda: []
    rt.executor.fetch_account_snapshot = lambda: ({}, 100.0, {})

    orig_resync = rt.resync_rest

    async def resync(*, evaluate=True):
        events.append(("resync_rest", evaluate, bool(rt._evaluate_ready)))
        await orig_resync(evaluate=evaluate)

    rt.resync_rest = resync

    orig_snap = rt._ensure_open_orders_snapshot

    async def snapshot(**kwargs):
        events.append("snapshot_start")
        if snapshot_probe is not None:
            await snapshot_probe()
        result = await orig_snap(**kwargs)
        events.append("snapshot_end")
        return result

    rt._ensure_open_orders_snapshot = snapshot

    orig_rec = rt._reconcile_exchange_now

    async def reconcile(now_ts=None):
        events.append("reconcile_start")
        await orig_rec(now_ts)
        events.append(("reconcile_end", bool(rt._evaluate_ready)))

    rt._reconcile_exchange_now = reconcile

    orig_eval = rt.evaluate

    async def evaluate():
        events.append("evaluate")
        # Do not run the real strategy in the orchestration tests.

    rt.evaluate = evaluate
    rt._real_evaluate = orig_eval
    return rt


def _first_index(events, pred):
    for i, item in enumerate(events):
        if pred(item):
            return i
    raise AssertionError(f"missing event in {events!r}")


def test_resync_rest_skips_evaluate_until_ready(tmp_path, monkeypatch):
    rt, _main = _make_runtime(tmp_path, monkeypatch)
    events = []
    try:
        market = _market()
        rt.markets = {market.key(): market}
        rt.store.ingest_rest_token = lambda token: _book(
            token, [("0.50", "10")], [("0.49", "10")], "rest"
        )
        orig = rt.evaluate

        async def track():
            events.append("evaluate")

        rt.evaluate = track

        async def body():
            assert rt._evaluate_ready is False
            await rt.resync_rest()
            await rt.resync_rest(evaluate=False)
            assert events == []
            rt._evaluate_ready = True
            await rt.resync_rest(evaluate=False)
            assert events == []
            await rt.resync_rest()
            await rt.resync_rest(evaluate=True)
            assert events == ["evaluate", "evaluate"]

        asyncio.run(body())
    finally:
        uninstall_async_print()
        rt.evaluate = orig


def test_request_eval_is_ignored_until_ready(tmp_path, monkeypatch):
    rt, _main = _make_runtime(tmp_path, monkeypatch)
    events = []
    try:
        async def track():
            events.append("evaluate")

        rt.evaluate = track

        async def body():
            await rt.request_eval("ws")
            await asyncio.sleep(0.1)
            assert events == []
            rt._evaluate_ready = True
            await rt.request_eval("ws")
            await asyncio.sleep(0.1)
            assert events == ["evaluate"]

        asyncio.run(body())
    finally:
        uninstall_async_print()


def test_run_startup_order_live_no_evaluate_before_snapshot_and_reconcile(tmp_path, monkeypatch):
    rt, main_mod = _make_runtime(tmp_path, monkeypatch)
    monkeypatch.setattr(main_mod.cfg, "dry_run", False)
    events = []

    async def probe():
        await rt.request_eval("mid-snapshot")
        await rt.resync_rest()

    _attach_live_hooks(rt, events, snapshot_probe=probe)
    try:
        async def body():
            task = asyncio.create_task(rt.run())
            try:
                await asyncio.wait_for(_wait_for(lambda: "evaluate" in events), 5)
            finally:
                rt.stop.set()
                await asyncio.wait_for(task, 5)

        asyncio.run(body())
        ev = events
        refresh_i = ev.index("refresh_markets")
        resync0 = _first_index(ev, lambda x: isinstance(x, tuple) and x[0] == "resync_rest")
        assert ev[resync0] == ("resync_rest", False, False)
        snap_i = ev.index("snapshot_start")
        rec_i = ev.index("reconcile_start")
        eval_i = ev.index("evaluate")
        market_i = ev.index("market_ws_start")
        user_i = ev.index("user_ws_start")
        assert refresh_i < resync0 < snap_i < rec_i, ev
        # WS tasks are scheduled after the first reconcile; the first
        # evaluate may run before those tasks get a turn on the loop.
        assert rec_i < eval_i, ev
        assert rec_i < market_i, ev
        assert rec_i < user_i, ev
        assert ev.index("snapshot_end") < rec_i
        # Mid-snapshot request_eval / resync_rest must not evaluate.
        mid_resync = [
            i for i, x in enumerate(ev)
            if isinstance(x, tuple) and x[0] == "resync_rest" and i > snap_i and i < ev.index("snapshot_end")
        ]
        assert mid_resync, ev
        assert ev[mid_resync[0]][1] is True
        assert ev[mid_resync[0]][2] is False
        assert eval_i > ev.index("snapshot_end")
        assert ("reconcile_end", True) in ev
        assert ev.index(("reconcile_end", True)) < eval_i
    finally:
        rt.stop.set()
        uninstall_async_print()


def test_run_startup_resync_does_not_complete_or_unwind_pending(tmp_path, monkeypatch):
    rt, main_mod = _make_runtime(tmp_path, monkeypatch)
    monkeypatch.setattr(main_mod.cfg, "dry_run", False)
    events = []
    complete_calls = []
    places = []
    _attach_live_hooks(rt, events)

    orig_complete = rt.strategy._complete_or_unwind

    def tracked_complete(*a, **k):
        complete_calls.append(events[:])
        return orig_complete(*a, **k)

    rt.strategy._complete_or_unwind = tracked_complete
    orig_place = rt.executor.place_limit_order

    def tracked_place(intent):
        places.append(events[:])
        return orig_place(intent)

    rt.executor.place_limit_order = tracked_place

    real_eval = rt._real_evaluate

    async def live_evaluate():
        events.append("evaluate")
        await real_eval()
        rt.stop.set()

    rt.evaluate = live_evaluate

    # A due pending leg that on_books would complete or unwind if evaluate ran.
    async def body():
        await rt.refresh_markets(int(time.time()))
        market = next(iter(rt.markets.values()))
        pending = PendingLeg(
            market_key=market.key(), filled_side="Up", other_side="Down",
            shares=d("6"), entry_price=d("0.40"), entry_fee=d("0.01"),
            opened_at=0.0, token_id=market.up_token,
        )
        rt.strategy.state.pending[pending.market_key] = pending
        rt.strategy.ledger.buy(pending.market_key, "Up", pending.shares, pending.entry_price, pending.entry_fee)

        task = asyncio.create_task(rt.run())
        try:
            await asyncio.wait_for(_wait_for(lambda: "evaluate" in events), 5)
        finally:
            rt.stop.set()
            await asyncio.wait_for(task, 5)

    try:
        asyncio.run(body())
        eval_i = events.index("evaluate")
        rec_i = events.index("reconcile_start")
        assert rec_i < eval_i
        early_complete = [c for c in complete_calls if "evaluate" not in c and _phase_before_reconcile(c)]
        early_places = [p for p in places if "evaluate" not in p and _phase_before_reconcile(p)]
        assert early_complete == []
        assert early_places == []
        # The recorded evaluate is the gated orchestration hook, not a real
        # complete-or-unwind. A pre-reconcile resync would have been the path
        # that could complete or unwind; it ran with evaluate=False / not ready.
        assert events[0:3][0] == "refresh_markets" or "refresh_markets" in events
        first_resync = _first_index(events, lambda x: isinstance(x, tuple) and x[0] == "resync_rest")
        assert events[first_resync] == ("resync_rest", False, False)
    finally:
        rt.stop.set()
        uninstall_async_print()


def _phase_before_reconcile(snapshot):
    return "reconcile_start" not in snapshot and ("reconcile_end", True) not in snapshot


def test_run_holds_evaluate_until_first_reconcile_succeeds_or_fails_closed(tmp_path, monkeypatch):
    rt, main_mod = _make_runtime(tmp_path, monkeypatch)
    monkeypatch.setattr(main_mod.cfg, "dry_run", False)
    events = []
    _attach_live_hooks(rt, events)
    calls = {"n": 0}

    def flaky_snapshot():
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("temporary snapshot error")
        return {}, 100.0, {}

    rt.executor.fetch_account_snapshot = flaky_snapshot
    try:
        async def body():
            task = asyncio.create_task(rt.run())
            try:
                await asyncio.wait_for(_wait_for(lambda: "evaluate" in events), 5)
            finally:
                rt.stop.set()
                await asyncio.wait_for(task, 5)

        asyncio.run(body())
        eval_i = events.index("evaluate")
        # First reconcile attempt must have happened, and evaluate only after
        # a later attempt marked ready.
        rec_starts = [i for i, x in enumerate(events) if x == "reconcile_start"]
        ready_ends = [i for i, x in enumerate(events) if x == ("reconcile_end", True)]
        assert len(rec_starts) >= 2, events
        assert ready_ends, events
        assert rec_starts[0] < ready_ends[0] < eval_i
        assert calls["n"] >= 2
        assert "market_ws_start" in events
        assert events.index("market_ws_start") < eval_i
        # The first reconcile ended not-ready (exception is swallowed).
        first_end = _first_index(events, lambda x: isinstance(x, tuple) and x[0] == "reconcile_end")
        assert events[first_end] == ("reconcile_end", False)
        assert first_end < eval_i
    finally:
        rt.stop.set()
        uninstall_async_print()


def test_run_allows_evaluate_after_sizes_none_fail_closed(tmp_path, monkeypatch):
    rt, main_mod = _make_runtime(tmp_path, monkeypatch)
    monkeypatch.setattr(main_mod.cfg, "dry_run", False)
    events = []
    _attach_live_hooks(rt, events)
    rt.executor.fetch_account_snapshot = lambda: (None, None, {})
    try:
        async def body():
            task = asyncio.create_task(rt.run())
            try:
                await asyncio.wait_for(_wait_for(lambda: "evaluate" in events), 5)
            finally:
                rt.stop.set()
                await asyncio.wait_for(task, 5)

        asyncio.run(body())
        assert ("reconcile_end", True) in events
        assert events.index("reconcile_start") < events.index("evaluate")
        assert rt.strategy.trading_fail_closed() is True
    finally:
        rt.stop.set()
        uninstall_async_print()


async def _wait_for(pred, interval=0.02):
    while not pred():
        await asyncio.sleep(interval)


def _instant_complete_open_orders(monkeypatch, main_mod):
    """Avoid the production 1s retry sleep in orchestration tests."""
    orig = main_mod.fetch_complete_open_orders

    def quick(fetcher, *, attempts=3, sleep_sec=1.0):
        return orig(fetcher, attempts=1, sleep_sec=0)

    monkeypatch.setattr(main_mod, "fetch_complete_open_orders", quick)


def test_failed_snapshot_keeps_evaluate_blocked_after_reconcile(tmp_path, monkeypatch):
    rt, main_mod = _make_runtime(tmp_path, monkeypatch)
    monkeypatch.setattr(main_mod.cfg, "dry_run", False)
    monkeypatch.setattr(main_mod.cfg, "poll_interval", 60)
    _instant_complete_open_orders(monkeypatch, main_mod)
    events = []
    _attach_live_hooks(rt, events)
    rt.executor.fetch_open_orders = None
    try:
        async def body():
            task = asyncio.create_task(rt.run())
            try:
                await asyncio.wait_for(
                    _wait_for(lambda: ("reconcile_end", False) in events), 5,
                )
                await asyncio.sleep(0.3)
            finally:
                rt.stop.set()
                await asyncio.wait_for(task, 5)

        asyncio.run(body())
        assert "evaluate" not in events, events
        assert rt._evaluate_ready is False
        assert rt._open_orders_snapshot_ok is False
        assert rt._reconcile_finished is True
        assert rt.strategy.trading_fail_closed() is True
        assert rt.strategy._block_new_second_legs is True
        assert main_mod.OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK in rt.strategy._block_new_second_legs_reasons
        assert ("reconcile_end", True) not in events
    finally:
        rt.stop.set()
        uninstall_async_print()


def test_failed_snapshot_blocks_new_second_leg(tmp_path, monkeypatch):
    rt, main_mod = _make_runtime(tmp_path, monkeypatch)
    monkeypatch.setattr(main_mod.cfg, "dry_run", False)
    _instant_complete_open_orders(monkeypatch, main_mod)
    events = []
    _attach_live_hooks(rt, events)
    rt.executor.fetch_open_orders = lambda: None
    places = []
    orig_place = rt.executor.place_limit_order

    def tracked_place(intent):
        places.append(getattr(intent, "kind", None) or intent)
        return orig_place(intent)

    rt.executor.place_limit_order = tracked_place
    try:
        async def body():
            await rt.refresh_markets(int(time.time()))
            market = next(iter(rt.markets.values()))
            pending = PendingLeg(
                market_key=market.key(), filled_side="Up", other_side="Down",
                shares=d("6"), entry_price=d("0.40"), entry_fee=d("0.01"),
                opened_at=0.0, token_id=market.up_token,
            )
            rt.strategy.state.pending[pending.market_key] = pending
            rt.strategy.ledger.buy(
                pending.market_key, "Up", pending.shares, pending.entry_price, pending.entry_fee,
            )
            ok = await rt._ensure_open_orders_snapshot(cancel_leftover=True, context="启动")
            assert ok is False
            await rt._reconcile_exchange_now()
            assert rt._evaluate_ready is False
            assert rt.strategy._block_new_second_legs is True
            assert rt.strategy._second_leg_blocked(pending) is True
            up = rt.store.books[market.up_token]
            down = rt.store.books[market.down_token]
            intents = rt.strategy._complete_or_unwind(
                market, up, down, pending, now_ts=int(time.time()),
            )
            assert all(info.get("kind") != "second_leg" for _, info in intents)
            # Even if evaluate were forced on, the second-leg block must hold.
            rt._evaluate_ready = True
            await rt._real_evaluate()
            assert all(kind != "second_leg" for kind in places)

        asyncio.run(body())
    finally:
        uninstall_async_print()


def test_later_successful_snapshot_allows_evaluate(tmp_path, monkeypatch):
    rt, main_mod = _make_runtime(tmp_path, monkeypatch)
    monkeypatch.setattr(main_mod.cfg, "dry_run", False)
    monkeypatch.setattr(main_mod.cfg, "poll_interval", 0.05)
    _instant_complete_open_orders(monkeypatch, main_mod)
    events = []
    _attach_live_hooks(rt, events)
    calls = {"n": 0}

    def flaky_open_orders():
        calls["n"] += 1
        if calls["n"] == 1:
            return None
        return []

    rt.executor.fetch_open_orders = flaky_open_orders
    try:
        async def body():
            task = asyncio.create_task(rt.run())
            try:
                await asyncio.wait_for(_wait_for(lambda: "evaluate" in events), 5)
            finally:
                rt.stop.set()
                await asyncio.wait_for(task, 5)

        asyncio.run(body())
        eval_i = events.index("evaluate")
        snap_ends = [i for i, x in enumerate(events) if x == "snapshot_end"]
        assert len(snap_ends) >= 2, events
        ready_ends = [i for i, x in enumerate(events) if x == ("reconcile_end", True)]
        assert ready_ends, events
        # First snapshot failed; reconcile may have finished, but evaluate
        # only after a later successful snapshot armed ready.
        first_rec = _first_index(events, lambda x: isinstance(x, tuple) and x[0] == "reconcile_end")
        assert events[first_rec] == ("reconcile_end", False)
        assert first_rec < eval_i
        assert ready_ends[0] < eval_i
        assert rt._open_orders_snapshot_ok is True
        assert rt._evaluate_ready is True
        assert calls["n"] >= 2
        assert rt.strategy._block_new_second_legs is False
        assert main_mod.OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK not in rt.strategy._block_new_second_legs_reasons
        assert rt.strategy.trading_fail_closed() is False
        assert main_mod.OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK not in rt.strategy._fail_closed_reasons
    finally:
        rt.stop.set()
        uninstall_async_print()


def test_successful_snapshot_does_not_lift_unrelated_second_leg_block(tmp_path, monkeypatch):
    rt, main_mod = _make_runtime(tmp_path, monkeypatch)
    monkeypatch.setattr(main_mod.cfg, "dry_run", False)
    monkeypatch.setattr(main_mod.cfg, "poll_interval", 0.05)
    _instant_complete_open_orders(monkeypatch, main_mod)
    events = []
    _attach_live_hooks(rt, events)
    rt.strategy.block_new_second_legs("交易所现有未入账活仓无法安全归属到已知市场")
    calls = {"n": 0}

    def flaky_open_orders():
        calls["n"] += 1
        if calls["n"] == 1:
            return None
        return []

    rt.executor.fetch_open_orders = flaky_open_orders
    try:
        async def body():
            task = asyncio.create_task(rt.run())
            try:
                await asyncio.wait_for(_wait_for(lambda: "evaluate" in events), 5)
            finally:
                rt.stop.set()
                await asyncio.wait_for(task, 5)

        asyncio.run(body())
        assert rt._evaluate_ready is True
        assert rt._open_orders_snapshot_ok is True
        assert rt.strategy._block_new_second_legs is True
        assert "交易所现有未入账活仓无法安全归属到已知市场" in rt.strategy._block_new_second_legs_reasons
        assert main_mod.OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK not in rt.strategy._block_new_second_legs_reasons
    finally:
        rt.stop.set()
        uninstall_async_print()


def _leftover_buy(market, order_id="ord-leftover"):
    return {
        "id": order_id,
        "asset_id": market.up_token,
        "side": "BUY",
        "price": "0.10",
        "original_size": "10",
        "size_matched": "4",
        "status": "LIVE",
    }


def test_first_connect_cancels_leftovers_before_first_successful_snapshot(tmp_path, monkeypatch):
    """First-connect must not adopt leftover BUY remainders in a way that blocks a later cancel."""
    rt, main_mod = _make_runtime(tmp_path, monkeypatch)
    monkeypatch.setattr(main_mod.cfg, "dry_run", False)
    _instant_complete_open_orders(monkeypatch, main_mod)
    market = _market()
    rt.markets = {market.key(): market}
    leftover = [_leftover_buy(market)]
    canceled = []
    seen = []
    rt.executor.fetch_open_orders = lambda: leftover
    rt.executor.cancel_order = lambda oid: canceled.append(str(oid)) or {"ok": True}

    orig = rt._ensure_open_orders_snapshot

    async def track(*, cancel_leftover, context):
        seen.append((cancel_leftover, context, bool(rt._open_orders_snapshot_ever_ok)))
        return await orig(cancel_leftover=cancel_leftover, context=context)

    rt._ensure_open_orders_snapshot = track

    async def noop_eval():
        return

    rt.evaluate = noop_eval
    try:
        async def body():
            assert rt._open_orders_snapshot_ever_ok is False
            await rt._on_user_reconnect()
            assert seen == [(True, "启动", False)]
            assert canceled == ["ord-leftover"]
            assert "ord-leftover" in rt.fills.orders
            # 0701 fix: cancel ack carries no final size; without an official
            # post-cancel detail the order stays tracked (non-terminal, locked).
            assert rt.fills.orders["ord-leftover"].terminal is False
            assert rt._open_orders_snapshot_ok is True
            assert rt._open_orders_snapshot_ever_ok is True
            # A later cancel=True retry must not be blocked by a first-connect
            # adopt: the remainder was already canceled as startup recovery.
            canceled.clear()
            ok = await rt._ensure_open_orders_snapshot(cancel_leftover=True, context="周期")
            assert ok is True
            assert canceled == []
            # After the first successful snapshot, reconnects keep leftovers in place.
            seen.clear()
            await rt._on_user_reconnect()
            assert seen == [(False, "重连", True)]

        asyncio.run(body())
    finally:
        uninstall_async_print()


def test_later_cancel_retry_cancels_unadopted_leftovers_after_failed_snapshot(tmp_path, monkeypatch):
    rt, main_mod = _make_runtime(tmp_path, monkeypatch)
    monkeypatch.setattr(main_mod.cfg, "dry_run", False)
    _instant_complete_open_orders(monkeypatch, main_mod)
    market = _market()
    rt.markets = {market.key(): market}
    leftover = [_leftover_buy(market)]
    canceled = []
    calls = {"n": 0}

    def flaky_open_orders():
        calls["n"] += 1
        if calls["n"] == 1:
            return None
        return leftover

    rt.executor.fetch_open_orders = flaky_open_orders
    rt.executor.cancel_order = lambda oid: canceled.append(str(oid)) or {"ok": True}

    async def noop_eval():
        return

    rt.evaluate = noop_eval
    try:
        async def body():
            ok = await rt._ensure_open_orders_snapshot(cancel_leftover=False, context="重连")
            assert ok is False
            assert canceled == []
            assert "ord-leftover" not in rt.fills.orders
            assert rt._open_orders_snapshot_ever_ok is False
            ok = await rt._ensure_open_orders_snapshot(cancel_leftover=True, context="周期")
            assert ok is True
            assert canceled == ["ord-leftover"]
            assert "ord-leftover" in rt.fills.orders
            # 0701 fix: cancel ack carries no final size; without an official
            # post-cancel detail the order stays tracked (non-terminal, locked).
            assert rt.fills.orders["ord-leftover"].terminal is False
            assert rt._open_orders_snapshot_ok is True

        asyncio.run(body())
    finally:
        uninstall_async_print()


def test_open_orders_snapshots_are_serialized_and_first_connect_cancels(tmp_path, monkeypatch):
    rt, main_mod = _make_runtime(tmp_path, monkeypatch)
    monkeypatch.setattr(main_mod.cfg, "dry_run", False)
    _instant_complete_open_orders(monkeypatch, main_mod)
    market = _market()
    rt.markets = {market.key(): market}
    leftover = [_leftover_buy(market)]
    canceled = []
    started = threading.Event()
    release = threading.Event()
    state = {"active": 0, "max_active": 0}
    tlock = threading.Lock()

    def fetch_open_orders():
        with tlock:
            state["active"] += 1
            state["max_active"] = max(state["max_active"], state["active"])
        started.set()
        assert release.wait(timeout=3), "snapshot fetch was not released"
        with tlock:
            state["active"] -= 1
        return leftover

    rt.executor.fetch_open_orders = fetch_open_orders
    rt.executor.cancel_order = lambda oid: canceled.append(str(oid)) or {"ok": True}

    async def noop_eval():
        return

    rt.evaluate = noop_eval
    try:
        async def body():
            first = asyncio.create_task(rt._on_user_reconnect())
            await asyncio.to_thread(started.wait, 3)
            assert started.is_set()
            retry = asyncio.create_task(
                rt._ensure_open_orders_snapshot(cancel_leftover=True, context="周期"),
            )
            await asyncio.sleep(0.1)
            assert state["max_active"] == 1
            assert not retry.done()
            release.set()
            results = await asyncio.gather(first, retry)
            assert results[1] is True
            assert state["max_active"] == 1
            assert canceled == ["ord-leftover"]
            assert rt._open_orders_snapshot_ok is True

        asyncio.run(body())
    finally:
        release.set()
        uninstall_async_print()


def test_stale_snapshot_failure_does_not_stomp_newer_success(tmp_path, monkeypatch):
    rt, main_mod = _make_runtime(tmp_path, monkeypatch)
    monkeypatch.setattr(main_mod.cfg, "dry_run", False)
    try:
        rt._mark_open_orders_snapshot_ok(seq=2)
        assert rt._open_orders_snapshot_ok is True
        assert rt._open_orders_snapshot_ever_ok is True
        assert rt.strategy.trading_fail_closed() is False
        assert rt.strategy._block_new_second_legs is False
        rt._mark_open_orders_snapshot_failed("过期的失败结果", seq=1)
        assert rt._open_orders_snapshot_ok is True
        assert rt._open_orders_snapshot_ever_ok is True
        assert rt._evaluate_ready is False
        assert rt.strategy.trading_fail_closed() is False
        assert rt.strategy._block_new_second_legs is False
        assert main_mod.OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK not in rt.strategy._block_new_second_legs_reasons
        # A genuine later failure still applies and latches fail_closed.
        rt._mark_open_orders_snapshot_failed("后来的完整快照失败", seq=3)
        assert rt._open_orders_snapshot_ok is False
        assert rt._evaluate_ready is False
        assert rt.strategy.trading_fail_closed() is True
        assert rt.strategy._block_new_second_legs is True
        assert main_mod.OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK in rt.strategy._block_new_second_legs_reasons
        # The first-success flag stays set so later reconnects do not cancel as startup recovery.
        assert rt._open_orders_snapshot_ever_ok is True
    finally:
        uninstall_async_print()


def _viable_entry_books(market, hash_="entry"):
    up = _book(market.up_token, [("0.40", "10000")], [("0.39", "10000")], hash_ + "-u")
    down = _book(market.down_token, [("0.45", "10000")], [("0.44", "10000")], hash_ + "-d")
    return up, down


def _first_leg_intents(rt, market, now_ts=10_000):
    """Exercise the first-leg gate on a seeded, otherwise-tradable book."""
    rt.strategy.cfg.size_fraction = 1.0
    market = market if market.end_unix > now_ts + 600 else _market(
        asset=market.asset, end_unix=now_ts + 600, tf=market.tf,
        up_token=market.up_token, down_token=market.down_token,
        slug=market.slug,
    )
    up, down = _viable_entry_books(market)
    rt.strategy.seed_book_history(market, up, down, now_ts)
    return rt.strategy.on_books(market, up, down, now_ts=now_ts), market


def _has_first_leg(intents) -> bool:
    return any((info or {}).get("kind") == "first_leg" for _, info in intents)


def test_failed_snapshot_fail_closes_new_first_leg(tmp_path, monkeypatch):
    rt, main_mod = _make_runtime(tmp_path, monkeypatch)
    monkeypatch.setattr(main_mod.cfg, "dry_run", False)
    _instant_complete_open_orders(monkeypatch, main_mod)
    events = []
    _attach_live_hooks(rt, events)
    rt.executor.fetch_open_orders = lambda: None
    try:
        async def body():
            await rt.refresh_markets(int(time.time()))
            market = next(iter(rt.markets.values()))
            ok = await rt._ensure_open_orders_snapshot(cancel_leftover=True, context="启动")
            assert ok is False
            await rt._reconcile_exchange_now()
            assert rt._evaluate_ready is False
            assert rt.strategy.trading_fail_closed() is True
            assert main_mod.OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK in rt.strategy._fail_closed_reasons
            intents, _market_used = _first_leg_intents(rt, market)
            assert intents == []
            assert _has_first_leg(intents) is False

        asyncio.run(body())
    finally:
        uninstall_async_print()


def test_later_successful_snapshot_and_reconcile_clears_snapshot_fail_closed_and_allows_first_leg(tmp_path, monkeypatch):
    rt, main_mod = _make_runtime(tmp_path, monkeypatch)
    monkeypatch.setattr(main_mod.cfg, "dry_run", False)
    _instant_complete_open_orders(monkeypatch, main_mod)
    events = []
    _attach_live_hooks(rt, events)
    rt.executor.fetch_open_orders = lambda: None
    snap_reason = main_mod.OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK
    try:
        async def body():
            await rt.refresh_markets(int(time.time()))
            market = next(iter(rt.markets.values()))
            ok = await rt._ensure_open_orders_snapshot(cancel_leftover=True, context="启动")
            assert ok is False
            blocked, market = _first_leg_intents(rt, market)
            assert blocked == []

            # Reconcile alone must not lift the snapshot-unavailable halt.
            await rt._reconcile_exchange_now()
            assert rt._reconcile_finished is True
            assert rt._evaluate_ready is False
            assert rt.strategy.trading_fail_closed() is True
            assert snap_reason in rt.strategy._fail_closed_reasons
            assert _first_leg_intents(rt, market)[0] == []

            # A later successful snapshot, before arming, is not enough by itself
            # if we skip the arm/clear helper; the helper requires both.
            rt.executor.fetch_open_orders = lambda: []
            ok = await rt._ensure_open_orders_snapshot(cancel_leftover=True, context="周期")
            assert ok is True
            # _mark_open_orders_snapshot_ok may already clear because reconcile
            # finished; either way, arming must leave first legs allowed.
            armed = rt._maybe_arm_evaluate()
            assert rt._evaluate_ready is True
            assert rt.strategy.trading_fail_closed() is False
            assert snap_reason not in rt.strategy._fail_closed_reasons
            intents, _ = _first_leg_intents(rt, market)
            assert _has_first_leg(intents) is True
            assert armed is True or rt._evaluate_ready is True

        asyncio.run(body())
    finally:
        uninstall_async_print()


def test_successful_snapshot_before_reconcile_does_not_clear_snapshot_fail_closed(tmp_path, monkeypatch):
    rt, main_mod = _make_runtime(tmp_path, monkeypatch)
    monkeypatch.setattr(main_mod.cfg, "dry_run", False)
    _instant_complete_open_orders(monkeypatch, main_mod)
    events = []
    _attach_live_hooks(rt, events)
    rt.executor.fetch_open_orders = lambda: None
    snap_reason = main_mod.OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK
    try:
        async def body():
            await rt.refresh_markets(int(time.time()))
            market = next(iter(rt.markets.values()))
            ok = await rt._ensure_open_orders_snapshot(cancel_leftover=True, context="启动")
            assert ok is False
            rt.executor.fetch_open_orders = lambda: []
            ok = await rt._ensure_open_orders_snapshot(cancel_leftover=True, context="周期")
            assert ok is True
            assert rt._open_orders_snapshot_ok is True
            assert rt._reconcile_finished is False
            assert rt._maybe_arm_evaluate() is False
            assert rt.strategy.trading_fail_closed() is True
            assert snap_reason in rt.strategy._fail_closed_reasons
            assert _first_leg_intents(rt, market)[0] == []

            await rt._reconcile_exchange_now()
            assert rt._evaluate_ready is True
            assert rt.strategy.trading_fail_closed() is False
            assert snap_reason not in rt.strategy._fail_closed_reasons
            intents, _ = _first_leg_intents(rt, market)
            assert _has_first_leg(intents) is True

        asyncio.run(body())
    finally:
        uninstall_async_print()


def test_successful_snapshot_does_not_lift_unrelated_fail_closed(tmp_path, monkeypatch):
    rt, main_mod = _make_runtime(tmp_path, monkeypatch)
    monkeypatch.setattr(main_mod.cfg, "dry_run", False)
    monkeypatch.setattr(main_mod.cfg, "poll_interval", 0.05)
    _instant_complete_open_orders(monkeypatch, main_mod)
    events = []
    _attach_live_hooks(rt, events)
    other = "交易所现有未入账库存 eth 15m Up 10 份，没有可靠官方成本，不补进份额、不虚构成本"
    rt.strategy.fail_closed(other)
    calls = {"n": 0}

    def flaky_open_orders():
        calls["n"] += 1
        if calls["n"] == 1:
            return None
        return []

    rt.executor.fetch_open_orders = flaky_open_orders
    snap_reason = main_mod.OPEN_ORDERS_SNAPSHOT_SECOND_LEG_BLOCK
    try:
        async def body():
            task = asyncio.create_task(rt.run())
            try:
                await asyncio.wait_for(_wait_for(lambda: "evaluate" in events), 5)
            finally:
                rt.stop.set()
                await asyncio.wait_for(task, 5)

        asyncio.run(body())
        assert rt._evaluate_ready is True
        assert rt._open_orders_snapshot_ok is True
        assert rt.strategy.trading_fail_closed() is True
        assert other in rt.strategy._fail_closed_reasons
        assert snap_reason not in rt.strategy._fail_closed_reasons
        market = next(iter(rt.markets.values()))
        intents, _ = _first_leg_intents(rt, market)
        assert intents == []
        # Clearing the leftover unrelated reason is out of scope; only the
        # snapshot-unavailable reason may be auto-cleared.
    finally:
        rt.stop.set()
        uninstall_async_print()
