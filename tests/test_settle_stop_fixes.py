"""Settlement must not raise StopIteration when a held market leaves
self.markets during the loop, and request_eval/evaluate must do nothing
once the stop flag (e.g. consecutive-error breaker) is set.
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from polymarket_arb_paper.fees import d
from polymarket_arb_paper.ledger import Position
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.timeutil import fmt, from_unix

import main as main_mod
from main import Runtime


def _market(asset, start, end, prices=None) -> Market:
    return Market(
        tf="5m", asset=asset, slug=f"{asset}-updown-5m-{start}",
        title=f"{asset} Up or Down", condition_id="0xabc",
        event_id="1", market_id="1", start_unix=start, end_unix=end,
        start_shanghai=fmt(from_unix(start)), end_shanghai=fmt(from_unix(end)),
        up_token=f"{asset}-{start}-up", down_token=f"{asset}-{start}-down",
        fees_enabled=True, fee_type="crypto_fees", fee_rate=d("0.01"),
        fee_exponent=d("1"), taker_only=True, rebate_rate=None,
        taker_base_fee=None, maker_base_fee=None, clob_base_fee=None,
        min_order_size=d("5"), tick_size=d("0.01"), accepting_orders=True,
        active=True, closed=False, outcome_prices=prices,
    )


class _Strategy:
    def __init__(self):
        self.ledger = SimpleNamespace(positions={})
        self.settled = []

    def settle_market(self, market):
        self.settled.append(market.key())
        # Clear inventory so Runtime can mark settled (cleared-only rule).
        self.ledger.positions.pop(market.key(), None)
        return [{"settled": market.key()}]


def _settle_runtime(markets):
    rt = Runtime.__new__(Runtime)
    rt.strategy = _Strategy()
    rt.markets = dict(markets)
    rt.settled_keys = set()
    rt.risk = SimpleNamespace(reconcile=lambda *_a, **_k: None)
    rt.fills = SimpleNamespace(in_flight_market_keys=lambda: set())
    rt._unconfirmed_market_keys = lambda: set()
    rt._submitting_set = lambda: set()
    rt.store = SimpleNamespace(get=lambda _t: None)
    rt._offload_blocking = False
    return rt


def _hold(rt, key, down="6"):
    rt.strategy.ledger.positions[key] = Position(
        up=d("0"), down=d(down), up_cost=d("0"), down_cost=d("1.27"),
    )


NOW = 2_000_000


def test_settlement_uses_snapshot_when_held_market_disappears(monkeypatch):
    first = _market("eth", 1_000_000, 1_000_300, prices=None)   # needs refresh
    held = _market("bnb", 1_000_000, 1_000_300, prices=["1", "0"])
    rt = _settle_runtime({first.slug: first, held.slug: held})
    _hold(rt, first.key())
    _hold(rt, held.key())
    calls = []

    def fake_refresh(key):
        calls.append(key)
        # Simulate a market refresh replacing self.markets while the
        # settlement loop is awaiting the resolution refresh.
        rt.markets = {}
        if key == first.key():
            return _market("eth", 1_000_000, 1_000_300, prices=["0", "1"])
        raise RuntimeError(f"unexpected refresh for {key}")

    monkeypatch.setattr(main_mod, "refresh_resolution_for_key", fake_refresh)

    asyncio.run(rt._evaluate_markets_and_settlement(NOW))

    assert calls == [first.key()], "held market in snapshot must not be re-fetched"
    assert held.key() in rt.strategy.settled
    assert held.key() in rt.settled_keys
    assert rt.markets == {}


def test_settlement_held_market_absent_from_snapshot_refreshes_by_key(monkeypatch):
    held = _market("bnb", 1_000_000, 1_000_300, prices=["1", "0"])
    rt = _settle_runtime({})
    _hold(rt, held.key())
    calls = []

    def fake_refresh(key):
        calls.append(key)
        return held

    monkeypatch.setattr(main_mod, "refresh_resolution_for_key", fake_refresh)
    asyncio.run(rt._evaluate_markets_and_settlement(NOW))
    assert calls == [held.key()]
    assert held.key() in rt.settled_keys


def test_settlement_refresh_failure_skips_without_raising(monkeypatch):
    rt = _settle_runtime({})
    _hold(rt, "bnb-5m:1000000")

    def failing_refresh(key):
        raise RuntimeError("network down")

    monkeypatch.setattr(main_mod, "refresh_resolution_for_key", failing_refresh)
    asyncio.run(rt._evaluate_markets_and_settlement(NOW))
    assert rt.settled_keys == set()
    assert rt.strategy.settled == []


def _eval_runtime():
    rt = Runtime.__new__(Runtime)
    rt.stop = asyncio.Event()
    rt._pending_trigger = "init"
    rt._evaluate_ready = True
    rt._eval_scheduled = False
    rt._eval_lock = asyncio.Lock()
    rt._offload_blocking = False
    rt.consecutive_errors = 0
    rt.strategy = SimpleNamespace(
        state=SimpleNamespace(last_hash={}),
        important_state=lambda: {},
    )
    flushes = []

    async def flush(force=False):
        flushes.append(force)

    rt.persister = SimpleNamespace(flush=flush, mark_critical=lambda: None, mark_idle=lambda: None)
    rt.flushes = flushes
    rt.locked_calls = []

    async def locked():
        rt.locked_calls.append(1)

    rt._evaluate_locked = locked
    return rt


def test_request_eval_does_nothing_after_stop():
    rt = _eval_runtime()

    async def body():
        rt.stop.set()
        await rt.request_eval("ws")
        await asyncio.sleep(main_mod.EVAL_DEBOUNCE_SEC * 4)
        pending = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
        return pending

    pending = asyncio.run(body())
    assert rt._pending_trigger == "init"
    assert rt._eval_scheduled is False
    assert rt.locked_calls == []
    assert pending == []


def test_request_eval_scheduled_before_stop_does_not_evaluate_after_stop():
    rt = _eval_runtime()

    async def body():
        await rt.request_eval("ws")
        rt.stop.set()
        await asyncio.sleep(main_mod.EVAL_DEBOUNCE_SEC * 4)

    asyncio.run(body())
    assert rt.locked_calls == []
    assert rt.flushes == []


def test_evaluate_does_nothing_after_stop():
    rt = _eval_runtime()

    async def body():
        rt.stop.set()
        await rt.evaluate()

    asyncio.run(body())
    assert rt.locked_calls == []
    assert rt.flushes == []
    assert rt.consecutive_errors == 0


def test_evaluate_and_request_eval_still_run_when_not_stopped():
    rt = _eval_runtime()

    async def body():
        await rt.evaluate()
        await rt.request_eval("ws")
        await asyncio.sleep(main_mod.EVAL_DEBOUNCE_SEC * 4)

    asyncio.run(body())
    assert rt.locked_calls == [1, 1]


def test_breaker_stops_further_evaluation(monkeypatch, capsys):
    rt = _eval_runtime()
    monkeypatch.setattr(main_mod.cfg, "max_consecutive_errors", 2)

    async def boom():
        rt.locked_calls.append(1)
        raise RuntimeError("coroutine raised StopIteration")

    rt._evaluate_locked = boom

    async def body():
        for _ in range(2):
            await rt.evaluate()
        assert rt.stop.is_set()
        for _ in range(5):
            await rt.request_eval("ws")
            await rt.evaluate()
        await asyncio.sleep(main_mod.EVAL_DEBOUNCE_SEC * 4)

    asyncio.run(body())
    out = capsys.readouterr().out
    assert out.count("连续报错达到熔断上限") == 1
    assert rt.locked_calls == [1, 1]
    assert rt.consecutive_errors == 2
