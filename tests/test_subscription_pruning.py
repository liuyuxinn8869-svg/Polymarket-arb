"""Subscribe and REST book fallback cover all discovered markets; allowlist only gates entry."""
from __future__ import annotations

import asyncio
import time

from polymarket_arb_paper.books import Book
from polymarket_arb_paper.fees import d
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.timeutil import fmt, from_unix

from arb_strategy import ArbStrategy
from state_io import uninstall_async_print


def _cfg(**kwargs):
    from types import SimpleNamespace

    base = dict(
        dry_run=True,
        starting_cash=200,
        size_fraction=1.0,
        entry_guard_sec=45,
        max_pending_legs=0,
        max_position_per_market=0,
        max_daily_exposure=0,
        min_price=0.01,
        max_price=0.99,
        max_orders_per_minute=0,
        min_net_edge=0.04,
        pending_timeout_sec=8,
        unwind_max_slip=0.12,
        market_allowlist="btc,eth",
        daily_loss_limit=20,
    )
    base.update(kwargs)
    return SimpleNamespace(**base)


def _market(asset="eth", end_unix=None, tf="5m", **kwargs) -> Market:
    if end_unix is None:
        end_unix = int(time.time()) + 600
    vals = dict(
        tf=tf,
        asset=asset,
        slug=f"{asset}-updown-{tf}-test",
        title=f"{asset} Up or Down test",
        condition_id="0xabc",
        event_id="1",
        market_id="1",
        start_unix=1,
        end_unix=end_unix,
        start_shanghai=fmt(from_unix(1)),
        end_shanghai=fmt(from_unix(end_unix)),
        up_token=f"{asset}-{tf}-up-token",
        down_token=f"{asset}-{tf}-down-token",
        fees_enabled=True,
        fee_type="crypto_fees",
        fee_rate=d("0.01"),
        fee_exponent=d("1"),
        taker_only=True,
        rebate_rate=None,
        taker_base_fee=None,
        maker_base_fee=None,
        clob_base_fee=None,
        min_order_size=d("5"),
        tick_size=d("0.01"),
        accepting_orders=True,
        active=True,
        closed=False,
    )
    vals.update(kwargs)
    return Market(**vals)


def _catalog():
    return [_market(asset="btc"), _market(asset="eth"), _market(asset="sol")]


def _as_map(markets):
    return {m.key(): m for m in markets}


BTC_ETH_TOKENS = {
    "btc-5m-up-token",
    "btc-5m-down-token",
    "eth-5m-up-token",
    "eth-5m-down-token",
}
ALL_TOKENS = BTC_ETH_TOKENS | {"sol-5m-up-token", "sol-5m-down-token"}


def _make_runtime(tmp_path, monkeypatch, allowlist="btc,eth"):
    monkeypatch.chdir(tmp_path)
    import main as main_mod

    monkeypatch.setattr(main_mod.cfg, "market_allowlist", allowlist)
    monkeypatch.setattr(main_mod.cfg, "dry_run", True)
    return main_mod.Runtime(run_root=tmp_path), main_mod


def test_market_allowed_public_wrapper_matches_allowlist():
    strat = ArbStrategy(_cfg(market_allowlist="btc,eth"))
    btc, eth, sol = _market(asset="btc"), _market(asset="eth"), _market(asset="sol")
    assert strat.market_allowed(btc) is True
    assert strat.market_allowed(eth) is True
    assert strat.market_allowed(sol) is False
    assert strat.market_allowed(btc) == strat._market_allowed(btc)
    assert strat.market_allowed(eth) == strat._market_allowed(eth)
    assert strat.market_allowed(sol) == strat._market_allowed(sol)

    open_all = ArbStrategy(_cfg(market_allowlist=""))
    assert open_all.market_allowed(sol) is True
    assert open_all.market_allowed(sol) == open_all._market_allowed(sol)


def test_allowlist_does_not_prune_subscribe_or_rest_tokens(tmp_path, monkeypatch):
    found = _as_map(_catalog())
    fetched = []
    rt, main_mod = _make_runtime(tmp_path, monkeypatch, allowlist="btc,eth")
    try:
        monkeypatch.setattr(main_mod, "discover_current_and_next", lambda _now: found)
        rt.store.ingest_rest_token = lambda token: fetched.append(token) or Book(asset_id=token)
        rt.feed.connected = False

        async def body():
            await rt.refresh_markets(int(time.time()))
            # Discovery and subscribe stay full-catalog; allowlist only gates entry.
            assert set(rt.markets) == set(found)
            assert "sol" in {m.asset for m in rt.markets.values()}
            wanted = set(rt.feed.wanted)
            assert wanted == ALL_TOKENS
            await rt.resync_rest(evaluate=False)
            assert set(fetched) == ALL_TOKENS

        asyncio.run(body())
    finally:
        uninstall_async_print()


def test_empty_allowlist_does_not_prune_subscribe_or_rest(tmp_path, monkeypatch):
    found = _as_map(_catalog())
    fetched = []
    rt, main_mod = _make_runtime(tmp_path, monkeypatch, allowlist="")
    try:
        monkeypatch.setattr(main_mod, "discover_current_and_next", lambda _now: found)
        rt.store.ingest_rest_token = lambda token: fetched.append(token) or Book(asset_id=token)
        rt.feed.connected = False

        async def body():
            await rt.refresh_markets(int(time.time()))
            assert set(rt.markets) == set(found)
            assert set(rt.feed.wanted) == ALL_TOKENS
            await rt.resync_rest(evaluate=False)
            assert set(fetched) == ALL_TOKENS

        asyncio.run(body())
    finally:
        uninstall_async_print()
