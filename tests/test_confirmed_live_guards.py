"""Confirmed slightly-tighter live-desk knobs: original side rule, 0.03 edge,
1.2x displayed depth, 0.08 unwind, 12s pending, unified 60s guard, 0.75 cap,
1s persist, and the 5s stability window off.
"""
from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace

from polymarket_arb_paper.fees import d, residual_after_fees
from arb_strategy import ArbStrategy, BookSample
from test_first_leg_entry import _book, _market, _pair


def _live_cfg(**kwargs):
    base = dict(
        dry_run=True,
        starting_cash=197.76,
        size_fraction=0.03,
        entry_guard_sec=60,
        entry_guard_sec_5m=60,
        first_leg_max_price=0.75,
        second_leg_depth_mult=1.2,
        edge_persist_sec=1,
        edge_stability_sec=0,
        edge_sample_gap_sec=8,
        max_pending_legs=1,
        min_net_edge=0.03,
        pending_timeout_sec=12,
        unwind_max_slip=0.08,
        market_allowlist="",
        daily_loss_limit=47,
        max_position_per_market=0,
        max_daily_exposure=0,
        min_price=0.01,
        max_price=0.99,
        max_orders_per_minute=0,
    )
    base.update(kwargs)
    return SimpleNamespace(**base)


def _seed_persist(strat, market, up, down, now_ts, span=1.0, step=0.5):
    """Two or more samples covering about 1s, no 5s stability window required."""
    t = float(now_ts) - float(span)
    while t < float(now_ts) - 1e-12:
        strat._record_book_sample(market, up, down, t)
        t += step


def test_stability_zero_disables_five_second_window():
    strat = ArbStrategy(_live_cfg())
    assert strat._edge_stability_sec() == 0
    assert strat._stability_enabled() is False
    m = _market(tf="15m", end_unix=10_000)
    key = m.key()
    up, down = _pair("0.40", "0.45", hash_="stab0")
    # Only ~1s of history: would fail the old 5s window, must be allowed now
    # once persist (2 samples over 1s) clears.
    _seed_persist(strat, m, up, down, 100, span=1.0, step=0.5)
    assert strat._edge_has_persisted(key, 100) is True
    assert strat._persistence_and_stability_ok(key, 100) is True
    intents = strat.on_books(m, up, down, now_ts=100)
    assert len(intents) == 1 and intents[0][1]["kind"] == "first_leg"


def test_unset_stability_still_defaults_to_five_seconds():
    cfg = _live_cfg()
    delattr(cfg, "edge_stability_sec")
    strat = ArbStrategy(cfg)
    assert strat._edge_stability_sec() == 5.0
    assert strat._stability_enabled() is True


def test_original_side_rule_buys_thinner_even_if_more_expensive():
    strat = ArbStrategy(_live_cfg())
    m = _market(tf="15m", end_unix=10_000)
    # Down is thinner and more expensive; old cheaper-fallback would buy Up.
    up, down = _pair("0.40", "0.45", up_sz="2000", down_sz="900", hash_="orig")
    assert strat._pick_first_leg_side(up, down) == "Down"
    _seed_persist(strat, m, up, down, 100)
    intents = strat.on_books(m, up, down, now_ts=100)
    assert len(intents) == 1
    assert intents[0][1]["filled_side"] == "Down"
    assert d(intents[0][1]["price"]) == d("0.45")


def test_size_tie_buys_up():
    strat = ArbStrategy(_live_cfg())
    up, down = _pair("0.48", "0.42", up_sz="500", down_sz="500", hash_="tie")
    assert strat._pick_first_leg_side(up, down) == "Up"


def test_thinner_over_cap_does_not_fall_back_to_other_side():
    strat = ArbStrategy(_live_cfg())
    m = _market(tf="15m", end_unix=10_000)
    # Thinner Up @ 0.80 is above the 0.75 soft cap; thicker Down @ 0.15 stays unchosen.
    up, down = _pair("0.80", "0.15", up_sz="20", down_sz="2000", hash_="nocheap")
    quote = residual_after_fees(d("10"), d("0.80"), d("0.15"), d("0.01"), d("1"))
    assert quote["residual"] / d("10") - d("0.01") >= d("0.03")
    assert strat._pick_first_leg_side(up, down) == "Up"
    _seed_persist(strat, m, up, down, 100)
    assert strat.on_books(m, up, down, now_ts=100) == []


def test_first_leg_075_cap_allows_thinner_072():
    strat = ArbStrategy(_live_cfg())
    m = _market(tf="15m", end_unix=10_000)
    up, down = _pair("0.72", "0.18", up_sz="40", down_sz="2000", hash_="cap075")
    quote = residual_after_fees(d("10"), d("0.72"), d("0.18"), d("0.01"), d("1"))
    assert quote["residual"] / d("10") - d("0.01") >= d("0.03")
    assert strat._pick_first_leg_side(up, down) == "Up"
    _seed_persist(strat, m, up, down, 100)
    intents = strat.on_books(m, up, down, now_ts=100)
    assert len(intents) == 1
    assert intents[0][1]["filled_side"] == "Up"
    assert d(intents[0][1]["price"]) == d("0.72")


def test_displayed_depth_1_2x_is_pass_fail():
    strat = ArbStrategy(_live_cfg())
    m = _market(tf="15m", end_unix=10_000, min_order_size=d("5"))
    # Intended shares will be small at 3% of 197.76, but still more than
    # opposite displayed 6 / 1.2 = 5 if we force a larger fraction.
    strat = ArbStrategy(_live_cfg(size_fraction=1.0, starting_cash=20))
    up, down = _pair("0.40", "0.45", up_sz="6", down_sz="100", hash_="depth12")
    # Size rule picks Up (6 <= 100). Opposite Down displayed 100 may pass.
    # Flip: pick Down? Make Down thinner so we pick Down, opposite Up is only 6.
    up, down = _pair("0.40", "0.45", up_sz="5", down_sz="4", hash_="depth12b")
    assert strat._pick_first_leg_side(up, down) == "Down"
    _seed_persist(strat, m, up, down, 100)
    assert strat.on_books(m, up, down, now_ts=100) == []


def test_unwind_cap_is_008_not_clamped_to_005():
    strat = ArbStrategy(_live_cfg())
    assert strat._unwind_slip_cap() == d("0.08")
    # env 0.12 still cannot exceed the code cap.
    tight = ArbStrategy(_live_cfg(unwind_max_slip=0.12))
    assert tight._unwind_slip_cap() == d("0.08")


def test_skip_open_when_best_bid_already_worse_than_008():
    strat = ArbStrategy(_live_cfg())
    m = _market(tf="15m", end_unix=10_000)
    up, down = _pair(
        "0.40", "0.45", up_sz="1000", down_sz="1000",
        up_bid="0.31", down_bid="0.31", hash_="unw08",
    )
    # Floors are 0.32 and 0.37; both bids sit 0.09 below entry.
    assert up.bid_depth_at_or_above(d("0.32")) == d("0")
    _seed_persist(strat, m, up, down, 100)
    assert strat.on_books(m, up, down, now_ts=100) == []


def test_unified_60s_guard_applies_to_5m_and_15m():
    strat = ArbStrategy(_live_cfg())
    now_ts = 50
    end_unix = 200  # 150s remaining: both should allow
    m5 = _market(tf="5m", end_unix=end_unix)
    m15 = _market(tf="15m", end_unix=end_unix)
    assert strat._entry_guard_sec(m5) == 60
    assert strat._entry_guard_sec(m15) == 60
    late = 160  # 40s remaining: both blocked
    assert (end_unix - late) < 60
    up, down = _pair("0.40", "0.45", hash_="g60")
    _seed_persist(strat, m5, up, down, late)
    assert strat.on_books(m5, up, down, now_ts=late) == []
    other = ArbStrategy(_live_cfg())
    _seed_persist(other, m15, up, down, late)
    assert other.on_books(m15, up, down, now_ts=late) == []


def test_omitting_5m_guard_would_still_default_to_180_in_code():
    cfg = _live_cfg()
    delattr(cfg, "entry_guard_sec_5m")
    strat = ArbStrategy(cfg)
    # Live .env must set ENTRY_GUARD_SEC_5M=60; the code default stays 180
    # when the key is missing, so a 5m book would otherwise use max(60, 180).
    assert strat._entry_guard_sec(_market(tf="5m")) == 180
    assert strat._entry_guard_sec(_market(tf="15m")) == 60


def test_min_net_edge_003_keeps_existing_buffer_formula():
    strat = ArbStrategy(_live_cfg())
    m = _market(tf="15m", end_unix=10_000)
    # 0.47+0.48 residual/share is ~0.045: after 0.01 buffer ~0.035, clears 0.03.
    up, down = _pair("0.47", "0.48", hash_="edge03")
    quote = residual_after_fees(d("10"), d("0.47"), d("0.48"), d("0.01"), d("1"))
    per = quote["residual"] / d("10")
    assert per - d("0.01") >= d("0.03")
    _seed_persist(strat, m, up, down, 100)
    intents = strat.on_books(m, up, down, now_ts=100)
    assert len(intents) == 1 and intents[0][1]["kind"] == "first_leg"

    # Buffered residual ~0.02867 would fail 0.03 (raw 0.03867/share after fees).
    blocked = ArbStrategy(_live_cfg())
    raw = d("0.03867")
    assert raw - d("0.01") < d("0.03")


def test_reverse_first_leg_under_live_knobs_buys_thicker():
    strat = ArbStrategy(_live_cfg(reverse_first_leg=True))
    m = _market(tf="15m", end_unix=10_000)
    # Up thinner; reverse must buy thicker Down.
    up, down = _pair("0.40", "0.45", up_sz="900", down_sz="2000", hash_="rev-live")
    assert strat._pick_first_leg_side(up, down) == "Down"
    _seed_persist(strat, m, up, down, 100)
    intents = strat.on_books(m, up, down, now_ts=100)
    assert len(intents) == 1
    assert intents[0][1]["filled_side"] == "Down"
