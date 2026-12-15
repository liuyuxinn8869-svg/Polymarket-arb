"""First-leg entry checklist: price cap, unwindability, opposite depth, side order, 5m guard."""
from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace

from polymarket_arb_paper.books import Book
from polymarket_arb_paper.fees import d, residual_after_fees
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.timeutil import fmt, from_unix

from arb_strategy import ArbStrategy, BookSample


def _cfg(**kwargs):
    base = dict(
        dry_run=True,
        starting_cash=200,
        size_fraction=1.0,
        entry_guard_sec=120,
        max_pending_legs=0,
        max_position_per_market=0,
        max_daily_exposure=0,
        min_price=0.01,
        max_price=0.99,
        max_orders_per_minute=0,
        min_net_edge=0.04,
        pending_timeout_sec=8,
        unwind_max_slip=0.05,
        market_allowlist="btc,eth",
        daily_loss_limit=47,
    )
    base.update(kwargs)
    return SimpleNamespace(**base)


def _market(asset="eth", end_unix=10_000, tf="5m", **kwargs) -> Market:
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
    b = Book(asset_id=asset, hash=hash_, received_at="t")
    b.asks = {d(p): d(s) for p, s in asks}
    b.bids = {d(p): d(s) for p, s in bids}
    return b


def _pair(up_ask, down_ask, up_sz="10000", down_sz="10000",
          up_bid=None, down_bid=None, up_bid_sz="20000", down_bid_sz="20000",
          hash_="p"):
    """Books with bids one tick below the ask unless overridden."""
    if up_bid is None:
        up_bid = str(d(up_ask) - d("0.01"))
    if down_bid is None:
        down_bid = str(d(down_ask) - d("0.01"))
    up = _book("eth-up-token", asks=[(up_ask, up_sz)], bids=[(up_bid, up_bid_sz)], hash_=hash_ + "-u")
    down = _book("eth-down-token", asks=[(down_ask, down_sz)], bids=[(down_bid, down_bid_sz)], hash_=hash_ + "-d")
    return up, down


def test_defaults_apply_when_new_keys_are_absent_from_cfg():
    """Existing .env without the new knobs still gets the tighter defaults."""
    cfg = _cfg()  # no first_leg_max_price / entry_guard_sec_5m / depth knobs
    strat = ArbStrategy(cfg)
    assert "first_leg_max_price" not in vars(cfg)
    assert "entry_guard_sec_5m" not in vars(cfg)
    assert "edge_persist_sec" not in vars(cfg)
    assert "edge_stability_sec" not in vars(cfg)
    assert "edge_stability_max_move" not in vars(cfg)
    assert "edge_sample_gap_sec" not in vars(cfg)
    assert strat._first_leg_max_price() == d("0.60")
    assert strat._first_leg_thin_ratio() == d("1.5")
    assert strat._second_leg_depth_mult() == d("1.5")
    assert strat._entry_guard_sec(_market(tf="5m")) == 180
    assert strat._entry_guard_sec(_market(tf="15m")) == 120
    assert strat._edge_persist_sec() == 2.5
    assert strat._edge_stability_sec() == 5.0
    assert strat._edge_stability_max_move() == d("0.01")
    assert strat._edge_sample_gap_sec() == 8.0


def test_book_depth_helpers_walk_levels_inside_the_cap():
    book = _book(
        "tok",
        asks=[("0.40", "10"), ("0.41", "20"), ("0.50", "100")],
        bids=[("0.39", "8"), ("0.35", "12"), ("0.30", "90")],
    )
    assert book.bid_depth_at_or_above("0.35") == d("20")  # 8+12, not 0.30
    assert book.ask_depth_at_or_below("0.41") == d("30")  # 10+20, not 0.50


def test_first_leg_price_cap_rejects_thinner_072_without_cheap_fallback():
    """Thinner Up @ 0.72 is selected by size, then blocked by the 0.60 cap.

    The original rule must not fall back to the cheaper, thicker Down side.
    """
    up, down = _pair("0.72", "0.18", up_sz="15", down_sz="200", hash_="cap-ok")
    quote = residual_after_fees(d("10"), d("0.72"), d("0.18"), d("0.01"), d("1"))
    assert quote["residual"] / d("10") - d("0.01") >= d("0.04")

    strat = ArbStrategy(_cfg())
    m = _market()
    strat.seed_book_history(m, up, down, 100)
    assert strat._pick_first_leg_side(up, down) == "Up"
    assert strat.on_books(m, up, down, now_ts=100) == []


def test_first_leg_072_is_not_opened_when_cheap_side_cannot_unwind():
    """Combined edge still clears, but 0.72 cannot be the first leg, and the
    cheap side has no bid inside UNWIND_MAX_SLIP, so nothing opens."""
    up, down = _pair(
        "0.72", "0.18", up_sz="15", down_sz="200",
        up_bid="0.71", down_bid="0.01", down_bid_sz="200",
        hash_="cap-block",
    )
    strat = ArbStrategy(_cfg())
    m = _market()
    strat.seed_book_history(m, up, down, 100)
    assert strat._first_leg_max_price() == d("0.60")
    # Down entry 0.18, floor 0.13; the only bid is 0.01, so not unwindable.
    assert down.bid_depth_at_or_above(d("0.18") - d("0.05")) == d("0")
    assert strat.on_books(m, up, down, now_ts=100) == []


def test_unwindability_failure_blocks_entry():
    up, down = _pair(
        "0.40", "0.45", up_sz="100", down_sz="100",
        up_bid="0.20", down_bid="0.20",
        hash_="unw",
    )
    # Floors are 0.35 and 0.40; both bids sit well below.
    strat = ArbStrategy(_cfg())
    m = _market()
    strat.seed_book_history(m, up, down, 100)
    assert up.bid_depth_at_or_above(d("0.35")) == d("0")
    assert down.bid_depth_at_or_above(d("0.40")) == d("0")
    assert strat.on_books(m, up, down, now_ts=100) == []


def test_insufficient_opposite_depth_blocks_entry():
    # Displayed size meets min_order, but 6 / 1.5 = 4 shares, below min 5.
    up, down = _pair("0.40", "0.45", up_sz="5", down_sz="6", hash_="thin-opp")
    strat = ArbStrategy(_cfg())
    m = _market()
    strat.seed_book_history(m, up, down, 100)
    assert strat.on_books(m, up, down, now_ts=100) == []


def test_slightly_thinner_side_is_bought_even_if_more_expensive():
    """Down is slightly thinner and more expensive; original rule still buys Down."""
    up, down = _pair("0.40", "0.45", up_sz="10000", down_sz="9000", hash_="thin")
    strat = ArbStrategy(_cfg())
    m = _market()
    strat.seed_book_history(m, up, down, 100)
    intents = strat.on_books(m, up, down, now_ts=100)
    assert len(intents) == 1
    info = intents[0][1]
    assert info["kind"] == "first_leg"
    assert info["filled_side"] == "Down"
    assert d(info["price"]) == d("0.45")


def test_meaningfully_thinner_side_is_still_bought_when_under_the_cap():
    """Down is 5× thinner and a bit more expensive, but 0.55 <= 0.60, so still first."""
    up, down = _pair("0.30", "0.55", up_sz="200", down_sz="40", hash_="thin")
    strat = ArbStrategy(_cfg())
    m = _market()
    strat.seed_book_history(m, up, down, 100)
    intents = strat.on_books(m, up, down, now_ts=100)
    assert len(intents) == 1
    info = intents[0][1]
    assert info["kind"] == "first_leg"
    assert info["filled_side"] == "Down"
    assert d(info["price"]) == d("0.55")


def test_5m_late_window_blocked_while_15m_with_same_remaining_seconds_may_open():
    """150 seconds left: 5m guard 180 blocks; 15m guard 120 still allows."""
    up, down = _pair("0.10", "0.80", hash_="tf")
    now_ts = 50
    end_unix = 200  # 150s remaining
    five = ArbStrategy(_cfg(entry_guard_sec=120))
    m5 = _market(tf="5m", end_unix=end_unix)
    five.seed_book_history(m5, up, down, now_ts)
    assert five._entry_guard_sec(m5) == 180
    assert five.on_books(m5, up, down, now_ts=now_ts) == []

    fifteen = ArbStrategy(_cfg(entry_guard_sec=120))
    m15 = _market(tf="15m", end_unix=end_unix)
    assert fifteen._entry_guard_sec(m15) == 120
    # Fresh books so last_hash from a different strategy is not involved.
    up2, down2 = _pair("0.10", "0.80", hash_="tf15")
    fifteen.seed_book_history(m15, up2, down2, now_ts)
    intents = fifteen.on_books(m15, up2, down2, now_ts=now_ts)
    assert len(intents) == 1 and intents[0][1]["kind"] == "first_leg"


def test_second_leg_displayed_depth_is_pass_fail_not_shrunk():
    """Opposite displayed best-ask 90 is below 1.5× intended size; do not shrink and open."""
    up, down = _pair("0.40", "0.45", up_sz="100", down_sz="90", hash_="shrink")
    strat = ArbStrategy(_cfg())
    m = _market()
    strat.seed_book_history(m, up, down, 100)
    # Size rule picks the slightly thinner Down; opposite Up displayed 100
    # is still short of 1.5× the (unshrunk) intended size.
    assert strat._pick_first_leg_side(up, down) == "Down"
    assert strat.on_books(m, up, down, now_ts=100) == []


def test_insufficient_history_blocks_entry():
    """A qualifying book on the first tick, or with only a few seconds of
    samples, must not open. Fail closed until the 5s window is full."""
    up, down = _pair("0.40", "0.45", hash_="hist")
    m = _market()
    fresh = ArbStrategy(_cfg())
    assert fresh.on_books(m, up, down, now_ts=100) == []
    assert fresh._mids_are_stable(m.key(), 100) is False

    short = ArbStrategy(_cfg())
    short.seed_book_history(m, up, down, 100, span=3)
    assert short._mids_are_stable(m.key(), 100) is False
    assert short.on_books(m, up, down, now_ts=100) == []


def test_insufficient_history_near_expiry_still_blocks():
    """A 15m book with enough time left for the 120s guard still fails closed
    if we have not yet watched it for 5 seconds."""
    now_ts = 80
    end_unix = 200  # 120s remaining: 15m guard allows entry
    m = _market(tf="15m", end_unix=end_unix)
    up, down = _pair("0.10", "0.80", hash_="late-hist")
    strat = ArbStrategy(_cfg(entry_guard_sec=120))
    assert m.end_unix - now_ts >= strat._entry_guard_sec(m)
    strat.seed_book_history(m, up, down, now_ts, span=2)
    assert strat.on_books(m, up, down, now_ts=now_ts) == []


def test_fleeting_edge_is_rejected():
    """Mids are stable for 5s, but the edge only qualifies on the last tick."""
    strat = ArbStrategy(_cfg())
    m = _market()
    key = m.key()
    mid_up, mid_down = d("0.395"), d("0.445")
    samples = [
        BookSample(ts=float(t), pair_hash=f"h{t}", up_mid=mid_up, down_mid=mid_down, edge_ok=False)
        for t in range(95, 100)
    ]
    samples.append(BookSample(ts=100.0, pair_hash="h100", up_mid=mid_up, down_mid=mid_down, edge_ok=True))
    strat._book_samples[key] = samples
    assert strat._mids_are_stable(key, 100) is True
    assert strat._edge_has_persisted(key, 100) is False
    up, down = _pair("0.40", "0.45", hash_="flash")
    assert strat.on_books(m, up, down, now_ts=100) == []


def test_edge_that_drops_and_returns_restarts_persist_timer():
    """A qualified streak broken by one bad sample must start over."""
    strat = ArbStrategy(_cfg())
    m = _market()
    key = m.key()
    mid_up, mid_down = d("0.395"), d("0.445")
    flags = {95: True, 96: True, 97: True, 98: False, 99: True, 100: True}
    strat._book_samples[key] = [
        BookSample(ts=float(t), pair_hash=f"h{t}", up_mid=mid_up, down_mid=mid_down, edge_ok=flags[t])
        for t in range(95, 101)
    ]
    # Streak starts at 99: only 1s, two samples — short of 2.5s.
    assert strat._mids_are_stable(key, 100) is True
    assert strat._edge_has_persisted(key, 100) is False
    up, down = _pair("0.40", "0.45", hash_="restart")
    assert strat.on_books(m, up, down, now_ts=100) == []


def test_persisted_stable_edge_is_accepted():
    """Other 10:55 gates equal, a 5s stable qualifying edge may open."""
    up, down = _pair("0.40", "0.45", hash_="hold")
    strat = ArbStrategy(_cfg())
    m = _market()
    strat.seed_book_history(m, up, down, 100)
    # Samples at 95..99 already span 2.5s+ and 5s of stable mids; on_books adds 100.
    assert strat._edge_has_persisted(m.key(), 100) is True
    assert strat._mids_are_stable(m.key(), 100) is True
    intents = strat.on_books(m, up, down, now_ts=100)
    assert strat._edge_has_persisted(m.key(), 100) is True
    assert strat._mids_are_stable(m.key(), 100) is True
    assert len(intents) == 1
    assert intents[0][1]["kind"] == "first_leg"


def test_mid_move_over_one_cent_blocks_entry():
    """A persist-qualified edge is still blocked if a mid moved more than 0.01."""
    strat = ArbStrategy(_cfg())
    m = _market()
    key = m.key()
    # Up mid 0.395 then 0.435 (move 0.04). Down mid stays 0.445.
    # Persist streak is fully qualified for 5s.
    samples = []
    for t in range(95, 100):
        samples.append(BookSample(
            ts=float(t), pair_hash=f"h{t}", up_mid=d("0.395"), down_mid=d("0.445"), edge_ok=True,
        ))
    samples.append(BookSample(
        ts=100.0, pair_hash="h100", up_mid=d("0.435"), down_mid=d("0.445"), edge_ok=True,
    ))
    strat._book_samples[key] = samples
    assert strat._edge_has_persisted(key, 100) is True
    assert strat._mids_are_stable(key, 100) is False
    # Current book matches the last sample: Up 0.44/0.43 mid 0.435, Down 0.45/0.44 mid 0.445.
    up, down = _pair("0.44", "0.45", up_bid="0.43", down_bid="0.44", hash_="jump")
    assert strat.on_books(m, up, down, now_ts=100) == []


def _stable_samples(start: float, end: float, step: float = 1.0, edge_ok: bool = True,
                    up_ask=None, down_ask=None, up_mid=None, down_mid=None):
    mid_up = d("0.395") if up_mid is None else d(up_mid)
    mid_down = d("0.445") if down_mid is None else d(down_mid)
    ask_up = d("0.40") if up_ask is None else d(up_ask)
    ask_down = d("0.45") if down_ask is None else d(down_ask)
    samples = []
    t = float(start)
    while t <= float(end) + 1e-12:
        samples.append(BookSample(
            ts=t, pair_hash=f"h{t}", up_mid=mid_up, down_mid=mid_down, edge_ok=edge_ok,
            up_ask=ask_up, down_ask=ask_down,
            up_ask_depth=d("10000"), down_ask_depth=d("10000"),
        ))
        t += step
    return samples


def test_far_apart_samples_do_not_satisfy_persist_or_stability():
    """Two or three points 30s apart must not look like a continuous 2.5s/5s window."""
    strat = ArbStrategy(_cfg())
    m = _market()
    key = m.key()
    mid_up, mid_down = d("0.395"), d("0.445")
    # Typical REST-only spacing: samples at 70, 100 (30s) and nothing in between.
    strat._book_samples[key] = [
        BookSample(ts=70.0, pair_hash="h70", up_mid=mid_up, down_mid=mid_down, edge_ok=True),
        BookSample(ts=100.0, pair_hash="h100", up_mid=mid_up, down_mid=mid_down, edge_ok=True),
    ]
    assert strat._edge_has_persisted(key, 100) is False
    assert strat._mids_are_stable(key, 100) is False
    up, down = _pair("0.40", "0.45", hash_="gap30")
    assert strat.on_books(m, up, down, now_ts=100) == []

    # A tight early cluster plus a late point: pre-gap points must not pad stability.
    other = ArbStrategy(_cfg())
    other._book_samples[key] = _stable_samples(70, 75, step=1.0) + [
        BookSample(ts=100.0, pair_hash="h100", up_mid=mid_up, down_mid=mid_down, edge_ok=True),
    ]
    assert other._edge_has_persisted(key, 100) is False
    assert other._mids_are_stable(key, 100) is False


def test_gap_between_last_sample_and_now_restarts_filters():
    """A quiet period after the last sample is also an interruption."""
    strat = ArbStrategy(_cfg())
    m = _market()
    key = m.key()
    # Tight, qualified 5s window ending at 90; now is 100 (10s > 8s gap).
    strat._book_samples[key] = _stable_samples(85, 90, step=1.0)
    assert strat._edge_has_persisted(key, 90) is True
    assert strat._mids_are_stable(key, 90) is True
    assert strat._edge_has_persisted(key, 100) is False
    assert strat._mids_are_stable(key, 100) is False


def test_tight_ws_or_poll_sequence_still_passes_persist_and_stability():
    """2s REST-fallback / normal WS spacing must not be treated as a break."""
    strat = ArbStrategy(_cfg())
    m = _market()
    key = m.key()
    # Every 2s from 94 to 100: 6s span, gaps of 2s << 8s.
    strat._book_samples[key] = _stable_samples(94, 100, step=2.0)
    assert strat._edge_has_persisted(key, 100) is True
    assert strat._mids_are_stable(key, 100) is True
    up, down = _pair("0.40", "0.45", hash_="tight")
    # on_books will append a sample at 100 (same ts, may replace) and should open.
    intents = strat.on_books(m, up, down, now_ts=100)
    assert len(intents) == 1
    assert intents[0][1]["kind"] == "first_leg"


def test_gap_just_over_threshold_breaks_but_exact_threshold_does_not():
    strat = ArbStrategy(_cfg())
    key = _market().key()
    mid_up, mid_down = d("0.395"), d("0.445")
    # 8.0s between samples: does not exceed the threshold.
    under = [
        BookSample(ts=92.0, pair_hash="a", up_mid=mid_up, down_mid=mid_down, edge_ok=True),
        BookSample(ts=94.0, pair_hash="b", up_mid=mid_up, down_mid=mid_down, edge_ok=True),
        BookSample(ts=100.0, pair_hash="c", up_mid=mid_up, down_mid=mid_down, edge_ok=True),
    ]
    strat._book_samples[key] = under
    # 100-92=8s of continuous history, last step 6s? 94 to 100 is 6s < 8.
    # Need a consecutive gap of exactly 8: 92 and 100 with a midpoint?
    # 92 -> 100 is 8s exactly, should still be continuous.
    strat._book_samples[key] = [
        BookSample(ts=92.0, pair_hash="a", up_mid=mid_up, down_mid=mid_down, edge_ok=True),
        BookSample(ts=100.0, pair_hash="c", up_mid=mid_up, down_mid=mid_down, edge_ok=True),
    ]
    assert strat._edge_has_persisted(key, 100) is True
    assert strat._mids_are_stable(key, 100) is True

    over = ArbStrategy(_cfg())
    over._book_samples[key] = [
        BookSample(ts=91.9, pair_hash="a", up_mid=mid_up, down_mid=mid_down, edge_ok=True),
        BookSample(ts=100.0, pair_hash="c", up_mid=mid_up, down_mid=mid_down, edge_ok=True),
    ]
    # 8.1s gap: both filters fail (streak is only the last point).
    assert over._edge_has_persisted(key, 100) is False
    assert over._mids_are_stable(key, 100) is False


def test_eight_second_continuous_pair_with_mid_jump_fails_stability():
    """Two points 8s apart stay continuous, but the earlier print must be
    included in the mid-move. A jump above 0.01 must not pass just because
    that point sits outside the trailing 5s slice, leaving move=0."""
    strat = ArbStrategy(_cfg())
    m = _market()
    key = m.key()
    # 100 - 92 = 8s: not a gap (threshold is strictly greater than 8).
    # 92 is outside the trailing 5s window that starts at 95.
    strat._book_samples[key] = [
        BookSample(ts=92.0, pair_hash="a", up_mid=d("0.395"), down_mid=d("0.445"), edge_ok=True),
        BookSample(ts=100.0, pair_hash="c", up_mid=d("0.435"), down_mid=d("0.445"), edge_ok=True),
    ]
    assert strat._sample_gap_exceeded(100.0, 92.0) is False
    assert strat._edge_has_persisted(key, 100) is True
    assert strat._mids_are_stable(key, 100) is False
    # Current book matches the last sample. If stability wrongly passed, this
    # would open: residual still clears, first-leg cap and depth are fine.
    up, down = _pair("0.44", "0.45", up_bid="0.43", down_bid="0.44", hash_="gap8-jump")
    assert strat.on_books(m, up, down, now_ts=100) == []


def test_tight_stable_sequence_covers_window_and_still_passes():
    """A 1s-spaced qualifying window with mid move inside the cap still opens."""
    up, down = _pair("0.40", "0.45", hash_="tight-stable")
    strat = ArbStrategy(_cfg())
    m = _market()
    strat.seed_book_history(m, up, down, 100, span=5, step=1.0)
    assert strat._edge_has_persisted(m.key(), 100) is True
    assert strat._mids_are_stable(m.key(), 100) is True
    intents = strat.on_books(m, up, down, now_ts=100)
    assert len(intents) == 1
    assert intents[0][1]["kind"] == "first_leg"


def test_reverse_first_leg_flag_off_keeps_thinner_rule():
    """Absent/false reverse flag still buys thinner (tie Up)."""
    up, down = _pair("0.40", "0.45", up_sz="2000", down_sz="900", hash_="rev-off")
    off = ArbStrategy(_cfg())
    assert "reverse_first_leg" not in vars(off.cfg)
    assert off._reverse_first_leg() is False
    assert off._pick_first_leg_side(up, down) == "Down"
    explicit = ArbStrategy(_cfg(reverse_first_leg=False))
    assert explicit._pick_first_leg_side(up, down) == "Down"
    tie_up, tie_down = _pair("0.48", "0.42", up_sz="500", down_sz="500", hash_="rev-off-tie")
    assert off._pick_first_leg_side(tie_up, tie_down) == "Up"


def test_reverse_first_leg_buys_thicker_and_issues_intent():
    """Flag on: thicker Down is chosen; a first-leg intent is issued on Down."""
    # Up thinner (900), Down thicker (2000). Default would buy Up; reverse buys Down.
    up, down = _pair("0.40", "0.45", up_sz="900", down_sz="2000", hash_="rev-on")
    strat = ArbStrategy(_cfg(reverse_first_leg=True))
    assert strat._reverse_first_leg() is True
    assert strat._pick_first_leg_side(up, down) == "Down"
    m = _market()
    strat.seed_book_history(m, up, down, 100)
    intents = strat.on_books(m, up, down, now_ts=100)
    assert len(intents) == 1
    assert intents[0][1]["kind"] == "first_leg"
    assert intents[0][1]["filled_side"] == "Down"
    assert d(intents[0][1]["price"]) == d("0.45")


def test_reverse_first_leg_equal_size_buys_down():
    up, down = _pair("0.48", "0.42", up_sz="500", down_sz="500", hash_="rev-tie")
    strat = ArbStrategy(_cfg(reverse_first_leg=True))
    assert strat._pick_first_leg_side(up, down) == "Down"


def test_reverse_first_leg_over_cap_does_not_fall_back():
    """Reverse picks thicker Down @ 0.72 over thin Up @ 0.18; cap blocks, no fallback."""
    up, down = _pair("0.18", "0.72", up_sz="20", down_sz="2000", hash_="rev-cap")
    quote = residual_after_fees(d("10"), d("0.18"), d("0.72"), d("0.01"), d("1"))
    assert quote["residual"] / d("10") - d("0.01") >= d("0.04")
    strat = ArbStrategy(_cfg(reverse_first_leg=True))
    assert strat._pick_first_leg_side(up, down) == "Down"
    m = _market()
    strat.seed_book_history(m, up, down, 100)
    assert strat.on_books(m, up, down, now_ts=100) == []


def test_reverse_first_leg_depth_fail_does_not_fall_back():
    """Reverse picks thicker Up; opposite Down depth fails; no fallback to Down."""
    # Up thicker 100, Down thinner 5. Reverse buys Up. Opposite Down sz=5 cannot cover 1.5x.
    up, down = _pair("0.40", "0.45", up_sz="100", down_sz="5", hash_="rev-depth")
    strat = ArbStrategy(_cfg(reverse_first_leg=True))
    assert strat._pick_first_leg_side(up, down) == "Up"
    m = _market()
    strat.seed_book_history(m, up, down, 100)
    assert strat.on_books(m, up, down, now_ts=100) == []
