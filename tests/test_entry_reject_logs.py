"""First-leg entry rejection-reason logs: codes, rate limits, allowlist silence."""
from __future__ import annotations

from types import SimpleNamespace

from polymarket_arb_paper.fees import d, residual_after_fees
from polymarket_arb_paper.ledger import Position

from arb_strategy import ArbStrategy, BookSample

from test_first_leg_entry import _book, _cfg, _market, _pair


def _entry_lines(capsys) -> list[str]:
    return [ln for ln in capsys.readouterr().out.splitlines() if ln.startswith("[入场]")]


def _detail_lines(lines: list[str]) -> list[str]:
    return [ln for ln in lines if not ln.startswith("[入场] 近60秒拒绝")]


def _summary_lines(lines: list[str]) -> list[str]:
    return [ln for ln in lines if ln.startswith("[入场] 近60秒拒绝")]


def test_net_edge_reject_logs_residual_vs_required(capsys):
    up, down = _pair("0.48", "0.48", hash_="edge-log")
    strat = ArbStrategy(_cfg())
    m = _market()
    strat.seed_book_history(m, up, down, 100)
    shares, _reason = __import__(
        "polymarket_arb_paper.simulator", fromlist=["max_tradeable_shares"]
    ).max_tradeable_shares(
        up, down, m, strat.available_cash(), budget=strat._budget(), cost_mode="both_legs"
    )
    assert shares > 0
    quote = residual_after_fees(shares, d("0.48"), d("0.48"), m.fee_rate, m.fee_exponent)
    buffered = quote["residual"] - d("0.01") * shares
    assert buffered / shares < d("0.04")

    assert strat.on_books(m, up, down, now_ts=100) == []
    lines = _entry_lines(capsys)
    assert len(lines) == 1
    line = lines[0]
    assert line.startswith(f"[入场] {m.key()} 净边缘不足：")
    assert "缓冲后每股" in line
    assert "要求 0.04" in line
    assert f"份额 {strat._fmt_entry_num(shares)}" in line
    assert "缓冲前残余" in line


def test_entry_guard_logs_remaining_vs_required(capsys):
    up, down = _pair("0.40", "0.45", hash_="guard-log")
    now_ts = 50
    end_unix = 200  # 150s left; 5m guard is 180
    strat = ArbStrategy(_cfg())
    m = _market(tf="5m", end_unix=end_unix)
    assert m.end_unix - now_ts == 150
    assert strat._entry_guard_sec(m) == 180
    assert strat.on_books(m, up, down, now_ts=now_ts) == []
    lines = _entry_lines(capsys)
    assert len(lines) == 1
    assert lines[0] == f"[入场] {m.key()} 时间保护：距结束还剩 150 秒，需至少 180 秒"


def test_persist_failure_is_logged_separately_from_stability(capsys):
    """Edge only qualifies on the last tick: persist fails even if mids are stable."""
    strat = ArbStrategy(_cfg())
    m = _market()
    key = m.key()
    mid_up, mid_down = d("0.395"), d("0.445")
    samples = [
        BookSample(
            ts=float(t), pair_hash=f"h{t}",
            up_mid=mid_up, down_mid=mid_down, edge_ok=False,
            up_ask=d("0.40"), down_ask=d("0.45"),
            up_ask_depth=d("100"), down_ask_depth=d("100"),
        )
        for t in range(95, 100)
    ]
    samples.append(BookSample(
        ts=100.0, pair_hash="h100",
        up_mid=mid_up, down_mid=mid_down, edge_ok=True,
        up_ask=d("0.40"), down_ask=d("0.45"),
        up_ask_depth=d("100"), down_ask_depth=d("100"),
    ))
    strat._book_samples[key] = samples
    assert strat._mids_are_stable(key, 100) is True
    assert strat._edge_has_persisted(key, 100) is False
    up, down = _pair("0.40", "0.45", hash_="persist-log")
    assert strat.on_books(m, up, down, now_ts=100) == []
    lines = _entry_lines(capsys)
    assert len(lines) == 1
    assert "边缘未持续" in lines[0]
    assert "盘口不稳" not in lines[0]
    assert "需 2.5 秒" in lines[0]


def test_stability_failure_is_logged_when_persist_already_clears(capsys):
    """A mid jump over 0.01 after a persisted edge is logged as 盘口不稳."""
    strat = ArbStrategy(_cfg())
    m = _market()
    key = m.key()
    samples = []
    for t in range(95, 100):
        samples.append(BookSample(
            ts=float(t), pair_hash=f"h{t}",
            up_mid=d("0.395"), down_mid=d("0.445"), edge_ok=True,
            up_ask=d("0.40"), down_ask=d("0.45"),
            up_ask_depth=d("100"), down_ask_depth=d("100"),
        ))
    samples.append(BookSample(
        ts=100.0, pair_hash="h100",
        up_mid=d("0.435"), down_mid=d("0.445"), edge_ok=True,
        up_ask=d("0.44"), down_ask=d("0.45"),
        up_ask_depth=d("100"), down_ask_depth=d("100"),
    ))
    strat._book_samples[key] = samples
    assert strat._edge_has_persisted(key, 100) is True
    assert strat._mids_are_stable(key, 100) is False
    up, down = _pair("0.44", "0.45", up_bid="0.43", down_bid="0.44", hash_="stab-log")
    assert strat.on_books(m, up, down, now_ts=100) == []
    lines = _entry_lines(capsys)
    assert len(lines) == 1
    assert "盘口不稳" in lines[0]
    assert "边缘未持续" not in lines[0]
    assert "Up中间价波幅" in lines[0]
    assert "0.04" in lines[0]
    assert "0.01" in lines[0]


def test_short_history_logs_stability_after_persist_window_is_full(capsys):
    """~3s of qualified books can clear persist (2.5s) but not the 5s stability window."""
    up, down = _pair("0.40", "0.45", hash_="short-hist")
    strat = ArbStrategy(_cfg())
    m = _market()
    strat.seed_book_history(m, up, down, 100, span=3)
    assert strat._edge_has_persisted(m.key(), 100) is True
    assert strat._mids_are_stable(m.key(), 100) is False
    assert strat.on_books(m, up, down, now_ts=100) == []
    lines = _entry_lines(capsys)
    assert len(lines) == 1
    assert "盘口不稳：连续观察" in lines[0]
    assert "不足 5 秒" in lines[0] or "不足 5.0 秒" in lines[0]
    assert "边缘未持续" not in lines[0]


def test_select_first_leg_logs_price_cap_and_unwind(capsys):
    up, down = _pair(
        "0.72", "0.18", up_sz="15", down_sz="200",
        up_bid="0.71", down_bid="0.01", down_bid_sz="200",
        hash_="cap-unw-log",
    )
    strat = ArbStrategy(_cfg())
    m = _market()
    strat.seed_book_history(m, up, down, 100)
    assert strat.on_books(m, up, down, now_ts=100) == []
    lines = _entry_lines(capsys)
    assert len(lines) == 1
    line = lines[0]
    assert f"[入场] {m.key()} 第一腿按卖一数量选中 Up 被拒：" in line
    assert "Up卖一 0.72，超过上限 0.6" in line
    assert "Down撤不出" not in line
    assert strat._entry_reject_counts.get("price_cap") == 1
    assert "unwind" not in strat._entry_reject_counts


def test_select_first_leg_logs_depth_reason(capsys):
    up, down = _pair("0.40", "0.45", up_sz="5", down_sz="6", hash_="depth-log")
    strat = ArbStrategy(_cfg())
    m = _market()
    strat.seed_book_history(m, up, down, 100)
    assert strat.on_books(m, up, down, now_ts=100) == []
    lines = _entry_lines(capsys)
    assert len(lines) == 1
    assert "深度不足" in lines[0]
    assert "按卖一数量选中 Up 被拒" in lines[0]
    assert "第一腿两侧均被拒" not in lines[0]
    assert strat._entry_reject_counts.get("depth") == 1


def test_detail_is_rate_limited_per_market_and_reason(capsys):
    up, down = _pair("0.40", "0.45", hash_="rate")
    strat = ArbStrategy(_cfg())
    m = _market(tf="5m", end_unix=200)
    assert strat.on_books(m, up, down, now_ts=50) == []
    first = _entry_lines(capsys)
    assert len(first) == 1
    assert "时间保护" in first[0]

    assert strat.on_books(m, up, down, now_ts=109) == []
    mid = _entry_lines(capsys)
    assert mid == []

    assert strat.on_books(m, up, down, now_ts=110) == []
    later = _entry_lines(capsys)
    details = _detail_lines(later)
    assert len(details) == 1
    assert details[0] == f"[入场] {m.key()} 时间保护：距结束还剩 90 秒，需至少 180 秒"
    # Window started at 50; the crossing tick is included in the closed summary.
    assert _summary_lines(later) == ["[入场] 近60秒拒绝：时间保护 3"]


def test_summary_counts_by_reason_every_60s_and_allowlist_skip_does_not_increment(capsys):
    strat = ArbStrategy(_cfg())
    eth = _market(asset="eth", end_unix=10_000, start_unix=1)
    btc = _market(asset="btc", tf="5m", end_unix=200, start_unix=2, slug="btc-updown-5m-test")
    zec = _market(asset="zec", end_unix=200, start_unix=3, slug="zec-updown-5m-test")
    tight_up, tight_down = _pair("0.48", "0.48", hash_="sum-edge")
    late_up, late_down = _pair("0.40", "0.45", hash_="sum-guard")

    strat.seed_book_history(eth, tight_up, tight_down, 100)
    assert strat.on_books(eth, tight_up, tight_down, now_ts=100) == []
    assert strat.on_books(btc, late_up, late_down, now_ts=100) == []
    first = _entry_lines(capsys)
    details = _detail_lines(first)
    assert len(details) == 2
    assert any("净边缘不足" in ln for ln in details)
    assert any("时间保护" in ln for ln in details)
    assert _summary_lines(first) == []

    # Non-allowlisted market must not log or increment, but flushes the summary when due.
    assert strat.on_books(zec, late_up, late_down, now_ts=159) == []
    assert _entry_lines(capsys) == []

    assert strat.on_books(zec, late_up, late_down, now_ts=160) == []
    flushed = _entry_lines(capsys)
    summaries = _summary_lines(flushed)
    assert len(summaries) == 1
    assert summaries[0] == "[入场] 近60秒拒绝：净边缘不足 1，时间保护 1"
    assert _detail_lines(flushed) == []
    assert strat._entry_reject_counts == {}
    assert strat._entry_reject_summary_ts is None


def test_allowlist_skips_are_not_logged(capsys):
    up, down = _pair("0.40", "0.45", hash_="zec-skip")
    strat = ArbStrategy(_cfg())
    zec = _market(asset="zec", end_unix=200, slug="zec-updown-5m-test")
    wti = _market(asset="wti", end_unix=200, slug="wti-updown-5m-test")
    assert strat.on_books(zec, up, down, now_ts=50) == []
    assert strat.on_books(wti, up, down, now_ts=50) == []
    # Same books would log 时间保护 for an allowlisted 5m market.
    eth = _market(asset="eth", end_unix=200)
    assert strat.on_books(eth, up, down, now_ts=50) == []
    lines = _entry_lines(capsys)
    assert len(lines) == 1
    assert eth.key() in lines[0]
    assert "zec" not in "".join(lines).lower()
    assert "wti" not in "".join(lines).lower()
    assert "时间保护" in lines[0]


def test_successful_open_unchanged_and_no_reject_log(capsys):
    up, down = _pair("0.40", "0.45", hash_="open-ok")
    strat = ArbStrategy(_cfg())
    m = _market()
    strat.seed_book_history(m, up, down, 100)
    intents = strat.on_books(m, up, down, now_ts=100)
    assert len(intents) == 1
    intent, info = intents[0]
    assert info["kind"] == "first_leg"
    assert info["filled_side"] == "Up"
    assert d(info["price"]) == d("0.40")
    assert d(intent.price) == d("0.40")
    assert _entry_lines(capsys) == []


def test_logs_omit_token_ids_and_addresses(capsys):
    up_token = "0x1111111111111111111111111111111111111111"
    down_token = "0x2222222222222222222222222222222222222222"
    funder = "0xAbCDeF0000000000000000000000000000000099"
    up = _book(up_token, asks=[("0.48", "100")], bids=[("0.47", "200")], hash_="sec-u")
    down = _book(down_token, asks=[("0.48", "100")], bids=[("0.47", "200")], hash_="sec-d")
    strat = ArbStrategy(_cfg())
    m = _market(up_token=up_token, down_token=down_token, condition_id="0xconddeadbeef")
    strat.seed_book_history(m, up, down, 100)
    assert strat.on_books(m, up, down, now_ts=100) == []
    text = "\n".join(_entry_lines(capsys))
    assert text
    assert "[入场]" in text
    for secret in (up_token, down_token, funder, "0xconddeadbeef", m.up_token, m.down_token):
        assert secret not in text
    # Market key is the public identifier and must not include token ids.
    assert m.key() in text
    assert up_token not in m.key()


def test_reject_paths_still_return_empty_list():
    """Logging must not change the public return value of a rejected first leg."""
    strat = ArbStrategy(_cfg())
    m = _market(tf="5m", end_unix=200)
    up, down = _pair("0.40", "0.45", hash_="ret")
    assert strat.on_books(m, up, down, now_ts=50) == []
    assert strat._try_open_first_leg(m, up, down, 50) == []


def test_shares_reason_is_translated(capsys):
    up, down = _pair("0.40", "0.45", up_sz="2", down_sz="2", hash_="tiny")
    strat = ArbStrategy(_cfg())
    m = _market()
    # min_order_size is 5; displayed size 2 should fail before edge checks.
    assert strat.on_books(m, up, down, now_ts=100) == []
    lines = _entry_lines(capsys)
    assert len(lines) == 1
    assert "可开份额为 0（盘口深度低于最小下单量）" in lines[0]


def test_select_first_leg_logs_reverse_rule(capsys):
    # Thicker Down @ 0.72 is chosen under reverse; price cap rejects with reverse wording.
    up, down = _pair(
        "0.18", "0.72", up_sz="15", down_sz="200",
        up_bid="0.17", down_bid="0.71",
        hash_="rev-cap-log",
    )
    strat = ArbStrategy(_cfg(reverse_first_leg=True))
    m = _market()
    strat.seed_book_history(m, up, down, 100)
    assert strat.on_books(m, up, down, now_ts=100) == []
    lines = _entry_lines(capsys)
    assert len(lines) == 1
    assert f"[入场] {m.key()} 第一腿按卖一数量反向选中 Down 被拒：" in lines[0]
    assert "Down卖一 0.72，超过上限 0.6" in lines[0]
    assert "反向选中" in lines[0]
    assert strat._entry_reject_counts.get("price_cap") == 1
