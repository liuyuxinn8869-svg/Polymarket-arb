"""Kimi 审查五条的回归测试，以及旧 test_fak_rework.py 中仍有效用例的迁移。

全部离线：不连账户、不下单、不发链上交易。
"""
from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from arb_strategy import ArbStrategy, PendingLeg
from execution import OrderIntent, Side
from polymarket_arb_paper.books import Book
from polymarket_arb_paper.fees import d
from polymarket_arb_paper.markets import Market
from polymarket_arb_paper.timeutil import fmt, from_unix

ROOT = Path(__file__).resolve().parents[1]


def _cfg(**kwargs):
    base = dict(
        dry_run=True,
        starting_cash=100,
        size_fraction=0.05,
        entry_guard_sec=45,
        max_pending_legs=1,
        max_position_per_market=20,
        max_daily_exposure=100,
        min_price=0.01,
        max_price=0.99,
        max_orders_per_minute=0,
        min_net_edge=0.02,
        min_lock_edge=0.002,
        pending_timeout_sec=20,
        unwind_max_slip=0.05,
        market_allowlist="btc,eth",
        daily_loss_limit=5,
        hold_to_settlement=False,
    )
    base.update(kwargs)
    return SimpleNamespace(**base)


def _market(asset="eth", **kwargs) -> Market:
    vals = dict(
        tf="15m", asset=asset, slug=f"{asset}-updown-15m-test",
        title=f"{asset} Up or Down test", condition_id="0xabc",
        event_id="1", market_id="1", start_unix=1, end_unix=10_000,
        start_shanghai=fmt(from_unix(1)), end_shanghai=fmt(from_unix(10_000)),
        up_token="up-token", down_token="down-token", fees_enabled=True,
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


# =====================================================================
# 1. 单边库存恢复：锁、现金预留、未确认成交持久化；单边库存补回 pending
# =====================================================================

def test_runtime_locks_and_cash_reservations_survive_restart(tmp_path: Path):
    cfg = _cfg()
    strat = ArbStrategy(cfg)
    strat.note_first_leg_submitted("eth-15m:a")
    strat.reserve_cash("ord-1", d("3.25"))
    strat.reserve_cash("ord-2", d("1.75"))
    path = tmp_path / "arb_state.json"
    strat.save_state(path=str(path))

    raw = json.loads(path.read_text())
    assert raw["first_leg_submitted"] == ["eth-15m:a"]
    assert raw["cash_reservations"] == {"ord-1": "3.25", "ord-2": "1.75"}
    assert d(raw["reserved_cash"]) == d("5.00")

    again = ArbStrategy.load(cfg, path=str(path))
    assert "eth-15m:a" in again._first_leg_submitted
    assert again._cash_reservations == {"ord-1": d("3.25"), "ord-2": d("1.75")}
    assert again._reserved_cash == d("5.00")
    # 释放一笔后总额随之减少，说明恢复的是同一套预留。
    again.release_cash_reservation("ord-1")
    assert again._reserved_cash == d("1.75")


def test_unconfirmed_fills_survive_restart(tmp_path: Path):
    from main import Runtime
    from user_ws import LiveFillTracker

    cfg = _cfg()
    strat = ArbStrategy(cfg)
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=5.0,
                         kind="first_leg", fak=True)
    info = {"kind": "first_leg", "market_key": "eth-15m:u", "filled_side": "Up",
            "other_side": "Down"}
    strat._unconfirmed_fills_state = [{
        "info": info, "intent": intent, "filled_size": 5.0,
        "order_id": "ord-u", "reservation_id": "ord-u",
    }]
    strat.reserve_cash("ord-u", d("2.0"))
    path = tmp_path / "arb_state.json"
    strat.save_state(path=str(path))

    raw = json.loads(path.read_text())
    assert len(raw["unconfirmed_fills"]) == 1
    assert raw["unconfirmed_fills"][0]["intent"]["side"] == "BUY"

    reloaded = ArbStrategy.load(cfg, path=str(path))
    rt = Runtime.__new__(Runtime)
    rt.strategy = reloaded
    rt.fills = LiveFillTracker()
    rt._unconfirmed_fills = rt._restore_unconfirmed_fills()
    assert len(rt._unconfirmed_fills) == 1
    item = rt._unconfirmed_fills[0]
    assert isinstance(item["intent"], OrderIntent)
    assert item["intent"].token_id == "up-token"
    assert item["intent"].side == Side.BUY
    assert item["order_id"] == "ord-u"
    assert "ord-u" in rt.fills.orders
    assert reloaded._reserved_cash == d("2.0")


def _one_sided_state(tmp_path: Path, *, cost="4.00", shares="10") -> Path:
    cfg = _cfg()
    strat = ArbStrategy(cfg)
    key = "eth-15m:one"
    strat.ledger.buy(key, "Up", d(shares), d("0.40"), d("0"))
    pos = strat.ledger.positions[key]
    pos.up_cost = d(cost)
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token"}
    assert key not in strat.state.pending
    path = tmp_path / "arb_state.json"
    strat.save_state(path=str(path))
    return path


def test_restart_rebuilds_pending_for_one_sided_inventory(tmp_path: Path):
    path = _one_sided_state(tmp_path)
    strat = ArbStrategy.load(_cfg(), path=str(path))
    key = "eth-15m:one"
    assert key in strat.state.pending
    p = strat.state.pending[key]
    assert p.filled_side == "Up"
    assert p.other_side == "Down"
    assert p.shares == d("10")
    assert p.entry_price == d("0.40")
    assert p.unwind_only is False


def test_restored_one_sided_pending_can_complete_second_leg(tmp_path: Path):
    path = _one_sided_state(tmp_path)
    strat = ArbStrategy.load(_cfg(), path=str(path))
    m = _market()
    key = "eth-15m:one"
    up = _book("up-token", asks=[("0.41", "100")], bids=[("0.40", "100")], hash_="u")
    down = _book("down-token", asks=[("0.50", "100")], bids=[("0.49", "100")], hash_="d")
    intents = strat._complete_or_unwind(m, up, down, strat.state.pending[key], now_ts=int(time.time()) + 1)
    assert intents
    assert intents[0][1]["kind"] == "second_leg"


def test_restored_one_sided_pending_can_unwind_when_hold_off(tmp_path: Path):
    path = _one_sided_state(tmp_path)
    strat = ArbStrategy.load(_cfg(hold_to_settlement=False), path=str(path))
    m = _market()
    key = "eth-15m:one"
    # 另一边太贵，补腿会锁定亏损：应走撤腿，而不是卡住。
    up = _book("up-token", asks=[("0.41", "100")], bids=[("0.39", "100")], hash_="u2")
    down = _book("down-token", asks=[("0.75", "100")], bids=[("0.74", "100")], hash_="d2")
    later = int(strat.state.pending[key].opened_at) + 10_000
    intents = strat._complete_or_unwind(m, up, down, strat.state.pending[key], now_ts=later)
    assert intents
    assert intents[0][1]["kind"] == "unwind"
    assert intents[0][0].side == Side.SELL


def test_restored_one_sided_unknown_cost_is_unwind_only(tmp_path: Path):
    path = _one_sided_state(tmp_path, cost="0")
    strat = ArbStrategy.load(_cfg(), path=str(path))
    p = strat.state.pending["eth-15m:one"]
    assert p.unwind_only is True
    m = _market()
    up = _book("up-token", asks=[("0.41", "100")], bids=[("0.40", "100")], hash_="u3")
    down = _book("down-token", asks=[("0.20", "100")], bids=[("0.19", "100")], hash_="d3")
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=int(p.opened_at) + 1)
    assert all(info["kind"] != "second_leg" for _, info in intents)


def test_restored_second_leg_never_locks_cost_above_one(tmp_path: Path):
    # 第一腿成本 0.60/份：另一边卖 0.45，合并成本 > 1，不得补腿。
    path = _one_sided_state(tmp_path, cost="6.00")
    strat = ArbStrategy.load(_cfg(), path=str(path))
    p = strat.state.pending["eth-15m:one"]
    assert p.entry_price == d("0.60")
    m = _market()
    up = _book("up-token", asks=[("0.61", "100")], bids=[("0.55", "100")], hash_="u4")
    down = _book("down-token", asks=[("0.45", "100")], bids=[("0.44", "100")], hash_="d4")
    intents = strat._complete_or_unwind(m, up, down, p, now_ts=int(p.opened_at) + 1)
    assert all(info["kind"] != "second_leg" for _, info in intents)


# =====================================================================
# 2. merge/redeem 生命周期与防重复提交
# =====================================================================

class SplitOps:
    """Executor double exposing submit/wait/query separately."""

    def __init__(self, wait_status="confirmed", query_status="unknown"):
        self.wait_status = wait_status
        self.query_status = query_status
        self.submits = 0
        self.queries = 0

    def merge_positions(self, **kwargs):  # presence check only
        raise AssertionError("combined merge_positions must not be used when split API exists")

    def redeem_positions(self, **kwargs):
        raise AssertionError("combined redeem_positions must not be used when split API exists")

    def submit_position_tx(self, op, *, condition_id, shares=None, metadata=None):
        self.submits += 1
        return {"submitted": True, "handle": object(), "transaction_id": f"tid-{self.submits}",
                "transaction_hash": None, "shares": float(shares) if shares else None}

    def wait_position_tx(self, handle, *, shares_hint=None):
        return {"ok": self.wait_status == "confirmed", "status": self.wait_status,
                "shares": shares_hint}

    def query_position_tx(self, *, transaction_id=None, transaction_hash=None, handle=None):
        self.queries += 1
        return {"status": self.query_status}


def _paired_live_strategy(ops) -> tuple[ArbStrategy, str]:
    strat = ArbStrategy(_cfg(dry_run=False))
    strat.bind_position_ops(ops)
    key = "eth-15m:m"
    strat.state.token_map[key] = {"Up": "up-token", "Down": "down-token", "condition_id": "0xabc"}
    strat.ledger.buy(key, "Up", d("5"), d("0.40"), d("0"))
    strat.ledger.buy(key, "Down", d("5"), d("0.50"), d("0"))
    return strat, key


def test_merge_unknown_is_persisted_and_not_resubmitted(tmp_path: Path):
    ops = SplitOps(wait_status="unknown", query_status="unknown")
    strat, key = _paired_live_strategy(ops)
    cash_before = strat.ledger.cash
    assert strat.merge_paired_inventory(key) == []
    assert ops.submits == 1
    rec = strat._chain_ops["merge:" + key]
    assert rec["status"] == "unknown"
    assert rec["transaction_id"] == "tid-1"
    assert strat.ledger.cash == cash_before  # 未确认不入账

    # 结果仍不明确：再调一次只查询，不再提交。
    assert strat.merge_paired_inventory(key) == []
    assert ops.submits == 1
    assert ops.queries >= 1

    # 重启后记录仍在，仍然不重复提交。
    path = tmp_path / "arb_state.json"
    strat.save_state(path=str(path))
    again = ArbStrategy.load(_cfg(dry_run=False), path=str(path))
    ops2 = SplitOps(query_status="pending")
    again.bind_position_ops(ops2)
    assert again.merge_paired_inventory(key) == []
    assert ops2.submits == 0
    assert again._chain_ops["merge:" + key]["status"] == "confirming"


def test_merge_prior_confirmed_on_query_books_once_without_resubmit():
    ops = SplitOps(wait_status="unknown", query_status="confirmed")
    strat, key = _paired_live_strategy(ops)
    cash_before = strat.ledger.cash
    strat.merge_paired_inventory(key)
    assert ops.submits == 1
    events = strat.merge_paired_inventory(key)
    assert ops.submits == 1
    assert events and events[0]["kind"] == "live_merge"
    assert strat.ledger.cash == cash_before + d("5")
    pos = strat.ledger.positions.get(key)
    assert pos is None or (pos.up == 0 and pos.down == 0)


def test_merge_prior_failed_on_query_allows_new_submit():
    ops = SplitOps(wait_status="unknown", query_status="failed")
    strat, key = _paired_live_strategy(ops)
    strat.merge_paired_inventory(key)
    assert ops.submits == 1
    ops.wait_status = "confirmed"
    events = strat.merge_paired_inventory(key)
    assert ops.submits == 2
    assert events and events[0]["kind"] == "live_merge"


def test_merge_submitted_record_written_before_network(tmp_path: Path):
    path = tmp_path / "arb_state.json"

    class CrashOps(SplitOps):
        def submit_position_tx(self, op, *, condition_id, shares=None, metadata=None):
            saved = json.loads(path.read_text())
            # 提交前已经把 submitted 状态落盘。
            assert saved["chain_ops"]["merge:" + key]["status"] == "submitted"
            return super().submit_position_tx(op, condition_id=condition_id, shares=shares,
                                              metadata=metadata)

    ops = CrashOps(wait_status="confirmed")
    strat, key = _paired_live_strategy(ops)
    strat.state_path = str(path)
    strat.merge_paired_inventory(key)
    assert ops.submits == 1


def test_redeem_unknown_does_not_book_or_resubmit():
    class RedeemOps(SplitOps):
        def __init__(self):
            super().__init__(wait_status="unknown", query_status="unknown")
            self.redeem_submits = 0

        def submit_position_tx(self, op, *, condition_id, shares=None, metadata=None):
            assert op == "redeem"
            self.redeem_submits += 1
            return {"submitted": True, "handle": object(), "transaction_id": "rid-1",
                    "transaction_hash": None, "shares": None}

    ops = RedeemOps()
    strat = ArbStrategy(_cfg(dry_run=False))
    strat.bind_position_ops(ops)
    m = _market()
    key = m.key()
    strat.state.token_map[key] = {"Up": m.up_token, "Down": m.down_token, "condition_id": m.condition_id}
    strat.ledger.buy(key, "Up", d("6"), d("0.40"), d("0"))
    m.outcome_prices = ["1", "0"]
    cash_before = strat.ledger.cash
    assert strat.settle_market(m) == []
    assert ops.redeem_submits == 1
    assert strat.ledger.cash == cash_before
    assert key in strat.ledger.positions
    assert strat.settle_market(m) == []
    assert ops.redeem_submits == 1


def test_query_position_tx_never_submits_and_maps_states():
    from execution import LiveExecutor

    class Relayer:
        def __init__(self, state):
            self.state = state
            self.calls = []

        def get_json(self, path):
            self.calls.append(path)
            return {"state": self.state}

    for state, expect in [("STATE_CONFIRMED", "confirmed"), ("STATE_FAILED", "failed"),
                          ("STATE_INVALID", "failed"), ("STATE_MINED", "pending"),
                          ("WEIRD", "unknown")]:
        ex = LiveExecutor.__new__(LiveExecutor)
        relayer = Relayer(state)
        ex.client = SimpleNamespace(_ctx=SimpleNamespace(relayer=relayer, rpc=None))
        res = LiveExecutor.query_position_tx(ex, transaction_id="tid")
        assert res["status"] == expect
    ex = LiveExecutor.__new__(LiveExecutor)
    ex.client = SimpleNamespace(_ctx=None)
    assert LiveExecutor.query_position_tx(ex)["status"] == "unknown"


# =====================================================================
# 3. 非阻塞：慢同步调用移出事件循环，同一市场串行
# =====================================================================

def _bare_runtime():
    from main import Runtime

    rt = Runtime.__new__(Runtime)
    rt._eval_lock = asyncio.Lock()
    rt._offload_blocking = True
    rt._submitting_keys = set()
    return rt


def test_offload_lets_other_tasks_run_during_slow_call():
    rt = _bare_runtime()
    ticks = []

    async def ticker():
        for _ in range(5):
            await asyncio.sleep(0.02)
            ticks.append(time.monotonic())

    async def body():
        await rt._eval_lock.acquire()
        t = asyncio.create_task(ticker())
        await rt._offload(time.sleep, 0.3)
        n = len(ticks)
        rt._eval_lock.release()
        await t
        return n

    n = asyncio.run(body())
    assert n >= 3


def test_offload_releases_lock_only_when_current_task_holds_it():
    rt = _bare_runtime()

    async def body():
        # 别的任务持有锁：本任务 offload 不能把它释放掉。
        await rt._eval_lock.acquire()
        other_released = []

        async def worker():
            await rt._offload(time.sleep, 0.05)
            other_released.append(rt._eval_lock.locked())

        await asyncio.create_task(worker())
        still_locked = rt._eval_lock.locked()
        rt._eval_lock.release()
        return other_released, still_locked

    other_released, still_locked = asyncio.run(body())
    assert other_released == [True]
    assert still_locked is True


# =====================================================================
# 4. 严格布尔解析
# =====================================================================

@pytest.mark.parametrize("raw", ["true", "TRUE", " True ", "1", "yes", "YES", "on", '"true"'])
def test_dry_run_truthy_words(raw):
    from config import parse_bool_setting
    assert parse_bool_setting("DRY_RUN", raw, default=True, unrecognized=True) is True


@pytest.mark.parametrize("raw", ["false", "FALSE", " 0 ", "no", "off"])
def test_dry_run_falsy_words(raw):
    from config import parse_bool_setting
    assert parse_bool_setting("DRY_RUN", raw, default=True, unrecognized=True) is False


def test_unrecognized_dry_run_stays_dry_and_logs(capsys):
    from config import parse_bool_setting
    assert parse_bool_setting("DRY_RUN", "maybe", default=True, unrecognized=True) is True
    out = capsys.readouterr().out
    assert "DRY_RUN" in out and "无法识别" in out


def test_unrecognized_hold_defaults_false_and_logs(capsys):
    from config import parse_bool_setting
    assert parse_bool_setting("HOLD_TO_SETTLEMENT", "maybe", default=False, unrecognized=False) is False
    assert "HOLD_TO_SETTLEMENT" in capsys.readouterr().out
    assert parse_bool_setting("HOLD_TO_SETTLEMENT", "1", default=False, unrecognized=False) is True


def test_config_env_parsing_subprocess():
    code = "import config; print(config.cfg.dry_run, config.cfg.hold_to_settlement)"
    env = dict(os.environ)
    env["DRY_RUN"] = "true "
    env["HOLD_TO_SETTLEMENT"] = "1"
    proc = subprocess.run([sys.executable, "-c", code], cwd=str(ROOT), env=env,
                          capture_output=True, text=True)
    assert proc.stdout.strip().splitlines()[-1] == "True True", proc.stderr
    env["DRY_RUN"] = "garbage"
    env["HOLD_TO_SETTLEMENT"] = "garbage"
    proc = subprocess.run([sys.executable, "-c", code], cwd=str(ROOT), env=env,
                          capture_output=True, text=True)
    assert proc.stdout.strip().splitlines()[-1] == "True False", proc.stderr


# =====================================================================
# 5. 运维与前置校验
# =====================================================================

def test_order_rate_counts_rejections_and_zero_fills():
    from risk import RiskManager

    cfg = _cfg(max_orders_per_minute=2)
    risk = RiskManager.__new__(RiskManager)
    risk.cfg = cfg
    risk.order_ts = []
    risk._save = lambda: None
    intent = OrderIntent(token_id="t", side=Side.BUY, price=0.5, size=5, kind="first_leg")
    # 拒绝 / 零成交：提交了就计入。
    risk.note_order_submitted()
    risk.note_order_submitted()
    with pytest.raises(Exception):
        risk.check(intent, kind="first_leg")


def test_record_does_not_double_count_orders():
    from risk import RiskManager

    risk = RiskManager.__new__(RiskManager)
    risk.cfg = _cfg()
    risk.order_ts = []
    risk.daily_opened = 0.0
    risk.leg_meta = {}
    risk._save = lambda: None
    intent = OrderIntent(token_id="t", side=Side.BUY, price=0.5, size=5, kind="first_leg")
    risk.note_order_submitted()
    risk.record(intent, kind="first_leg")
    assert len(risk.order_ts) == 1


def _stop_project(tmp_path: Path) -> Path:
    proj = tmp_path / "proj"
    (proj / "scripts").mkdir(parents=True)
    shutil.copy2(ROOT / "scripts" / "stop.sh", proj / "scripts" / "stop.sh")
    return proj


def test_stop_sh_refuses_pid_that_is_not_main(tmp_path: Path):
    proj = _stop_project(tmp_path)
    victim = subprocess.Popen(["sleep", "60"], cwd=str(tmp_path))
    try:
        (proj / "bot.pid").write_text(str(victim.pid))
        res = subprocess.run(["bash", str(proj / "scripts" / "stop.sh")],
                             capture_output=True, text=True)
        assert res.returncode == 3
        assert "拒绝停止" in res.stderr
        assert victim.poll() is None
        assert (proj / "bot.pid").exists()
    finally:
        victim.kill()
        victim.wait()


def test_stop_sh_refuses_main_in_other_directory(tmp_path: Path):
    proj = _stop_project(tmp_path)
    other = tmp_path / "other"
    other.mkdir()
    (other / "main.py").write_text("import time\ntime.sleep(60)\n")
    victim = subprocess.Popen([sys.executable, "main.py"], cwd=str(other))
    try:
        time.sleep(0.3)
        (proj / "bot.pid").write_text(str(victim.pid))
        res = subprocess.run(["bash", str(proj / "scripts" / "stop.sh")],
                             capture_output=True, text=True)
        assert res.returncode == 3
        assert "工作目录不是本项目目录" in res.stderr
        assert victim.poll() is None
    finally:
        victim.kill()
        victim.wait()


def test_stop_sh_stops_own_main(tmp_path: Path):
    proj = _stop_project(tmp_path)
    (proj / "main.py").write_text("import time\ntime.sleep(60)\n")
    victim = subprocess.Popen([sys.executable, "-u", "main.py"], cwd=str(proj))
    try:
        time.sleep(0.3)
        (proj / "bot.pid").write_text(str(victim.pid))
        res = subprocess.run(["bash", str(proj / "scripts" / "stop.sh")],
                             capture_output=True, text=True)
        assert res.returncode == 0, res.stderr
        assert victim.wait(timeout=5) is not None
        assert not (proj / "bot.pid").exists()
    finally:
        if victim.poll() is None:
            victim.kill()
            victim.wait()


def _live_state_json() -> str:
    return json.dumps({"ledger": {"cash": "100", "starting_cash": "100", "realized_pnl": "0",
                                  "positions": {}}, "pending": {}})


def _import_script(name: str):
    import importlib.util
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.mark.parametrize("name", ["merge_shadow_lag_once", "redeem_shadow_losers_once"])
def test_once_scripts_follow_data_live_and_refuse_conflict(name, tmp_path: Path, monkeypatch):
    mod = _import_script(name)
    from run_paths import AmbiguousLiveStateError

    monkeypatch.setattr(mod, "ROOT", tmp_path)
    live = tmp_path / "data" / "live"
    live.mkdir(parents=True)
    (live / "arb_state.json").write_text(_live_state_json())
    assert mod.resolve_live_state_path() == live / "arb_state.json"

    (tmp_path / "arb_state.json").write_text(_live_state_json())
    with pytest.raises(AmbiguousLiveStateError):
        mod.resolve_live_state_path()


def test_healthcheck_reports_mode_dir_and_conflict(tmp_path: Path):
    proj = tmp_path / "hc"
    shutil.copytree(ROOT, proj, ignore=shutil.ignore_patterns(
        ".venv", "__pycache__", ".pytest_cache", "data", "*.log", "bot.pid", ".env"))
    live = proj / "data" / "live"
    live.mkdir(parents=True)
    (live / "arb_state.json").write_text(_live_state_json())
    (proj / "arb_state.json").write_text(_live_state_json())
    env = dict(os.environ)
    env["DRY_RUN"] = "false"
    before = (live / "arb_state.json").read_text()
    res = subprocess.run(["bash", str(proj / "scripts" / "healthcheck.sh")],
                         cwd=str(proj), env=env, capture_output=True, text=True)
    out = res.stdout + res.stderr
    assert "state_dir_conflict" in out, out
    assert (live / "arb_state.json").read_text() == before


# =====================================================================
# 旧 tests/test_fak_rework.py 迁移：仍适配当下接口的用例
# =====================================================================

def test_migrated_fak_overfill_booked_honestly():
    strat = ArbStrategy(_cfg())
    info = {"kind": "first_leg", "market_key": "eth-15m:of", "filled_side": "Up",
            "other_side": "Down", "shares": "5", "price": "0.40", "fee": "0.01"}
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=5,
                         kind="first_leg", fak=True)
    strat.on_filled(info, intent, filled_size=6.25)
    assert strat.state.pending["eth-15m:of"].shares == d("6.25")
    assert strat.ledger.positions["eth-15m:of"].up == d("6.25")


def test_migrated_state_roundtrip_keeps_token_map_and_day(tmp_path: Path):
    cfg = _cfg()
    strat = ArbStrategy(cfg)
    strat.state.token_map["eth-15m:x"] = {"Up": "up-token", "Down": "down-token"}
    strat._day_date = time.strftime("%Y-%m-%d")
    strat._day_start_realized = d("-3.5")
    path = tmp_path / "arb_state.json"
    strat.save_state(str(path))
    strat2 = ArbStrategy.load(cfg, str(path))
    assert strat2.state.token_map["eth-15m:x"]["Up"] == "up-token"
    assert strat2._day_start_realized == d("-3.5")


def test_user_channel_event_before_registration_is_replayed():
    from user_ws import LiveFillTracker

    tracker = LiveFillTracker()
    intent = OrderIntent(token_id="up-token", side=Side.BUY, price=0.40, size=5.0,
                         kind="first_leg")
    info = {"kind": "first_leg", "market_key": "eth-15m:early"}
    early = {"event_type": "order", "id": "ord-early", "status": "MATCHED",
             "size_matched": "5", "original_size": "5"}
    # 下单响应还在工作线程里，订单尚未注册：事件先缓存。
    assert tracker.apply_message(early) == []
    assert "ord-early" in tracker._unknown_order_events
    tracker.register("ord-early", intent, info, booked_size=0.0)
    replayed = tracker.replay_buffered_order_events("ord-early")
    assert replayed, "缓存的用户通道事件应在注册后重放"
    assert "ord-early" not in tracker._unknown_order_events


def test_submitting_market_is_skipped_by_evaluate_in_flight_set():
    rt = _bare_runtime()
    rt._mark_order_submitting("eth-15m:s")
    assert "eth-15m:s" in rt._submitting_set()
    rt._clear_order_submitting("eth-15m:s")
    assert "eth-15m:s" not in rt._submitting_set()
