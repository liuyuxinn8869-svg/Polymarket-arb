"""Atomic state writes and throttled evaluate flushes. No live sockets."""
from __future__ import annotations

import asyncio
import threading
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from arb_strategy import ArbStrategy, PendingLeg
from execution import DryRunExecutor, OrderIntent, Side
from polymarket_arb_paper.fees import d
from polymarket_arb_paper.persist import atomic_write_text
from risk import RiskManager
from state_io import (
    AsyncStateFlusher,
    AsyncPrinter,
    atomic_write_json,
    install_async_print,
    uninstall_async_print,
)


def _cfg(**kwargs):
    base = dict(
        dry_run=True,
        starting_cash=100,
        size_fraction=0.05,
        entry_guard_sec=45,
        max_pending_legs=0,
        max_position_per_market=0,
        max_daily_exposure=0,
        min_price=0.01,
        max_price=0.99,
        max_orders_per_minute=0,
    )
    base.update(kwargs)
    return SimpleNamespace(**base)


def test_atomic_write_crash_before_replace_keeps_previous(tmp_path: Path):
    path = tmp_path / "arb_state.json"
    cfg = _cfg()
    strat = ArbStrategy(cfg)
    strat.ledger.cash = d("123.456000")
    strat.ledger.realized_pnl = d("23.456000")
    strat.state.pending["eth-15m:1"] = PendingLeg(
        market_key="eth-15m:1",
        filled_side="Up",
        other_side="Down",
        shares=d("5"),
        entry_price=d("0.40"),
        entry_fee=d("0.01"),
        opened_at=1.0,
        token_id="up-token",
    )
    strat.save_state(path=str(path))
    good = path.read_text()
    assert "123.456000" in good

    original_replace = Path.replace

    def boom(self, target):
        # Simulate a crash after the temp file is written, before the rename.
        raise OSError("simulated crash mid-write")

    with patch.object(Path, "replace", boom):
        strat.ledger.cash = d("1.000000")
        with pytest.raises(OSError, match="simulated crash mid-write"):
            strat.save_state(path=str(path))

    # Previous good file is intact; leftover temps must not replace it.
    assert path.read_text() == good
    loaded = ArbStrategy.load(cfg, path=str(path))
    assert loaded.ledger.cash == d("123.456000")
    assert "eth-15m:1" in loaded.state.pending
    assert loaded.state.pending["eth-15m:1"].shares == d("5")


def test_atomic_write_does_not_leave_truncated_target(tmp_path: Path):
    path = tmp_path / "arb_state.json"
    atomic_write_text(path, json.dumps({"ok": True, "n": 1}) + "\n")
    previous = path.read_text()

    def truncate_then_fail(self, data, *args, **kwargs):
        # A naive write_text would already have truncated `path`.
        # atomic_write_text must be writing a temp file, not `path`.
        if Path(self).resolve() == path.resolve():
            raise AssertionError("atomic write opened the live path directly")
        # Write a little then fail, as if the process died mid-write.
        raise OSError("disk full")

    with patch.object(Path, "write_text", truncate_then_fail):
        # Prefer the helper that goes through atomic_write_text / fdopen, not Path.write_text.
        # If some path still used write_text on a temp, we also patch open via failing write_text
        # only when the target is the live path (assertion). For fdopen writes, this patch is unused.
        with pytest.raises(OSError):
            # Force a failure inside atomic_write_text after temp create: break fdopen write.
            def bad_fdopen(fd, mode="w", *args, **kwargs):
                raise OSError("disk full")

            with patch("polymarket_arb_paper.persist.os.fdopen", bad_fdopen):
                atomic_write_json(path, {"ok": False, "n": 2})

    assert path.read_text() == previous
    assert json.loads(path.read_text())["ok"] is True


def test_risk_state_atomic_crash_keeps_previous(tmp_path: Path):
    path = tmp_path / "risk_state.json"
    cfg = _cfg(max_daily_exposure=100)
    risk = RiskManager(cfg, state_path=str(path))
    risk.daily_opened = 12.5
    risk._save()
    good = path.read_text()

    def boom(self, target):
        raise OSError("simulated crash mid-write")

    with patch.object(Path, "replace", boom):
        risk.daily_opened = 99.0
        with pytest.raises(OSError, match="simulated crash mid-write"):
            risk._save()

    assert path.read_text() == good
    reloaded = RiskManager(cfg, state_path=str(path))
    assert reloaded.daily_opened == pytest.approx(12.5)


def test_evaluate_locked_does_not_call_save_state(tmp_path: Path, monkeypatch):
    # main.py imports config, which needs python-dotenv; the paper venv may
    # not have it. Stub the module so we can import Runtime without a socket.
    import sys
    from types import ModuleType

    if "dotenv" not in sys.modules:
        fake = ModuleType("dotenv")
        fake.load_dotenv = lambda *a, **k: False
        sys.modules["dotenv"] = fake

    monkeypatch.chdir(tmp_path)
    calls: list[str] = []
    orig = ArbStrategy.save_state

    def tracked(self, path: str = "arb_state.json"):
        calls.append(path)
        return orig(self, path=path)

    monkeypatch.setattr(ArbStrategy, "save_state", tracked)
    from main import Runtime

    rt = Runtime(run_root=tmp_path)
    try:
        # _evaluate_locked used to write every time; it must not touch save_state now.
        asyncio.run(rt._evaluate_locked())
        asyncio.run(rt._evaluate_locked())
        assert calls == []
    finally:
        uninstall_async_print()


def test_flusher_throttles_idle_and_writes_on_critical(tmp_path: Path):
    cfg = _cfg()
    strat = ArbStrategy(cfg)
    risk = RiskManager(cfg, state_path=str(tmp_path / "risk_state.json"))
    risk.defer_saves = True
    writes: list[str] = []

    real_atomic = atomic_write_text

    def counting(path, text):
        writes.append(str(path))
        return real_atomic(path, text)

    clock = {"t": 1000.0}

    async def _body():
        flusher = AsyncStateFlusher(
            strat,
            risk,
            arb_path=tmp_path / "arb_state.json",
            order_path=tmp_path / "orders.jsonl",
            throttle_sec=1.0,
        )
        with patch("state_io.atomic_write_text", counting), patch("state_io.time.monotonic", side_effect=lambda: clock["t"]):
            flusher.mark_idle()
            await flusher.flush(force=False)
            first = list(writes)
            assert any(p.endswith("arb_state.json") for p in first)

            writes.clear()
            flusher.mark_idle()
            await flusher.flush(force=False)  # still inside the 1s window
            assert writes == []

            clock["t"] += 1.01
            # last_hash-only payload is identical so the elapsed throttle
            # should still skip a rewrite.
            flusher.mark_idle()
            await flusher.flush(force=False)
            # identical arb/risk text is not rewritten
            assert writes == []

            # A ledger change is critical and must write even inside the window.
            clock["t"] += 0.1
            strat.ledger.n_trades += 1
            strat.ledger.cash = d("99.000000")
            flusher.mark_critical()
            await flusher.flush(force=False)
            assert any(p.endswith("arb_state.json") for p in writes)

            loaded = ArbStrategy.load(cfg, path=str(tmp_path / "arb_state.json"))
            assert loaded.ledger.cash == d("99.000000")
            assert loaded.ledger.n_trades == 1

    asyncio.run(_body())


def test_flusher_writes_orders_and_flushes_on_close(tmp_path: Path):
    cfg = _cfg()
    strat = ArbStrategy(cfg)
    risk = RiskManager(cfg, state_path=str(tmp_path / "risk_state.json"))
    risk.defer_saves = True
    order_path = tmp_path / "orders.jsonl"
    ex = DryRunExecutor(log_path=str(order_path))

    async def _body():
        flusher = AsyncStateFlusher(
            strat,
            risk,
            arb_path=tmp_path / "arb_state.json",
            order_path=order_path,
            throttle_sec=30.0,
        )
        ex.set_record_sink(flusher.enqueue_order_line)
        intent = OrderIntent(token_id="tok123456789012345", side=Side.BUY, price=0.4, size=5, kind="first_leg")
        ex.place_limit_order(intent)
        # Buffered: not on disk yet.
        assert not order_path.exists() or order_path.read_text() == ""
        await flusher.flush(force=False)
        text = order_path.read_text()
        assert "DRY_RUN" in text
        assert "tok123456789012345" in text

        ex.place_limit_order(intent)
        assert text == order_path.read_text()  # still buffered
        await flusher.close()
        lines = [ln for ln in order_path.read_text().splitlines() if ln.strip()]
        assert len(lines) == 2

    asyncio.run(_body())


def test_flush_sync_persists_without_event_loop(tmp_path: Path):
    cfg = _cfg()
    strat = ArbStrategy(cfg)
    strat.ledger.cash = d("77.000000")
    risk = RiskManager(cfg, state_path=str(tmp_path / "risk_state.json"))
    risk.defer_saves = True
    flusher = AsyncStateFlusher(
        strat,
        risk,
        arb_path=tmp_path / "arb_state.json",
        order_path=tmp_path / "orders.jsonl",
    )
    flusher.enqueue_order_line(json.dumps({"mode": "DRY_RUN", "note": "sync"}) + "\n")
    flusher.flush_sync()
    loaded = ArbStrategy.load(cfg, path=str(tmp_path / "arb_state.json"))
    assert loaded.ledger.cash == d("77.000000")
    assert "sync" in (tmp_path / "orders.jsonl").read_text()


def _make_flusher(tmp_path: Path, cash: str = "100.000000"):
    cfg = _cfg()
    strat = ArbStrategy(cfg)
    strat.ledger.cash = d(cash)
    risk = RiskManager(cfg, state_path=str(tmp_path / "risk_state.json"))
    risk.defer_saves = True
    flusher = AsyncStateFlusher(
        strat,
        risk,
        arb_path=tmp_path / "arb_state.json",
        order_path=tmp_path / "orders.jsonl",
        throttle_sec=30.0,
    )
    return cfg, strat, risk, flusher


def test_flush_retries_and_keeps_order_lines_on_failure(tmp_path: Path):
    cfg, strat, risk, flusher = _make_flusher(tmp_path)
    flusher._max_retries = 3
    attempts = {"n": 0}
    real = atomic_write_text

    def fail_twice(path, text):
        attempts["n"] += 1
        if attempts["n"] <= 2:
            raise OSError("disk full")
        return real(path, text)

    async def _body():
        flusher.enqueue_order_line(json.dumps({"seq": 1, "note": "keep-me"}))
        flusher.enqueue_order_line(json.dumps({"seq": 2, "note": "also"}))
        flusher.mark_critical()
        with patch("state_io.atomic_write_text", fail_twice):
            await flusher.flush(force=False)
        text = (tmp_path / "orders.jsonl").read_text()
        assert "keep-me" in text
        assert "also" in text
        assert text.count("keep-me") == 1
        assert flusher._order_lines == []
        loaded = ArbStrategy.load(cfg, path=str(tmp_path / "arb_state.json"))
        assert loaded.ledger.cash == d("100.000000")

    asyncio.run(_body())


def test_flush_failure_restores_lines_and_retries_later(tmp_path: Path):
    cfg, strat, risk, flusher = _make_flusher(tmp_path, cash="55.000000")
    flusher._max_retries = 2

    def always_fail(path, text):
        raise OSError("disk full")

    async def _body():
        flusher.enqueue_order_line(json.dumps({"note": "first"}))
        flusher.mark_critical()
        with patch("state_io.atomic_write_text", always_fail):
            with pytest.raises(OSError, match="disk full"):
                await flusher.flush(force=False)
        # Lines and dirty flag must still be in memory, in order, ahead of any newer line.
        assert any("first" in ln for ln in flusher._order_lines)
        assert flusher._order_lines[0].find("first") >= 0
        assert flusher._critical is True
        flusher.enqueue_order_line(json.dumps({"note": "second"}))
        assert [json.loads(ln)["note"] for ln in flusher._order_lines] == ["first", "second"]
        assert not (tmp_path / "orders.jsonl").exists() or (tmp_path / "orders.jsonl").read_text() == ""

        await flusher.flush(force=False)
        lines = [json.loads(ln) for ln in (tmp_path / "orders.jsonl").read_text().splitlines() if ln.strip()]
        assert [row["note"] for row in lines] == ["first", "second"]
        assert flusher._order_lines == []
        loaded = ArbStrategy.load(cfg, path=str(tmp_path / "arb_state.json"))
        assert loaded.ledger.cash == d("55.000000")

    asyncio.run(_body())


def test_stale_in_flight_write_does_not_clobber_newer_snapshot(tmp_path: Path):
    cfg, strat, risk, flusher = _make_flusher(tmp_path, cash="100.000000")
    arb_path = tmp_path / "arb_state.json"
    started = threading.Event()
    release = threading.Event()

    def hook(seq):
        if seq == 1:
            started.set()
            assert release.wait(timeout=5), "timed out waiting to release stale write"

    flusher._before_apply = hook

    def stale_job():
        flusher._write_seq = 1
        flusher._apply_write(
            1,
            arb_path,
            json.dumps(strat.state_dict(), indent=2) + "\n",
            Path(risk.state_path),
            json.dumps(risk.export_state()) + "\n",
            None,
            None,
        )

    t = threading.Thread(target=stale_job)
    t.start()
    assert started.wait(timeout=5)
    # Newer snapshot commits while the first write is still blocked.
    strat.ledger.cash = d("200.000000")
    strat.ledger.n_trades = 7
    flusher._write_seq = 2
    flusher._apply_write(
        2,
        arb_path,
        json.dumps(strat.state_dict(), indent=2) + "\n",
        Path(risk.state_path),
        json.dumps(risk.export_state()) + "\n",
        None,
        None,
    )
    release.set()
    t.join(timeout=5)
    assert not t.is_alive()
    loaded = ArbStrategy.load(cfg, path=str(arb_path))
    assert loaded.ledger.cash == d("200.000000")
    assert loaded.ledger.n_trades == 7


def test_close_waits_for_in_flight_write_and_keeps_newer_snapshot(tmp_path: Path):
    cfg, strat, risk, flusher = _make_flusher(tmp_path, cash="100.000000")
    started = threading.Event()
    release = threading.Event()
    seen = []

    def hook(seq):
        seen.append(seq)
        if seq == 1:
            started.set()
            assert release.wait(timeout=5), "timed out waiting to release first write"

    flusher._before_apply = hook

    async def _body():
        flusher.mark_critical()
        first = asyncio.create_task(flusher.flush(force=True))
        await asyncio.to_thread(started.wait, 5)
        assert started.is_set()
        strat.ledger.cash = d("321.000000")
        strat.ledger.n_trades = 3
        flusher.mark_critical()
        closer = asyncio.create_task(flusher.close())
        await asyncio.sleep(0.05)
        assert not closer.done(), "close() returned before the in-flight write finished"
        release.set()
        await closer
        # The first flush may have been cancelled or finished; drain it.
        try:
            await asyncio.wait_for(first, timeout=2)
        except (asyncio.CancelledError, asyncio.TimeoutError, Exception):
            pass
        loaded = ArbStrategy.load(cfg, path=str(tmp_path / "arb_state.json"))
        assert loaded.ledger.cash == d("321.000000")
        assert loaded.ledger.n_trades == 3

    asyncio.run(_body())


def test_flush_sync_does_not_lose_newer_state_to_async_write(tmp_path: Path):
    cfg, strat, risk, flusher = _make_flusher(tmp_path, cash="100.000000")
    started = threading.Event()
    release = threading.Event()

    def hook(seq):
        if seq == 1:
            started.set()
            assert release.wait(timeout=5), "timed out waiting to release async write"

    flusher._before_apply = hook

    async def _body():
        flusher.mark_critical()
        first = asyncio.create_task(flusher.flush(force=True))
        await asyncio.to_thread(started.wait, 5)
        assert started.is_set()
        strat.ledger.cash = d("250.000000")
        flusher.enqueue_order_line(json.dumps({"note": "after"}))
        # KeyboardInterrupt path: wait for the in-flight thread, then write.
        sync_done = {"ok": False, "err": None}

        def run_sync():
            try:
                flusher.flush_sync()
                sync_done["ok"] = True
            except Exception as e:  # noqa: BLE001
                sync_done["err"] = e

        t = threading.Thread(target=run_sync)
        t.start()
        await asyncio.sleep(0.05)
        assert t.is_alive(), "flush_sync() should wait for the in-flight async write"
        release.set()
        await asyncio.to_thread(t.join, 5)
        assert not t.is_alive()
        assert sync_done["err"] is None
        assert sync_done["ok"] is True
        try:
            await asyncio.wait_for(first, timeout=2)
        except (asyncio.CancelledError, asyncio.TimeoutError, Exception):
            pass
        loaded = ArbStrategy.load(cfg, path=str(tmp_path / "arb_state.json"))
        assert loaded.ledger.cash == d("250.000000")
        assert "after" in (tmp_path / "orders.jsonl").read_text()

    asyncio.run(_body())


def test_evaluate_counts_flush_errors_instead_of_raising(tmp_path: Path, monkeypatch):
    import sys
    from types import ModuleType

    if "dotenv" not in sys.modules:
        fake = ModuleType("dotenv")
        fake.load_dotenv = lambda *a, **k: False
        sys.modules["dotenv"] = fake

    monkeypatch.chdir(tmp_path)
    from main import Runtime

    rt = Runtime(run_root=tmp_path)
    rt.consecutive_errors = 0
    calls = {"n": 0}

    async def boom(force=False):
        calls["n"] += 1
        raise OSError("disk full")

    rt.persister.flush = boom

    async def _body():
        await rt.evaluate()

    try:
        asyncio.run(_body())
        assert calls["n"] == 1
        assert rt.consecutive_errors == 1
        assert not rt.stop.is_set()
    finally:
        uninstall_async_print()



def test_state_json_dumps_runs_on_worker_thread(tmp_path: Path):
    cfg, strat, risk, flusher = _make_flusher(tmp_path, cash="100.000000")
    dump_threads: list[str] = []
    real_dumps = json.dumps

    def tracking(obj, *args, **kwargs):
        if isinstance(obj, dict) and ("last_hash" in obj or "daily_opened" in obj or "ledger" in obj):
            dump_threads.append(threading.current_thread().name)
        return real_dumps(obj, *args, **kwargs)

    async def _body():
        # Put enough last_hash entries to resemble a large snapshot.
        strat.state.last_hash.update({f"m{i}": f"h{i}" for i in range(200)})
        flusher.mark_critical()
        with patch("state_io.json.dumps", tracking):
            await flusher.flush(force=False)
        loaded = ArbStrategy.load(cfg, path=str(tmp_path / "arb_state.json"))
        assert loaded.ledger.cash == d("100.000000")
        assert len(loaded.state.last_hash) == 200
        assert dump_threads, "expected state json.dumps to run"
        assert all(name.startswith("state-io") for name in dump_threads), dump_threads

    asyncio.run(_body())
    # The test thread itself must not have serialized the snapshot.
    assert threading.current_thread().name not in dump_threads


def test_async_printer_writes_from_background_and_keeps_lines(tmp_path: Path):
    stream_path = tmp_path / "bot.log"
    written_threads: list[str] = []

    class _Recording:
        def __init__(self):
            self._f = stream_path.open("w", encoding="utf-8")

        def write(self, text):
            written_threads.append(threading.current_thread().name)
            return self._f.write(text)

        def flush(self):
            return self._f.flush()

        def close(self):
            self._f.close()

    rec = _Recording()
    printer = AsyncPrinter(stream=rec)
    printer.start()
    try:
        for i in range(20):
            printer.emit(f"line-{i}")
    finally:
        printer.close()
        rec.close()
    text = stream_path.read_text()
    for i in range(20):
        assert f"line-{i}" in text
    assert written_threads, "expected background writes"
    assert all(name == "bot-log" for name in written_threads), written_threads


def test_important_snapshot_is_a_dict_not_json():
    import sys
    from types import ModuleType

    if "dotenv" not in sys.modules:
        fake = ModuleType("dotenv")
        fake.load_dotenv = lambda *a, **k: False
        sys.modules["dotenv"] = fake
    from main import Runtime

    # Don't construct a full Runtime (it starts the printer and may load cwd state).
    from arb_strategy import ArbStrategy
    cfg = _cfg()
    strat = ArbStrategy(cfg)
    snap = strat.important_state()
    assert isinstance(snap, dict)
    assert "ledger" in snap and "pending" in snap
    assert "last_hash" not in snap
