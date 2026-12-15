"""State directory and instance lock are bound to the program directory."""
from __future__ import annotations

import sys
from pathlib import Path
from types import ModuleType

import pytest

from instance_lock import LOCK_NAME, acquire_instance_lock, lock_path
from run_paths import (
    AmbiguousLiveStateError,
    program_dir,
    state_paths,
)


def _write(path: Path, text: str = "{}\n") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def test_state_and_lock_use_program_dir_not_cwd(tmp_path: Path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    base = program_dir()
    assert base == Path(__file__).resolve().parents[1]
    assert base != tmp_path.resolve()

    live = state_paths(False)
    dry = state_paths(True)
    assert live.root == base
    assert dry.root == base
    assert live.arb_state.is_relative_to(base)
    assert dry.arb_state == base / "data" / "dry_run" / "arb_state.json"
    assert not live.arb_state.is_relative_to(tmp_path)
    assert not dry.arb_state.is_relative_to(tmp_path)
    assert lock_path() == base / LOCK_NAME
    assert lock_path() != tmp_path / LOCK_NAME


def test_two_cwds_share_one_program_dir_lock(tmp_path: Path, monkeypatch):
    app = tmp_path / "app"
    cwd_a = tmp_path / "cwd_a"
    cwd_b = tmp_path / "cwd_b"
    app.mkdir()
    cwd_a.mkdir()
    cwd_b.mkdir()
    resolved = app.resolve()
    monkeypatch.setattr("run_paths.program_dir", lambda: resolved)

    monkeypatch.chdir(cwd_a)
    first = acquire_instance_lock()
    assert first is not None
    assert first.path == resolved / LOCK_NAME
    try:
        monkeypatch.chdir(cwd_b)
        second = acquire_instance_lock()
        assert second is None
        assert not (cwd_a / LOCK_NAME).exists()
        assert not (cwd_b / LOCK_NAME).exists()
        assert (resolved / LOCK_NAME).exists()
    finally:
        first.release()


def test_root_only_live_state_uses_root(tmp_path: Path):
    _write(tmp_path / "arb_state.json", '{"ledger": {"cash": "196.387585"}}\n')
    _write(tmp_path / "orders.jsonl", "{}\n")
    _write(tmp_path / "risk_state.json", "{}\n")

    live = state_paths(False, tmp_path)
    assert live.arb_state == tmp_path.resolve() / "arb_state.json"
    assert live.orders == tmp_path.resolve() / "orders.jsonl"
    assert live.risk_state == tmp_path.resolve() / "risk_state.json"
    assert live.bot_log == tmp_path.resolve() / "bot.log"
    assert live.data_dir == tmp_path.resolve()
    assert not (tmp_path / "data" / "live").exists()


def test_root_only_arb_state_is_live_state_at_root(tmp_path: Path):
    _write(tmp_path / "arb_state.json")

    live = state_paths(False, tmp_path)
    assert live.arb_state == tmp_path.resolve() / "arb_state.json"
    assert live.data_dir == tmp_path.resolve()


def test_root_only_live_state_used_from_other_cwd(tmp_path: Path, monkeypatch):
    app = tmp_path / "app"
    other = tmp_path / "other"
    app.mkdir()
    other.mkdir()
    _write(app / "arb_state.json")
    _write(app / "risk_state.json")
    _write(app / "orders.jsonl", "")
    resolved = app.resolve()
    monkeypatch.setattr("run_paths.program_dir", lambda: resolved)
    monkeypatch.chdir(other)

    live = state_paths(False)
    assert live.arb_state == resolved / "arb_state.json"
    assert live.data_dir == resolved
    assert live.orders == resolved / "orders.jsonl"


def test_data_live_only_uses_data_live(tmp_path: Path):
    _write(tmp_path / "data" / "live" / "arb_state.json", '{"ledger": {"cash": "10"}}\n')

    live = state_paths(False, tmp_path)
    assert live.data_dir == tmp_path.resolve() / "data" / "live"
    assert live.arb_state == tmp_path.resolve() / "data" / "live" / "arb_state.json"
    assert live.orders == tmp_path.resolve() / "data" / "live" / "orders.jsonl"
    assert live.risk_state == tmp_path.resolve() / "data" / "live" / "risk_state.json"


def test_neither_side_uses_data_live_for_new_book(tmp_path: Path):
    live = state_paths(False, tmp_path)
    assert live.data_dir == tmp_path.resolve() / "data" / "live"
    assert live.arb_state == tmp_path.resolve() / "data" / "live" / "arb_state.json"


def test_both_root_and_data_live_refuse_to_start(tmp_path: Path):
    _write(tmp_path / "arb_state.json")
    _write(tmp_path / "data" / "live" / "arb_state.json")
    root_text = (tmp_path / "arb_state.json").read_text(encoding="utf-8")
    live_text = (tmp_path / "data" / "live" / "arb_state.json").read_text(encoding="utf-8")

    with pytest.raises(AmbiguousLiveStateError, match="根目录与 data/live/"):
        state_paths(False, tmp_path)

    assert (tmp_path / "arb_state.json").read_text(encoding="utf-8") == root_text
    assert (tmp_path / "data" / "live" / "arb_state.json").read_text(encoding="utf-8") == live_text
    assert not (tmp_path / "data" / "live" / "orders.jsonl").exists()


def test_stale_root_orders_plus_data_live_book_refuses_to_start(tmp_path: Path):
    _write(tmp_path / "orders.jsonl", "LEGACY_ORDER\n")
    _write(tmp_path / "data" / "live" / "arb_state.json", '{"ledger": {"cash": "10"}}\n')
    orders_text = (tmp_path / "orders.jsonl").read_text(encoding="utf-8")
    live_text = (tmp_path / "data" / "live" / "arb_state.json").read_text(encoding="utf-8")

    with pytest.raises(AmbiguousLiveStateError, match="orders.jsonl"):
        state_paths(False, tmp_path)

    assert (tmp_path / "orders.jsonl").read_text(encoding="utf-8") == orders_text
    assert (tmp_path / "data" / "live" / "arb_state.json").read_text(encoding="utf-8") == live_text


def test_dry_run_uses_data_dry_run_even_when_live_state_conflicts(tmp_path: Path):
    _write(tmp_path / "arb_state.json", '{"ledger": {"cash": "999"}}\n')
    _write(tmp_path / "orders.jsonl", "LEGACY_ORDER\n")
    _write(tmp_path / "risk_state.json", "{}\n")
    _write(tmp_path / "data" / "live" / "arb_state.json", '{"ledger": {"cash": "10"}}\n')
    root_text = (tmp_path / "arb_state.json").read_text(encoding="utf-8")
    live_text = (tmp_path / "data" / "live" / "arb_state.json").read_text(encoding="utf-8")

    dry = state_paths(True, tmp_path)
    assert dry.data_dir == tmp_path.resolve() / "data" / "dry_run"
    assert dry.arb_state == tmp_path.resolve() / "data" / "dry_run" / "arb_state.json"
    assert (tmp_path / "arb_state.json").read_text(encoding="utf-8") == root_text
    assert (tmp_path / "orders.jsonl").read_text(encoding="utf-8") == "LEGACY_ORDER\n"
    assert (tmp_path / "data" / "live" / "arb_state.json").read_text(encoding="utf-8") == live_text


def test_runtime_dry_run_does_not_rewrite_root_live_files(tmp_path: Path, monkeypatch):
    if "dotenv" not in sys.modules:
        fake = ModuleType("dotenv")
        fake.load_dotenv = lambda *a, **k: False
        sys.modules["dotenv"] = fake

    from config import cfg
    from main import Runtime
    from state_io import uninstall_async_print

    _write(tmp_path / "arb_state.json", '{"ledger": {"cash": "999"}}\n')
    _write(tmp_path / "orders.jsonl", "LEGACY_ORDER\n")
    _write(tmp_path / "risk_state.json", '{"daily_opened": 148000}\n')
    root_state = (tmp_path / "arb_state.json").read_text(encoding="utf-8")

    monkeypatch.chdir(tmp_path)
    assert cfg.dry_run is True
    rt = Runtime(run_root=tmp_path)
    try:
        assert rt.paths.data_dir == tmp_path.resolve() / "data" / "dry_run"
        assert Path(rt.strategy.state_path) == tmp_path.resolve() / "data" / "dry_run" / "arb_state.json"
    finally:
        uninstall_async_print()

    assert (tmp_path / "arb_state.json").read_text(encoding="utf-8") == root_state
    assert (tmp_path / "orders.jsonl").read_text(encoding="utf-8") == "LEGACY_ORDER\n"
    assert (tmp_path / "risk_state.json").read_text(encoding="utf-8") == '{"daily_opened": 148000}\n'


def test_main_exits_when_live_state_is_ambiguous(tmp_path: Path, monkeypatch):
    if "dotenv" not in sys.modules:
        fake = ModuleType("dotenv")
        fake.load_dotenv = lambda *a, **k: False
        sys.modules["dotenv"] = fake

    _write(tmp_path / "arb_state.json")
    _write(tmp_path / "data" / "live" / "arb_state.json")
    import main as main_mod

    monkeypatch.setattr(main_mod, "program_dir", lambda: tmp_path.resolve())
    monkeypatch.setattr(main_mod, "acquire_instance_lock", lambda root=None: _DummyLock())
    monkeypatch.setattr(main_mod, "apply_geoblock_result", lambda *a, **k: None)
    monkeypatch.setattr(main_mod, "check_geoblock", lambda: None)
    monkeypatch.setattr(main_mod.cfg, "dry_run", False)

    with pytest.raises(SystemExit) as exc:
        main_mod.main()
    assert exc.value.code == 3
    assert (tmp_path / "arb_state.json").is_file()
    assert (tmp_path / "data" / "live" / "arb_state.json").is_file()


class _DummyLock:
    def release(self) -> None:
        return
