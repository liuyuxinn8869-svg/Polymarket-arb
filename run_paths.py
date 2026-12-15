"""Mode-isolated data directories for dry-run vs live.

DRY_RUN and live must not share arb_state.json, orders.jsonl, risk_state.json
or bot.log. Existing files in the program directory are left untouched: this
module never moves, copies, or deletes them.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


DRY_RUN_DIRNAME = "dry_run"
LIVE_DIRNAME = "live"
# A directory looks like live state if any of these exist. arb_state.json is
# the primary book (the Hong Kong desk signal at program root). orders.jsonl
# or risk_state.json alone also count, so a stale leftover cannot silently
# win over, or be ignored beside, a book in the other location.
LIVE_STATE_NAMES = ("arb_state.json", "orders.jsonl", "risk_state.json")


class AmbiguousLiveStateError(RuntimeError):
    """Both the program root and data/live/ look like live state; refuse to guess."""


def program_dir() -> Path:
    """Directory of this ready-version tree (where main.py lives), not cwd."""
    return Path(__file__).resolve().parent


def _resolve_base(root: Path | str | None = None) -> Path:
    base = Path(root) if root is not None else program_dir()
    try:
        return base.resolve()
    except OSError:
        return base


@dataclass(frozen=True)
class RunPaths:
    root: Path
    dry_run: bool
    data_dir: Path
    arb_state: Path
    orders: Path
    risk_state: Path
    bot_log: Path


def mode_dirname(dry_run: bool) -> str:
    return DRY_RUN_DIRNAME if dry_run else LIVE_DIRNAME


def mode_data_dir(dry_run: bool, root: Path | str | None = None) -> Path:
    return _resolve_base(root) / "data" / mode_dirname(dry_run)


def live_state_files(directory: Path | str) -> list[Path]:
    """Return which live-state files exist in *directory*, in stable order."""
    base = Path(directory)
    found: list[Path] = []
    for name in LIVE_STATE_NAMES:
        path = base / name
        if path.exists():
            found.append(path)
    return found


def live_state_present(directory: Path | str) -> bool:
    """True if *directory* looks like live state.

    Any of arb_state.json, orders.jsonl, or risk_state.json is enough.
    A root-only arb_state.json is live state at root (Hong Kong layout).
    A lone stale orders.jsonl at root also counts, so that leftover plus
    an existing data/live/arb_state.json is a conflict and must refuse,
    instead of letting the leftover force the root book.
    """
    return bool(live_state_files(directory))


def _under(data_dir: Path, base: Path, dry_run: bool) -> RunPaths:
    return RunPaths(
        root=base,
        dry_run=bool(dry_run),
        data_dir=data_dir,
        arb_state=data_dir / "arb_state.json",
        orders=data_dir / "orders.jsonl",
        risk_state=data_dir / "risk_state.json",
        bot_log=data_dir / "bot.log",
    )


def state_paths(dry_run: bool, root: Path | str | None = None) -> RunPaths:
    """Resolve state-file paths for this process.

    Paths are anchored at the program directory (or an explicit *root*),
    not at the current working directory. Starting the same tree from two
    working directories therefore uses one lock and one book.

    Dry-run always uses `data/dry_run/` and will not rewrite root live files.

    Live mode:
    - If only the program root looks like live state (any of arb_state.json,
      orders.jsonl, risk_state.json), keep using the root book. This is the
      Hong Kong desk layout; do not open an empty data/live/ book instead.
    - If only `data/live/` looks like live state, use `data/live/`.
    - If both look like live state, raise AmbiguousLiveStateError and refuse
      to start. Do not guess, and do not move or copy either book.
    - If neither looks like live state, new live files go under `data/live/`.
    """
    base = _resolve_base(root)
    if dry_run:
        return _under(base / "data" / DRY_RUN_DIRNAME, base, True)

    live_dir = base / "data" / LIVE_DIRNAME
    root_files = live_state_files(base)
    live_files = live_state_files(live_dir)
    if root_files and live_files:
        root_names = ", ".join(path.name for path in root_files)
        live_names = ", ".join(path.name for path in live_files)
        raise AmbiguousLiveStateError(
            "根目录与 data/live/ 都存在实盘状态文件，无法判断该用哪一套账本。"
            "本次启动已拒绝，没有迁移或改写任何账本。请人工确认后只保留一套，再启动。"
            f" 根目录（{base}）: {root_names}；data/live/（{live_dir}）: {live_names}。"
        )
    if root_files:
        return RunPaths(
            root=base,
            dry_run=False,
            data_dir=base,
            arb_state=base / "arb_state.json",
            orders=base / "orders.jsonl",
            risk_state=base / "risk_state.json",
            bot_log=base / "bot.log",
        )
    return _under(live_dir, base, False)


class FileAppendStream:
    """Open-append-close writer used to tee program logs into bot.log."""

    def __init__(self, path: Path | str):
        self.path = Path(path)

    def write(self, text: str) -> None:
        if not text:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(text)

    def flush(self) -> None:
        return


class TeeStream:
    def __init__(self, *streams):
        self._streams = streams

    def write(self, text: str) -> None:
        for stream in self._streams:
            try:
                stream.write(text)
            except Exception:
                pass
        for stream in self._streams:
            try:
                flush = getattr(stream, "flush", None)
                if callable(flush):
                    flush()
            except Exception:
                pass

    def flush(self) -> None:
        for stream in self._streams:
            try:
                flush = getattr(stream, "flush", None)
                if callable(flush):
                    flush()
            except Exception:
                pass
