"""Single-instance lock for one program directory.

A second start must refuse and exit; it must not kill the process that
already holds the lock. The lock lives in the program directory (not in
the dry-run / live data dirs) so two modes cannot run against one tree.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path


LOCK_NAME = ".instance.lock"


class InstanceLock:
    """Advisory exclusive lock held for the lifetime of this object / process."""

    def __init__(self, path: Path | str):
        self.path = Path(path)
        self._fh = None

    def acquire(self) -> bool:
        """Return True if this process now holds the lock, False if another instance does."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fh = open(self.path, "a+", encoding="utf-8")
        try:
            if os.name == "nt":
                import msvcrt

                fh.seek(0)
                msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            fh.close()
            return False
        try:
            fh.seek(0)
            fh.truncate()
            fh.write(str(os.getpid()))
            fh.flush()
        except OSError:
            # Still treat the lock as held; PID is best-effort metadata.
            pass
        self._fh = fh
        return True

    def release(self) -> None:
        fh = self._fh
        self._fh = None
        if fh is None:
            return
        try:
            if os.name == "nt":
                import msvcrt

                try:
                    fh.seek(0)
                    msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
            else:
                import fcntl

                try:
                    fcntl.flock(fh, fcntl.LOCK_UN)
                except OSError:
                    pass
        finally:
            try:
                fh.close()
            except OSError:
                pass

    def __enter__(self):
        if not self.acquire():
            raise RuntimeError(f"instance lock already held: {self.path}")
        return self

    def __exit__(self, *exc):
        self.release()
        return False


def _default_root() -> Path:
    # Lazy import so tests can patch run_paths.program_dir.
    from run_paths import program_dir

    return program_dir()


def lock_path(root: Path | str | None = None) -> Path:
    """Lock file for this program tree: `{program_dir}/.instance.lock`, not cwd."""
    if root is not None and Path(root).suffix == ".lock":
        return Path(root)
    base = Path(root) if root is not None else _default_root()
    try:
        base = base.resolve()
    except OSError:
        pass
    return base / LOCK_NAME


def acquire_instance_lock(root: Path | str | None = None) -> InstanceLock | None:
    """Try to lock `{root}/.instance.lock`. Returns the lock, or None if already held.

    When *root* is omitted, the lock is bound to the program directory, so the
    same tree started from two working directories cannot take two locks.
    """
    path = lock_path(root)
    lock = InstanceLock(path)
    if lock.acquire():
        return lock
    return None


def refuse_if_locked(root: Path | str | None = None) -> InstanceLock:
    """Acquire the lock or print a short message and exit with code 2."""
    lock = acquire_instance_lock(root)
    if lock is None:
        path = lock_path(root)
        print(f"已有实例在同一目录运行（锁文件 {path}）。本次启动已拒绝，没有结束已有进程。")
        sys.exit(2)
    return lock
