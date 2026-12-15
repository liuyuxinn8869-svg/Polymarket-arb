from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from typing import Any

from .timeutil import iso, now


def atomic_write_text(path: Path, text: str) -> None:
    """Write text by renaming a uniquely named temp file into place.

    Concurrent writers must not share a fixed ``*.tmp`` path, or one can
    replace the temp file out from under the other (FileNotFoundError).
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "w") as f:
            f.write(text)
        tmp.replace(path)
    except Exception:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise


def write_json(path: Path, payload: Any) -> None:
    atomic_write_text(path, json.dumps(payload, indent=2, default=str) + "\n")


def append_jsonl(path: Path, row: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if "recorded_at" not in row:
        row = {"recorded_at": iso(now()), **row}
    with path.open("a") as f:
        f.write(json.dumps(row, default=str) + "\n")


def read_json(path: Path, default: Any = None) -> Any:
    if not path.exists():
        return default
    return json.loads(path.read_text())
