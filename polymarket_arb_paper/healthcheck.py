from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path

from . import paths
from .persist import read_json
from .timeutil import fmt, from_unix, now


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def health(data: Path | None = None) -> dict:
    data = data or paths.DATA
    run = read_json(data / "run.json") or {}
    latest = read_json(data / "latest.json") or {}
    fees = read_json(data / "fee_schedule.json") or {}
    pid_file = data / "collector.pid"
    pid = None
    if pid_file.exists():
        try:
            pid = int(pid_file.read_text().strip())
        except ValueError:
            pid = None
    running = bool(pid and _pid_alive(pid))
    end_unix = int(run.get("end_unix") or 0)
    now_ts = time.time()
    ended = bool(end_unix and now_ts >= end_unix)
    last_eval = latest.get("last_eval_at")
    stale = None
    if last_eval:
        # last_eval is iso
        from datetime import datetime

        try:
            dt = datetime.fromisoformat(last_eval)
            stale = (now() - dt).total_seconds()
        except ValueError:
            stale = None
    return {
        "ok": running or ended,
        "running": running,
        "window_ended": ended,
        "pid": pid if running else None,
        "pid_file": str(pid_file),
        "data_dir": str(data),
        "now_shanghai": fmt(now()),
        "start_shanghai": run.get("start_shanghai"),
        "end_shanghai": run.get("end_shanghai"),
        "seconds_to_end": max(0, int(end_unix - now_ts)) if end_unix else None,
        "mode": latest.get("mode"),
        "last_eval_at": last_eval,
        "last_eval_age_sec": stale,
        "n_eval": latest.get("n_eval"),
        "n_snapshots": latest.get("n_snapshots"),
        "n_opportunities": latest.get("n_opportunities"),
        "ws_connected": latest.get("ws_connected"),
        "last_error": latest.get("last_error"),
        "n_markets": (latest.get("coverage") or {}).get("n_markets") or len(latest.get("markets") or []),
        "coverage": latest.get("coverage"),
        "ledgers": latest.get("ledgers"),
        "fee_recorded_at": fees.get("recorded_at_shanghai") or fees.get("recorded_at"),
        "run": run,
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Health check for the paper arb collector")
    p.add_argument("--data-dir", default=str(paths.DATA))
    args = p.parse_args(argv)
    report = health(Path(args.data_dir))
    print(json.dumps(report, indent=2, default=str))
    if report["window_ended"] and not report["running"]:
        return 0
    if report["running"]:
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
