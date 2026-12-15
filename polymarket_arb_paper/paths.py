from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
ACCEPTANCE = DATA / "acceptance"
LOGS = DATA / "logs"

PID_FILE = DATA / "collector.pid"
RUN_FILE = DATA / "run.json"
FEE_FILE = DATA / "fee_schedule.json"
FEE_HISTORY = DATA / "fee_schedule_history.jsonl"
STATE_FILE = DATA / "state.json"
LATEST_FILE = DATA / "latest.json"
LEDGER_OPT = DATA / "ledger_optimistic.json"
LEDGER_CON = DATA / "ledger_conservative.json"
SNAPSHOTS = DATA / "snapshots.jsonl"
OPPORTUNITIES = DATA / "opportunities.jsonl"
TRADES = DATA / "trades.jsonl"
HEARTBEATS = DATA / "heartbeats.jsonl"
BOOKS = DATA / "books.jsonl"
ERRORS = DATA / "errors.jsonl"


def ensure_data_dirs(base: Path = DATA) -> None:
    base.mkdir(parents=True, exist_ok=True)
    (base / "logs").mkdir(parents=True, exist_ok=True)
