#!/usr/bin/env bash
# 查看本机空跑/实盘是否在跑，以及按模式目录策略定位到的账本摘要（若有）。只读。
# 不会去读 .env 里的密钥，也不会去读 ledger-snapshot-*（那是只读快照）。
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
pid_file="$ROOT/bot.pid"
now="$(TZ=Asia/Shanghai date '+%Y-%m-%d %H:%M:%S') Asia/Shanghai"
running=false
pid=""

if [[ -f "$pid_file" ]]; then
  raw="$(tr -d '[:space:]' < "$pid_file")"
  if [[ "$raw" =~ ^[0-9]+$ ]]; then
    pid="$raw"
    if kill -0 "$pid" 2>/dev/null; then
      running=true
    fi
  fi
fi

# 兼容手工启动、尚无 bot.pid 的情况
if [[ "$running" != "true" ]]; then
  for p in /proc/[0-9]*; do
    pr="${p##*/}"
    cwd="$(readlink -f "$p/cwd" 2>/dev/null || true)"
    [[ "$cwd" == "$ROOT" ]] || continue
    cmd="$(tr '\0' ' ' < "$p/cmdline" 2>/dev/null || true)"
    if [[ "$cmd" == *main.py* ]]; then
      pid="$pr"
      if kill -0 "$pid" 2>/dev/null; then
        running=true
      fi
      break
    fi
  done
fi

python3 - "$ROOT" "$now" "$running" "${pid:-}" <<'PY'
import json, sys
from pathlib import Path
root = Path(sys.argv[1])
sys.path.insert(0, str(root))
out = {
    "now_shanghai": sys.argv[2],
    "root": str(root),
    "running": sys.argv[3] == "true",
    "pid": int(sys.argv[4]) if sys.argv[4].isdigit() else None,
}
# 只读：按 run_paths.py 的模式目录策略定位账本（空跑 data/dry_run/；实盘为根目录
# 或 data/live/）。根目录与 data/live/ 都有实盘状态时不猜，只报告冲突。不写任何账本。
state = None
try:
    from config import cfg
    from run_paths import AmbiguousLiveStateError, state_paths
    dry = bool(cfg.dry_run)
    out["mode"] = "dry_run" if dry else "live"
    try:
        paths = state_paths(dry, root)
    except AmbiguousLiveStateError as e:
        out["state_dir_conflict"] = str(e)
    else:
        state = paths.arb_state
        out["data_dir"] = str(paths.data_dir)
except Exception as e:  # noqa: BLE001
    out["path_policy_error"] = f"{type(e).__name__}: {e}"
if state is not None:
    out["arb_state_path"] = str(state)
    out["has_arb_state"] = state.exists()
    out["has_orders"] = state.with_name("orders.jsonl").exists()
    out["has_risk_state"] = state.with_name("risk_state.json").exists()
out["has_legacy_root_state"] = (root / "arb_state.json").exists()
out["has_live_data_dir_state"] = (root / "data" / "live" / "arb_state.json").exists()
out["has_dry_run_data_dir_state"] = (root / "data" / "dry_run" / "arb_state.json").exists()
if state is not None and state.exists():
    try:
        d = json.loads(state.read_text(encoding="utf-8"))
        led = d.get("ledger") or {}
        positions = led.get("positions") or {}
        pending = d.get("pending") or {}
        out["ledger"] = {
            "cash": led.get("cash"),
            "starting_cash": led.get("starting_cash"),
            "realized_pnl": led.get("realized_pnl"),
            "fees_paid": led.get("fees_paid"),
            "n_positions": len(positions) if isinstance(positions, dict) else None,
            "n_pending": len(pending) if isinstance(pending, dict) else None,
        }
    except Exception as e:
        out["ledger_error"] = str(e)
print(json.dumps(out, ensure_ascii=False, indent=2))
sys.exit(0 if out["running"] else 1)
PY
