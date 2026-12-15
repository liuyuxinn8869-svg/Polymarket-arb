#!/usr/bin/env bash
# 空跑启动脚本。强制 DRY_RUN=true；若配置会走实盘则拒绝启动。
# 不会下真实单。用法：
#   bash scripts/run-dry-run.sh
#   bash scripts/run-dry-run.sh --background
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
BACKGROUND=0
if [[ "${1:-}" == "--background" || "${1:-}" == "-background" ]]; then
  BACKGROUND=1
fi

read_dotenv_dry_run() {
  local envfile="$ROOT/.env" line key val
  [[ -f "$envfile" ]] || return 0
  # 只读 DRY_RUN 这一行，不打印、不导出其它键。
  while IFS= read -r line || [[ -n "$line" ]]; do
    line="${line%$'\r'}"
    [[ -z "$line" || "$line" == \#* ]] && continue
    key="${line%%=*}"
    val="${line#*=}"
    key="$(echo "$key" | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')"
    if [[ "$key" == "DRY_RUN" ]]; then
      val="$(echo "$val" | sed 's/^[[:space:]]*//;s/[[:space:]]*$//;s/^["'\'']//;s/["'\'']$//')"
      echo "$val"
      return 0
    fi
  done < "$envfile"
}

is_dry_run_true() {
  local v="${1:-}"
  [[ -z "$v" ]] && return 0
  v="$(echo "$v" | tr '[:upper:]' '[:lower:]')"
  case "$v" in
    true|1|yes|on) return 0 ;;
    *) return 1 ;;
  esac
}

file_dry="$(read_dotenv_dry_run || true)"
if ! is_dry_run_true "$file_dry"; then
  echo "拒绝启动：.env 里的 DRY_RUN 不是 true。本脚本只用于空跑，不会帮你打开实盘。" >&2
  exit 2
fi
# 强制子进程为空跑，避免外部环境里残留的 DRY_RUN=false 被 python-dotenv 保留。
export DRY_RUN=true

if [[ -x "$ROOT/.venv/bin/python" ]]; then
  PY="$ROOT/.venv/bin/python"
else
  PY="$(command -v python3 || true)"
fi
if [[ -z "${PY:-}" ]]; then
  echo "未找到 Python。请先运行 bash scripts/setup-venv.sh。" >&2
  exit 2
fi

pid_file="$ROOT/bot.pid"

pid_alive() {
  local p="$1"
  [[ "$p" =~ ^[0-9]+$ ]] || return 1
  kill -0 "$p" 2>/dev/null
}

# 已由本脚本启动的进程
if [[ -f "$pid_file" ]]; then
  old="$(tr -d '[:space:]' < "$pid_file")"
  if pid_alive "$old"; then
    echo "已有空跑进程在运行（PID $old）。先运行 bash scripts/stop.sh。" >&2
    exit 2
  fi
fi

# 工作目录就是本项目、命令行为 main.py 的进程（例如现有手工启动的空跑）
existing=""
for p in /proc/[0-9]*; do
  pid="${p##*/}"
  cwd="$(readlink -f "$p/cwd" 2>/dev/null || true)"
  [[ "$cwd" == "$ROOT" ]] || continue
  cmd="$(tr '\0' ' ' < "$p/cmdline" 2>/dev/null || true)"
  if [[ "$cmd" == *main.py* ]]; then
    existing="$pid"
    break
  fi
done
if [[ -n "$existing" ]]; then
  echo "已有空跑进程在运行（PID $existing，无 bot.pid 或由手工启动）。先运行 bash scripts/stop.sh 或确认该进程后再启动。" >&2
  exit 2
fi

echo "以空跑模式启动（DRY_RUN=true）。工作目录: $ROOT"
echo "不会读取 ledger-snapshot-* 目录，也不会下真实单。"

if [[ "$BACKGROUND" -eq 1 ]]; then
  log="$ROOT/dry-run-console.log"
  errlog="$ROOT/dry-run-console.err.log"
  nohup "$PY" -u "$ROOT/main.py" >>"$log" 2>>"$errlog" &
  echo $! > "$pid_file"
  echo "已在后台启动，PID $(tr -d '[:space:]' < "$pid_file")。标准输出写入 dry-run-console.log，标准错误写入 dry-run-console.err.log。"
  echo "查看状态: bash scripts/healthcheck.sh    停止: bash scripts/stop.sh"
  exit 0
fi

"$PY" -u "$ROOT/main.py" &
echo $! > "$pid_file"
pid="$(tr -d '[:space:]' < "$pid_file")"
trap 'if [[ -f "$pid_file" ]] && [[ "$(tr -d "[:space:]" < "$pid_file")" == "$pid" ]]; then rm -f "$pid_file"; fi' EXIT
wait "$pid"
exit $?
