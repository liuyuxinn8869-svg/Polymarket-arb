#!/usr/bin/env bash
# 建立 Linux 空跑环境：Python 3.11+ 虚拟环境、依赖、.env 权限。
# 不会写入私钥，也不会把 DRY_RUN 设为 false，不会覆盖已有 .env。
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

pick_python() {
  local c
  for c in python3.11 python3 python; do
    if command -v "$c" >/dev/null 2>&1; then
      if "$c" -c 'import sys; raise SystemExit(0 if sys.version_info >= (3, 11) else 3)' 2>/dev/null; then
        echo "$c"
        return 0
      fi
    fi
  done
  return 1
}

if ! PY="$(pick_python)"; then
  echo "需要已安装的 Python 3.11 或更高版本。" >&2
  exit 2
fi

VENV="$ROOT/.venv"
if [[ ! -x "$VENV/bin/python" ]]; then
  echo "创建虚拟环境 $VENV ..."
  "$PY" -m venv "$VENV"
fi

echo "安装依赖..."
"$VENV/bin/python" -m pip install -U pip
"$VENV/bin/python" -m pip install -r "$ROOT/requirements.txt"

if [[ ! -f "$ROOT/.env" ]]; then
  cp "$ROOT/.env.example" "$ROOT/.env"
  chmod 600 "$ROOT/.env"
  echo "已从 .env.example 复制出 .env。默认 DRY_RUN=true，私钥栏为空。"
else
  echo ".env 已存在，未覆盖。"
  chmod 600 "$ROOT/.env" || true
fi

echo
echo "就绪。前台空跑：  bash scripts/run-dry-run.sh"
echo "后台空跑：  bash scripts/run-dry-run.sh --background"
echo "不要把 ledger-snapshot-* 目录里的账本复制到项目根再启动，除非你有意接着那本空跑账往下记。"
