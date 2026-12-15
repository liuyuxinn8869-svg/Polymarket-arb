#!/usr/bin/env bash
# 停止由 run-dry-run.sh 启动的空跑进程，或本项目目录下手工启动的 main.py。
# 先发 SIGTERM，等几秒后再 SIGKILL。不碰其它机器、其它目录上的进程。
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
pid_file="$ROOT/bot.pid"
pid=""

if [[ -f "$pid_file" ]]; then
  raw="$(tr -d '[:space:]' < "$pid_file")"
  if [[ "$raw" =~ ^[0-9]+$ ]]; then
    pid="$raw"
  fi
fi

if [[ -z "$pid" ]]; then
  for p in /proc/[0-9]*; do
    pr="${p##*/}"
    cwd="$(readlink -f "$p/cwd" 2>/dev/null || true)"
    [[ "$cwd" == "$ROOT" ]] || continue
    cmd="$(tr '\0' ' ' < "$p/cmdline" 2>/dev/null || true)"
    if [[ "$cmd" == *main.py* ]]; then
      pid="$pr"
      break
    fi
  done
fi

if [[ -z "$pid" ]]; then
  echo "not running (no pid file and no main.py in this directory)"
  exit 0
fi

# 僵尸进程（已退出但父进程尚未回收）不算存活。
proc_state() {
  # /proc/<pid>/stat: "pid (comm) state ..."；comm 里可能有空格，取最后一个 ")" 之后的字段。
  local stat rest
  stat="$(cat "/proc/$1/stat" 2>/dev/null || true)"
  rest="${stat##*) }"
  printf '%s' "${rest%% *}"
}
pid_alive() {
  kill -0 "$1" 2>/dev/null || return 1
  [[ "$(proc_state "$1")" != "Z" ]]
}

if ! pid_alive "$pid"; then
  echo "pid $pid not alive"
  rm -f "$pid_file"
  exit 0
fi

# 核验 PID 身份：必须是本项目目录下运行的 main.py。bot.pid 可能是陈旧的，
# PID 被系统复用后可能指向无关进程；不匹配就拒绝发信号。
pid_cwd="$(readlink -f "/proc/$pid/cwd" 2>/dev/null || true)"
pid_cmd="$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)"
pid_is_ours=true
pid_why=""
if [[ "$pid_cwd" != "$ROOT" ]]; then
  pid_is_ours=false
  pid_why="工作目录不是本项目目录"
fi
cmd_has_main=false
for arg in $pid_cmd; do
  base="${arg##*/}"
  if [[ "$base" == "main.py" ]]; then
    cmd_has_main=true
    break
  fi
done
if [[ "$cmd_has_main" != "true" ]]; then
  pid_is_ours=false
  if [[ -n "$pid_why" ]]; then
    pid_why="$pid_why；"
  fi
  pid_why="${pid_why}命令行不含 main.py"
fi
if [[ "$pid_is_ours" != "true" ]]; then
  echo "拒绝停止：PID $pid 不是本项目目录（$ROOT）下的 main.py（${pid_why}）。没有向该进程发送任何信号，bot.pid 保留未删。" >&2
  exit 3
fi

kill -TERM "$pid" 2>/dev/null || true
for _ in 1 2 3 4 5 6 7 8; do
  if ! pid_alive "$pid"; then
    rm -f "$pid_file"
    echo "stopped pid $pid"
    exit 0
  fi
  sleep 1
done
kill -KILL "$pid" 2>/dev/null || true
sleep 1
if pid_alive "$pid"; then
  echo "无法停止 PID $pid" >&2
  exit 1
fi
rm -f "$pid_file"
echo "stopped pid $pid"
