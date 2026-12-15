# Polymarket 套利就绪版（Windows 空跑包）

这是**可实盘的就绪版代码**打包成的 Windows 空跑安装包。默认仍是 `DRY_RUN=true`（模拟成交），
不会下真实单。把 `DRY_RUN` 改成 false 是以后你自己要明确做的决定；本包不会替你打开实盘。

官方服务条款与 geoblock 看的是**人**（居住地/所在地等），不是某一台服务器 IP。
本程序**不实现、不建议**用 VPN 或其它方式绕过地区限制；geoblock 检查失败会闭开
（HTTP 403、空响应、缺少 `blocked` 字段都不算通过）。空跑里的模拟盈亏**不是**可以开实盘的依据。

香港服务器上正在跑的空跑进程与本包无关；本包也不会改动任何远端的 `.env` 或进程。

## 包里有什么

| 路径 | 说明 |
|---|---|
| `main.py` / `arb_strategy.py` / `execution.py` / `risk.py` / … | 就绪版策略与实盘能力代码（默认空跑） |
| `polymarket_arb_paper/` | 保守套利模型（vendored） |
| `.env.example` | 模板：`DRY_RUN=true`，密钥名为空 |
| `scripts/*.ps1` / `*.bat` | Windows 安装、空跑启动、健康检查、停止 |
| `ledger-snapshot-hk-YYYYMMDD-HHMM-shanghai/` | 香港空跑账本的时点快照（只读参考） |
| `tests/` | 本地单元测试 |

**本包不含**：`.env`、`PRIVATE_KEY`、任何私钥十六进制、SSH 密钥、远端 `bot.log`。

## Windows 快速开始（空跑）

需要 **Python 3.11+**（官方 Windows 安装包即可，**不需要 WSL**）。

在资源管理器中进入解压后的 `polymarket-arb-live` 目录，或在 PowerShell 里 `cd` 到该目录后：

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\setup-venv.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run-dry-run.ps1
```

也可以双击 `scripts\setup-venv.bat`，再双击 `scripts\run-dry-run.bat`。

`setup-venv.ps1` 会：

1. 用 Python 3.11+ 创建 `.venv`
2. `pip install -r requirements.txt`
3. 若还没有 `.env`，从 `.env.example` 复制一份（默认 `DRY_RUN=true`，私钥栏为空）
4. 用 `icacls` 把 `.env` 权限收紧为仅当前用户可读写（相当于 Linux 上的 `chmod 600`）

`run-dry-run.ps1` 会：

1. 检查 `.env` 里的 `DRY_RUN`；若不是 true，**拒绝启动**
2. 强制子进程环境变量 `DRY_RUN=true`（防止外部环境残留 false）
3. 以前台方式跑 `python -u main.py`；加 `-Background` 可后台跑并写 `bot.pid`

常用命令：

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\healthcheck.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\stop.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run-dry-run.ps1 -Background
```

私钥请你自己在这台 Windows 上写入本地 `.env`（若以后要做只读实盘检查或另作明确决定开实盘）。
**聊天下发的压缩包不会带密钥。**

## 账本快照

目录 `ledger-snapshot-hk-20261130-2328-shanghai/` 是香港 `/root/polymarket-arb-live/` 在
**2026-11-30 23:28 Asia/Shanghai** 附近抓取的时点快照（详见其中 `SNAPSHOT.txt`）。

- 内容是 **DRY_RUN 模拟账**，不是实盘资金。
- 空跑读写 `data/dry_run/` 下的 `arb_state.json` / `orders.jsonl` / `risk_state.json`，
  **不会自动读取** `ledger-snapshot-*`，也不会改写项目根目录里的实盘账本。
- 若你有意接着那本空跑账往下记，需要你自己把快照文件复制到 `data/dry_run/`（覆盖前请先备份）。

## 架构（与 Linux 就绪版相同）

```
盘口（官方市场 WebSocket 为主，REST 兜底）
  → ArbStrategy（保守模型）
    → RiskManager
      → Executor（dry-run 模拟 / live SDK）
        → Ledger + arb_state.json
实盘路径另接官方用户 WebSocket；DRY_RUN 下不连接用户通道，也不需要私钥。
```

## Windows 上相对 Linux 的改动

- 新增 `scripts\` 下的 PowerShell / BAT 空跑脚本（强制 `DRY_RUN=true`）。
- PowerShell 脚本为 UTF-8 带 BOM（供 Windows PowerShell 5.1 解析中文）；后台空跑的标准输出写入 `dry-run-console.log`，标准错误写入 `dry-run-console.err.log`。
- 状态文件读写统一 UTF-8，避免中文 Windows 默认代码页弄坏 JSON。
- 原子写在 Windows 上若短暂 `PermissionError`，会短重试（不改为原地截断写入）。
- `main.py` 在 Windows 无 `add_signal_handler` 时回退到标准 `signal.signal`；Ctrl+C 仍可停。
- 纸面 collector / healthcheck 的 PID 存活检查在 Windows 上改用 `OpenProcess`
  （`os.kill(pid, 0)` 在 Windows 上会杀进程，不能当探活）。
- 官方 geoblock 用本机 `curl`（Windows 上优先 `curl.exe`）请求 `https://polymarket.com/api/geoblock`，
  无自定义 User-Agent、无代理；失败闭开。缺少 curl 时直接失败，不回退到 urllib。

## 本机跑测建议

```powershell
.\.venv\Scripts\python.exe -m pytest -q
```

空跑跑起来后看 `data/dry_run/` 下的 `arb_state.json`、`orders.jsonl`、`risk_state.json`、`bot.log`。
模拟成交按盘口快照记账，不代表实盘能按同样价格成交。

空跑固定使用 `data/dry_run/`，不会改写项目根目录里的实盘账本。
单实例锁绑定在程序目录（`main.py` 所在目录），不绑定当前工作目录；从同一份代码的不同工作目录启动，也只会抢同一把锁、用同一套账本。
实盘状态按下面规则选择，文件**不会被自动迁移或删除**：

- 只有项目根目录存在实盘状态（`arb_state.json`、`orders.jsonl` 或 `risk_state.json` 任一），就继续用根目录这一套。这是香港当前的布局。
- 只有 `data/live/` 存在实盘状态，则使用 `data/live/`。
- 根目录和 `data/live/` 都像实盘状态时（例如根目录只剩一份旧的 `orders.jsonl`，而 `data/live/arb_state.json` 也已存在），程序拒绝启动，要求人工选择，不会猜测该用哪一套。
- 两边都没有实盘状态时，新的实盘账本写到 `data/live/`。

## 关于「改成实盘」

本包保留了实盘代码路径（CLOB V2、用户通道、成交确认等），但：

1. 默认与空跑脚本都强制 `DRY_RUN=true`
2. 本包**没有**私钥；私钥只能你自己放进这台机器的 `.env`
3. geoblock / 官方条款未明确通过时，程序会拒绝实盘路径
4. 空跑盈亏不是开实盘信号

本文**不是**从中国大陆或某台 VPS 打开实盘的操作指南，也不会教你绕过地区限制。

## 提醒

- 5m/15m 短时市场的结算预言机是 Chainlink，不是交易所现货价。
- 扣费后残余为正的机会很少且转瞬即逝；盘口可见不等于能成交。
- 实盘模式下的 Ledger 是影子账本，真实持仓以链上为准。
