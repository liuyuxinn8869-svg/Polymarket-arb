# 查看本机空跑是否在跑，以及项目根下的账本摘要（若有）。
# 不会去读 .env 里的密钥，也不会去读 ledger-snapshot-*（那是只读快照）。
[CmdletBinding()]
param()

$ErrorActionPreference = "Stop"
$Root = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$pidFile = Join-Path $Root "bot.pid"
$out = [ordered]@{
    now_shanghai = (Get-Date).ToString("yyyy-MM-dd HH:mm:ss") + " Asia/Shanghai"
    root = $Root
    running = $false
    pid = $null
}

if (Test-Path -LiteralPath $pidFile) {
    $raw = (Get-Content -LiteralPath $pidFile -Encoding UTF8 | Select-Object -First 1).Trim()
    if ($raw -match '^\d+$') {
        $procId = [int]$raw
        $out.pid = $procId
        $proc = Get-Process -Id $procId -ErrorAction SilentlyContinue
        if ($proc) { $out.running = $true }
    }
}

$dryDir = Join-Path $Root "data\dry_run"
$state = Join-Path $dryDir "arb_state.json"
$out.data_dir = $dryDir
$out.has_arb_state = Test-Path -LiteralPath $state
$out.has_orders = Test-Path -LiteralPath (Join-Path $dryDir "orders.jsonl")
$out.has_risk_state = Test-Path -LiteralPath (Join-Path $dryDir "risk_state.json")
$out.has_legacy_root_state = Test-Path -LiteralPath (Join-Path $Root "arb_state.json")
$out.has_live_data_dir = Test-Path -LiteralPath (Join-Path $Root "data\live")
# 若模式目录还没有账本，只报告根目录遗留文件是否存在，不把它们当成当前空跑账本读取。
if ($out.has_arb_state) {
    try {
        $d = Get-Content -LiteralPath $state -Raw -Encoding UTF8 | ConvertFrom-Json
        $led = $d.ledger
        $nPos = 0
        $nPend = 0
        if ($null -ne $led.positions) {
            $nPos = @($led.positions.PSObject.Properties).Count
        }
        if ($null -ne $d.pending) {
            $nPend = @($d.pending.PSObject.Properties).Count
        }
        $out.ledger = [ordered]@{
            cash = $led.cash
            starting_cash = $led.starting_cash
            realized_pnl = $led.realized_pnl
            fees_paid = $led.fees_paid
            n_positions = $nPos
            n_pending = $nPend
        }
    } catch {
        $out.ledger_error = $_.Exception.Message
    }
}

$out | ConvertTo-Json -Depth 5
if ($out.running) { exit 0 } else { exit 1 }
