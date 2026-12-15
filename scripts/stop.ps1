# 停止由 run-dry-run.ps1 启动的空跑进程。不碰其它机器上的进程。
[CmdletBinding()]
param()

$ErrorActionPreference = "Stop"
$Root = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$pidFile = Join-Path $Root "bot.pid"

if (-not (Test-Path -LiteralPath $pidFile)) {
    Write-Host "not running (no pid file)"
    exit 0
}

$raw = (Get-Content -LiteralPath $pidFile -Encoding UTF8 | Select-Object -First 1).Trim()
if (-not ($raw -match '^\d+$')) {
    Write-Host "empty or invalid pid file"
    exit 0
}
$procId = [int]$raw
$proc = Get-Process -Id $procId -ErrorAction SilentlyContinue
if (-not $proc) {
    Write-Host "pid $procId not alive"
    Remove-Item -LiteralPath $pidFile -Force -ErrorAction SilentlyContinue
    exit 0
}

$closed = $false
try { $closed = $proc.CloseMainWindow() } catch { $closed = $false }
if ($closed) {
    $proc.WaitForExit(8000) | Out-Null
}
if (-not $proc.HasExited) {
    Stop-Process -Id $procId -ErrorAction SilentlyContinue
    try { $proc.WaitForExit(5000) | Out-Null } catch { }
}
if (-not $proc.HasExited) {
    Write-Error "无法停止 PID $procId"
    exit 1
}
Remove-Item -LiteralPath $pidFile -Force -ErrorAction SilentlyContinue
Write-Host "stopped pid $procId"
