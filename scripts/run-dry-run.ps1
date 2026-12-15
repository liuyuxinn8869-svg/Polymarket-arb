# 空跑启动脚本。强制 DRY_RUN=true；若配置会走实盘则拒绝启动。
# 不会下真实单。用法：
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run-dry-run.ps1
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run-dry-run.ps1 -Background
[CmdletBinding()]
param(
    [switch]$Background
)

$ErrorActionPreference = "Stop"
$Root = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Set-Location $Root

function Get-DotEnvDryRun {
    $envFile = Join-Path $Root ".env"
    if (-not (Test-Path -LiteralPath $envFile)) {
        return $null
    }
    # 只读 DRY_RUN 这一行，不打印、不导出其它键。
    foreach ($line in Get-Content -LiteralPath $envFile -Encoding UTF8) {
        $trim = $line.Trim()
        if ($trim.Length -eq 0 -or $trim.StartsWith("#")) { continue }
        if ($trim -match '^\s*DRY_RUN\s*=\s*(.*?)\s*$') {
            return $Matches[1].Trim().Trim('"').Trim("'")
        }
    }
    return $null
}

function Test-DryRunTrue([string]$value) {
    if ([string]::IsNullOrWhiteSpace($value)) { return $true }
    $v = $value.Trim().ToLowerInvariant()
    return @("true", "1", "yes", "on").Contains($v)
}

$fileDry = Get-DotEnvDryRun
if (-not (Test-DryRunTrue $fileDry)) {
    Write-Error "拒绝启动：.env 里的 DRY_RUN 不是 true。本脚本只用于空跑，不会帮你打开实盘。"
    exit 2
}

# 强制子进程为空跑，避免外部环境里残留的 DRY_RUN=false 被 python-dotenv 保留（默认不覆盖已有环境变量）。
$env:DRY_RUN = "true"

function Resolve-Python {
    $venvPy = Join-Path $Root ".venv\Scripts\python.exe"
    if (Test-Path -LiteralPath $venvPy) {
        return @{ Exe = $venvPy; Prefix = @() }
    }
    foreach ($attempt in @(
        @{ Exe = "py"; Prefix = @("-3.11") },
        @{ Exe = "py"; Prefix = @("-3") },
        @{ Exe = "python"; Prefix = @() },
        @{ Exe = "python3"; Prefix = @() }
    )) {
        $cmd = Get-Command $attempt.Exe -ErrorAction SilentlyContinue
        if (-not $cmd) { continue }
        & $attempt.Exe @($attempt.Prefix + @("-c", "import sys; raise SystemExit(0 if sys.version_info >= (3, 11) else 3)")) 2>$null | Out-Null
        if ($LASTEXITCODE -eq 0) {
            return @{ Exe = $attempt.Exe; Prefix = $attempt.Prefix }
        }
    }
    return $null
}

$py = Resolve-Python
if (-not $py) {
    Write-Error "未找到 Python 3.11+。请先安装并运行 scripts\setup-venv.ps1。"
    exit 2
}

$pidFile = Join-Path $Root "bot.pid"
if (Test-Path -LiteralPath $pidFile) {
    $old = (Get-Content -LiteralPath $pidFile -Encoding UTF8 | Select-Object -First 1).Trim()
    if ($old -match '^\d+$') {
        $proc = Get-Process -Id ([int]$old) -ErrorAction SilentlyContinue
        if ($proc) {
            Write-Error "已有空跑进程在运行（PID $old）。先运行 scripts\stop.ps1。"
            exit 2
        }
    }
}

Write-Host "以空跑模式启动（DRY_RUN=true）。工作目录: $Root"
Write-Host "不会读取 ledger-snapshot-* 目录，也不会下真实单。"

$mainPy = Join-Path $Root "main.py"
$argList = @()
$argList += $py.Prefix
$argList += @("-u", $mainPy)

if ($Background) {
    $dryDir = Join-Path $Root "data\dry_run"
    New-Item -ItemType Directory -Force -Path $dryDir | Out-Null
    $log = Join-Path $dryDir "dry-run-console.log"
    $errLog = Join-Path $dryDir "dry-run-console.err.log"
    $proc = Start-Process -FilePath $py.Exe -ArgumentList $argList -WorkingDirectory $Root -RedirectStandardOutput $log -RedirectStandardError $errLog -WindowStyle Hidden -PassThru
    Set-Content -LiteralPath $pidFile -Value "$($proc.Id)" -Encoding UTF8
    Write-Host "已在后台启动，PID $($proc.Id)。标准输出写入 data\dry_run\dry-run-console.log，标准错误写入 data\dry_run\dry-run-console.err.log。"
    Write-Host "查看状态: scripts\healthcheck.ps1    停止: scripts\stop.ps1"
    exit 0
}

$proc = Start-Process -FilePath $py.Exe -ArgumentList $argList -WorkingDirectory $Root -NoNewWindow -PassThru
Set-Content -LiteralPath $pidFile -Value "$($proc.Id)" -Encoding UTF8
try {
    Wait-Process -Id $proc.Id
    exit $proc.ExitCode
}
finally {
    if (Test-Path -LiteralPath $pidFile) {
        $written = (Get-Content -LiteralPath $pidFile -Encoding UTF8 | Select-Object -First 1).Trim()
        if ($written -eq [string]$proc.Id) {
            Remove-Item -LiteralPath $pidFile -Force -ErrorAction SilentlyContinue
        }
    }
}
