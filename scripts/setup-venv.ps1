# 建立 Windows 空跑环境：Python 3.11+ 虚拟环境、依赖、.env 权限。
# 不会写入私钥，也不会把 DRY_RUN 设为 false。
[CmdletBinding()]
param()

$ErrorActionPreference = "Stop"
$Root = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Set-Location $Root

function Get-PyLauncher {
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
            return $attempt
        }
    }
    return $null
}

$py = Get-PyLauncher
if (-not $py) {
    Write-Error "需要已安装的 Python 3.11 或更高版本（建议从 https://www.python.org/downloads/windows/ 安装，并勾选 Add python.exe to PATH）。不需要 WSL。"
    exit 2
}

$venv = Join-Path $Root ".venv"
if (-not (Test-Path (Join-Path $venv "Scripts\python.exe"))) {
    Write-Host "创建虚拟环境 $venv ..."
    & $py.Exe @($py.Prefix + @("-m", "venv", $venv))
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

$venvPy = Join-Path $venv "Scripts\python.exe"
Write-Host "安装依赖..."
& $venvPy -m pip install -U pip
& $venvPy -m pip install -r (Join-Path $Root "requirements.txt")
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

$example = Join-Path $Root ".env.example"
$envFile = Join-Path $Root ".env"
if (-not (Test-Path -LiteralPath $envFile)) {
    Copy-Item -LiteralPath $example -Destination $envFile
    Write-Host "已从 .env.example 复制出 .env。默认 DRY_RUN=true，私钥栏为空。"
    Write-Host "若以后要在这台电脑跑实盘（需另作明确决定），请你自己把私钥写进这台机器上的 .env；本安装包不含密钥。"
} else {
    Write-Host ".env 已存在，未覆盖。"
}

$user = if ($env:USERDOMAIN) { "$env:USERDOMAIN\$env:USERNAME" } else { $env:USERNAME }
Write-Host "用 icacls 把 .env 权限收紧为仅当前用户可读写（相当于 chmod 600）..."
icacls $envFile /inheritance:r /grant:r "${user}:(R,W)" | Out-Host

Write-Host ""
Write-Host "就绪。前台空跑：  powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run-dry-run.ps1"
Write-Host "不要把 ledger-snapshot-* 目录里的账本复制到项目根再启动，除非你有意接着那本空跑账往下记。"
