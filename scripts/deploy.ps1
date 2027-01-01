# ============================================================================
# wecom-orca-bridge one-click deploy (bridge + plugin) - Windows PowerShell
#
# Usage:
#   powershell -ExecutionPolicy Bypass -File scripts\deploy.ps1
#   powershell -ExecutionPolicy Bypass -File scripts\deploy.ps1 -SkipPlugin
#   powershell -ExecutionPolicy Bypass -File scripts\deploy.ps1 -Start
#   powershell -ExecutionPolicy Bypass -File scripts\deploy.ps1 -Restart   # upgrade: build staged -> graceful stop -> replace -> start
#
# Notes: prefers system Rust/MSVC. If using the portable no-admin toolchain
# (rustup-init + winlibs MinGW, see BUILD.md section 3.3), the script adds the
# user-level cargo / gcc directories to PATH automatically.
#
# Upgrade rule: NEVER hard-kill a running bridge (Stop-Process / taskkill drops
# in-flight replies and leaves orphan bubbles). Always stop it through
# scripts\stop.ps1 (POST /api/shutdown, token from data\admin.json), or just
# use -Restart which does it after a successful separate build.
# ============================================================================
param(
    [switch]$SkipPlugin,
    [string]$Approve = "",
    [switch]$Start,
    [switch]$Restart,
    [ValidateRange(1,86400)][int]$StopTimeoutSec = 90,
    [ValidateRange(1,86400)][int]$StartTimeoutSec = 30,
    [string]$ConfigPath = "",
    [string]$AdminFile = ""
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

Write-Host "==> wecom-orca-bridge one-click deploy (Windows)" -ForegroundColor Cyan

if (-not (Test-Path -LiteralPath (Join-Path $Root 'Cargo.toml'))) {
    throw "Source checkout required for deploy.ps1. A downloaded Release uses scripts\start.ps1."
}
. (Join-Path $PSScriptRoot 'bridge-common.ps1')
$Cfg=Get-BridgeConfigPath $Root $ConfigPath

# ---------------------------------------------------------------------------
# 1. Locate cargo (PATH first, then portable install dir)
# ---------------------------------------------------------------------------
$cargoCmd = Get-Command cargo -ErrorAction SilentlyContinue
if (-not $cargoCmd) {
    $portableCargo = Join-Path $env:USERPROFILE ".cargo\bin\cargo.exe"
    if (Test-Path $portableCargo) {
        $env:PATH = (Split-Path $portableCargo) + ";" + $env:PATH
        Write-Host "  - using portable cargo: $portableCargo"
    } else {
        Write-Host "[ERROR] cargo not found. Install Rust (https://rustup.rs) or use the portable toolchain (BUILD.md 3.3)." -ForegroundColor Red
        exit 1
    }
}

# ---------------------------------------------------------------------------
# 2. Configure C compiler (only force gcc/g++ for *-gnu toolchains)
# ---------------------------------------------------------------------------
$rustcHost = ""
try {
    $hostLine = (rustc -vV 2>$null | Select-String -Pattern '^host:\s*(.+)$' | Select-Object -First 1)
    if ($hostLine) {
        $rustcHost = $hostLine.Matches[0].Groups[1].Value.Trim()
    }
} catch {}

if ($rustcHost -like "*msvc*") {
    Write-Host "  - detected MSVC toolchain ($rustcHost), using default MSVC compiler"
} else {
    $gccCmd = Get-Command gcc -ErrorAction SilentlyContinue
    if (-not $gccCmd) {
        $portableGcc = Join-Path $env:USERPROFILE ".workbuddy\toolchains\minGW64\mingw64\bin\gcc.exe"
        if (Test-Path $portableGcc) {
            $env:PATH = (Split-Path $portableGcc) + ";" + $env:PATH
            Write-Host "  - using portable MinGW gcc: $portableGcc"
            $gccCmd = Get-Command gcc -ErrorAction SilentlyContinue
        } elseif ($rustcHost -like "*gnu*") {
            Write-Host "[ERROR] gcc not found for GNU toolchain ($rustcHost). Install winlibs MinGW (BUILD.md 3.3) or switch to MSVC." -ForegroundColor Red
            exit 1
        }
    }
    if ($gccCmd -and ($rustcHost -like "*gnu*" -or -not $rustcHost)) {
        $env:CC = "gcc"
        $env:CXX = "g++"
    }
}

# ---------------------------------------------------------------------------
# 3. Build bridge (default, no --features gui)
# ---------------------------------------------------------------------------
$BuildDir=Join-Path $Root 'target\deploy'
Write-Host "==> Building candidate in $BuildDir (running binary is untouched)..." -ForegroundColor Cyan
cargo build --release --locked --target-dir $BuildDir
if ($LASTEXITCODE -ne 0) { throw "Candidate build failed ($LASTEXITCODE); old bridge has not been stopped." }
$Candidate=Join-Path $BuildDir 'release\wecom-orca-bridge.exe'
if (-not (Test-Path -LiteralPath $Candidate -PathType Leaf)) { throw 'Candidate executable missing; old bridge untouched.' }
$CandidateHash=(Get-FileHash -LiteralPath $Candidate -Algorithm SHA256).Hash
Write-Host "  - Candidate SHA256: $CandidateHash"
$Bin=Join-Path $Root 'target\release\wecom-orca-bridge.exe'
$Backup="$Bin.previous"
$DestDir=Split-Path -Parent $Bin
New-Item -ItemType Directory -Force -Path $DestDir | Out-Null
$Stage=Join-Path $DestDir ('.bridge-'+[guid]::NewGuid().ToString('N')+'.tmp')
Copy-Item -LiteralPath $Candidate -Destination $Stage
if ((Get-FileHash -LiteralPath $Stage -Algorithm SHA256).Hash -ne $CandidateHash) {
    Remove-Item -LiteralPath $Stage -Force
    throw 'Staging copy hash mismatch; old bridge untouched.'
}
try {
    if (-not (Test-Path -LiteralPath $Cfg)) {
        Copy-Item -LiteralPath (Join-Path $Root 'config.example.toml') -Destination $Cfg
    }
    if ($Restart) {
        $discovery=Find-BridgeDiscovery $Cfg $AdminFile
        if ($discovery) {
            $metrics=Get-BridgeMetrics $discovery
            if (-not $metrics -or $null -eq $metrics.in_flight_turns -or [int]$metrics.in_flight_turns -gt 0) {
                throw 'Bridge has active work or idle status cannot be verified. Candidate retained; wait for idle and retry.'
            }
        }
        & (Join-Path $PSScriptRoot 'stop.ps1') -ConfigPath $Cfg -AdminFile $AdminFile -TimeoutSec $StopTimeoutSec
        if ($LASTEXITCODE -ne 0) { throw 'Graceful stop failed; current binary unchanged.' }
        $Start=$true
    }
    if (@(Get-BridgeProcesses).Count -gt 0) {
        throw 'Bridge is still running or another instance exists; candidate retained, installed binary unchanged. Retry -Restart after idle.'
    }
    if (Test-Path -LiteralPath $Bin) {
        [IO.File]::Replace($Stage,$Bin,$Backup,$true)
        Write-Host "  - Previous executable retained: $Backup"
    } else {
        [IO.File]::Move($Stage,$Bin)
    }
    if ((Get-FileHash -LiteralPath $Bin -Algorithm SHA256).Hash -ne $CandidateHash) {
        throw 'Installed executable hash differs; do not start. Restore previous binary manually if appropriate.'
    }
} finally {
    if (Test-Path -LiteralPath $Stage) { Remove-Item -LiteralPath $Stage -Force }
}

# ---------------------------------------------------------------------------
# 5. Install Orca plugin panel
# ---------------------------------------------------------------------------
$PluginDir = Join-Path $Root "orca-plugin"
if ($SkipPlugin) {
    Write-Host "==> skipping plugin install (-SkipPlugin)"
} elseif (Get-Command orca -ErrorAction SilentlyContinue) {
    Write-Host "==> installing Orca plugin panel..." -ForegroundColor Cyan
    if ($Approve) {
        & orca plugin install $PluginDir --approve $Approve --json
    } else {
        & orca plugin install $PluginDir --json
    }
    if ($LASTEXITCODE -ne 0) {
        Write-Host "  - plugin install returned non-zero. If it says approval_required, re-run with -Approve <fingerprint>, or add the folder manually in Orca Settings -> Plugins: $PluginDir" -ForegroundColor Yellow
    } else {
        Write-Host "  - plugin installed (open: orca plugin open stephentx0700.wecom-orca-bridge --panel wecom-bridge)"
    }
} else {
    Write-Host "==> orca CLI not found, skipping plugin install. Add manually in Orca Settings -> Plugins: $PluginDir"
}

# ---------------------------------------------------------------------------
# 6. (optional) start bridge in background
# ---------------------------------------------------------------------------
if ($Start) {
    & (Join-Path $PSScriptRoot 'start.ps1') -Daemon -BinaryPath $Bin -ConfigPath $Cfg -AdminFile $AdminFile -StartTimeoutSec $StartTimeoutSec
    if ($LASTEXITCODE -ne 0) {
        if (@(Get-BridgeProcesses).Count -eq 0 -and (Test-Path -LiteralPath $Backup)) {
            # Restore only the previous binary; database/config may have been
            # migrated so never auto-start the old release.
            $Failed="$Bin.failed"
            [IO.File]::Replace($Backup,$Bin,$Failed,$true)
            Write-Host "Previous binary restored (not started); failed candidate at $Failed." -ForegroundColor Yellow
        }
        throw "New bridge did not pass startup health checks. Inspect logs; no database or configuration rollback was performed."
    }
}

# ---------------------------------------------------------------------------
# 7. Done
# ---------------------------------------------------------------------------
Write-Host ""
Write-Host "==> deploy done" -ForegroundColor Green
Write-Host ""
if (-not $Start) {
    Write-Host "Start the bridge:"
    Write-Host "  & `"$Bin`" `"$(Join-Path $Root 'config.toml')`""
}
Write-Host "Stop background bridge (graceful, drains in-flight replies):"
Write-Host "  powershell -ExecutionPolicy Bypass -File scripts\stop.ps1"
Write-Host "  (reads data\admin.json -> POST /api/shutdown with X-Admin-Token; never Stop-Process/taskkill)"
Write-Host "Upgrade in one step: powershell -ExecutionPolicy Bypass -File scripts\deploy.ps1 -Restart"
Write-Host "View logs: Get-Content data\bridge.log -Wait"
Write-Host ""
Write-Host "First run opens the setup wizard (scan to bind WeCom bot + detect Orca)."
Write-Host "Open panel: orca plugin open stephentx0700.wecom-orca-bridge --panel wecom-bridge"
Write-Host "Panel includes managed Sidecar controls, one-click Doctor (incl. remote SSH/IPv6/permissions), and redacted diagnostics export."
