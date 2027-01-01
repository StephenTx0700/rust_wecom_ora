# Run a prebuilt release package or source build. Daemon startup requires
# a verified local management endpoint. -Restart first drains the exact instance.
param(
    [switch]$Daemon,
    [switch]$Restart,
    [ValidateRange(1,86400)][int]$StopTimeoutSec=90,
    [ValidateRange(1,86400)][int]$StartTimeoutSec=30,
    [string]$ConfigPath="",
    [string]$AdminFile="",
    [string]$BinaryPath=""
)
$ErrorActionPreference="Stop"
$Root=Split-Path -Parent $PSScriptRoot
. (Join-Path $PSScriptRoot 'bridge-common.ps1')
$Cfg=Get-BridgeConfigPath $Root $ConfigPath
$Bin=$null
$candidates=if ($BinaryPath) { @([IO.Path]::GetFullPath($BinaryPath)) } else {
    @((Join-Path $Root 'wecom-orca-bridge.exe'),(Join-Path $Root 'target\release\wecom-orca-bridge.exe'),
      (Join-Path $env:USERPROFILE '.wecom-orca-bridge\bin\wecom-orca-bridge.exe'))
}
foreach ($candidate in $candidates) {
    if (Test-Path -LiteralPath $candidate -PathType Leaf) { $Bin=$candidate; break }
}
if (-not $Bin) { throw "Missing bridge executable. Extract the release package or run scripts\deploy.ps1 in a source checkout." }
if (-not (Test-Path -LiteralPath $Cfg)) {
    $example=Join-Path $Root 'config.example.toml'
    if (-not (Test-Path -LiteralPath $example)) { throw 'Missing config.example.toml.' }
    Copy-Item -LiteralPath $example -Destination $Cfg
}
if ($Restart) {
    & (Join-Path $PSScriptRoot 'stop.ps1') -ConfigPath $Cfg -AdminFile $AdminFile -TimeoutSec $StopTimeoutSec
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    $Daemon=$true
}
$existing=Find-BridgeDiscovery $Cfg $AdminFile
if ($existing -and (Get-BridgeMetrics $existing)) {
    Write-Host "==> Bridge already running (PID $($existing.Process.Id)); no second instance started."
    exit 0
}
if (@(Get-BridgeProcesses).Count -gt 0) {
    Write-Host '[ERROR] Another or unverified bridge process exists; refusing to create a second instance.' -ForegroundColor Red
    exit 1
}
$DataDir=Join-Path (Split-Path -Parent $Cfg) 'data'
New-Item -ItemType Directory -Force -Path $DataDir | Out-Null
if (-not $Daemon) {
    & $Bin --config $Cfg
    exit $LASTEXITCODE
}
$PidFile=Join-Path $DataDir 'bridge.pid'
$LogFile=Join-Path $DataDir 'bridge.log'
$ErrLog=Join-Path $DataDir 'bridge.err.log'
$arguments='--config "{0}" --log-file "{1}"' -f $Cfg,$LogFile
$proc=Start-Process -FilePath $Bin -ArgumentList $arguments -WorkingDirectory (Split-Path -Parent $Cfg) -WindowStyle Hidden -PassThru -RedirectStandardError $ErrLog
$proc.Id | Out-File -LiteralPath $PidFile -Encoding ascii
$healthy=Wait-BridgeHealthy $Cfg $AdminFile $proc $StartTimeoutSec
if (-not $healthy) {
    Write-Host "[ERROR] Process PID $($proc.Id) did not become the authenticated admin instance; inspect $LogFile. Not automatically killed." -ForegroundColor Red
    exit 1
}
Write-Host "==> Bridge ready (PID $($proc.Id), log $LogFile)." -ForegroundColor Green
try {
    $record=$healthy.Record
    $doctor=Invoke-RestMethod -Method Get -Uri "$($record.url.TrimEnd('/'))/api/doctor" -Headers @{ 'X-Admin-Token'=[string]$record.token } -TimeoutSec 30 -MaximumRedirection 0
    $cli=$doctor.checks | Where-Object { $_.id -eq 'orca_cli' } | Select-Object -First 1
    if ($cli -and $cli.status -eq 'ok') { Write-Host '  - Orca reachable.' -ForegroundColor Green }
    else { Write-Host '[WARN] Orca reachability not verified; inspect Doctor and logs before live traffic.' -ForegroundColor Yellow }
} catch { Write-Host '[WARN] Doctor unavailable; management startup was verified, not Orca connectivity.' -ForegroundColor Yellow }
exit 0
