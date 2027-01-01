# Gracefully stop only the bridge owning the requested configuration.
param(
    [ValidateRange(1,86400)][int]$TimeoutSec=90,
    [switch]$Force,
    [string]$AdminFile="",
    [string]$ConfigPath=""
)
$ErrorActionPreference="Stop"
$Root=Split-Path -Parent $PSScriptRoot
. (Join-Path $PSScriptRoot 'bridge-common.ps1')
$Cfg=Get-BridgeConfigPath $Root $ConfigPath
$discovery=Find-BridgeDiscovery $Cfg $AdminFile
if (-not $discovery) {
    if (@(Get-BridgeProcesses).Count -eq 0) {
        Write-Host "==> No running bridge process found."
        exit 0
    }
    Write-Host '[ERROR] No authenticated discovery for this configuration; another or unverified process is running. Nothing was stopped.' -ForegroundColor Red
    exit 1
}
$proc=$discovery.Process
$record=$discovery.Record
if (-not (Get-BridgeMetrics $discovery)) {
    Write-Host '[ERROR] Discovery endpoint did not confirm the same PID. Nothing was stopped.' -ForegroundColor Red
    exit 1
}
if (-not (Test-ExactProcessAlive $proc)) { exit 0 }
Write-Host "==> Graceful shutdown of bridge PID $($proc.Id) ($Cfg)" -ForegroundColor Cyan
try {
    $resp=Invoke-RestMethod -Method Post -Uri "$($record.url.TrimEnd('/'))/api/shutdown" -Headers @{ 'X-Admin-Token'=[string]$record.token } -TimeoutSec 15 -MaximumRedirection 0
    if (-not $resp.ok) { throw 'Shutdown was not accepted.' }
} catch {
    if (-not (Test-ExactProcessAlive $proc)) { exit 0 }
    Write-Host '[ERROR] Graceful shutdown request failed.' -ForegroundColor Red
    if (-not $Force) { exit 1 }
}
$deadline=(Get-Date).AddSeconds($TimeoutSec)
while ((Get-Date) -lt $deadline) {
    if (-not (Test-ExactProcessAlive $proc)) {
        Write-Host '==> Bridge process exited gracefully.' -ForegroundColor Green
        exit 0
    }
    Start-Sleep -Milliseconds 500
}
if ($Force -and (Test-ExactProcessAlive $proc)) {
    Write-Host "==> Forced stop of verified PID $($proc.Id), no graceful drain." -ForegroundColor Yellow
    Stop-Process -InputObject $proc -Force
    if ($proc.WaitForExit(5000)) { exit 0 }
}
Write-Host "[ERROR] Bridge PID $($proc.Id) still running. Increase -TimeoutSec; upgrade aborted." -ForegroundColor Red
exit 2
