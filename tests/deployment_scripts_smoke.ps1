# Isolated mocks: never start or stop any actual process, contact any real API,
# or read the user's real config/admin discovery.
$ErrorActionPreference='Stop'
$repo=Split-Path -Parent $PSScriptRoot
$fixture=Join-Path ([IO.Path]::GetTempPath()) ('bridge-deploy-test-'+[guid]::NewGuid().ToString('N'))
$oldHome=$env:USERPROFILE
$global:mockLive=$null
$global:mockShutdown=0
$global:mockBuildFailure=$false
$global:mockBusy=0
$global:mockCfg=$null
$global:mockStart=0
$global:mockStartFail=$false
$global:mockCandidate='new-candidate'
$global:mockFailMetrics=$false
function Assert-True($test,$message) { if (-not $test) { throw $message } }
function Get-Process {
    param([int]$Id,[string]$Name,[object]$ErrorAction)
    if ($global:mockLive -and (($Id -eq $global:mockLive.Id) -or $Name -eq 'wecom-orca-bridge*')) { $global:mockLive }
}
function Stop-Process { throw 'Hard-kill is forbidden in test.' }
function Invoke-RestMethod {
    param($Method,$Uri,$Headers,$TimeoutSec,$MaximumRedirection)
    Assert-True ($Uri -like 'http://127.0.0.1:19999/*') 'Unexpected URL'
    Assert-True ($Headers['X-Admin-Token'] -eq 'mock-token') 'Unexpected token'
    if ($Uri.EndsWith('/api/metrics')) {
        if ($global:mockFailMetrics) { return @{ok=$false} }
        return @{ok=$true;pid=$global:mockLive.Id;git_sha='mock';in_flight_turns=$global:mockBusy}
    }
    if ($Uri.EndsWith('/api/shutdown')) {
        $global:mockShutdown++
        $global:mockLive=$null
        return @{ok=$true}
    }
    if ($Uri.EndsWith('/api/doctor')) { return @{checks=@(@{id='orca_cli';status='ok'})} }
    throw 'Unexpected API path'
}
function Write-MockDiscovery($cfg,$proc) {
    $data=Join-Path (Split-Path -Parent $cfg) 'data'
    New-Item -ItemType Directory -Force $data | Out-Null
    @{pid=$proc.Id;config_path=$cfg;url='http://127.0.0.1:19999';token='mock-token';git_sha='mock'} |
      ConvertTo-Json | Set-Content (Join-Path $data 'admin.json')
}
function Start-Process {
    param($FilePath,$ArgumentList,$WorkingDirectory,$WindowStyle,[switch]$PassThru,$RedirectStandardError)
    Assert-True ($WindowStyle -eq 'Hidden') 'Background process not hidden'
    Assert-True ($ArgumentList -like '*--config*--log-file*') 'Missing launch arguments'
    Assert-True ($WorkingDirectory -eq (Split-Path -Parent $global:mockCfg)) 'Wrong config-relative working dir'
    $global:mockStart++
    $global:mockLive=[pscustomobject]@{Id=67891;ProcessName='wecom-orca-bridge';StartTime=(Get-Date)}
    $child=$global:mockLive
    if ($global:mockStartFail) { $global:mockLive=$null; return $child }
    Write-MockDiscovery $global:mockCfg $global:mockLive
    return $global:mockLive
}
function cargo {
    if ($global:mockBuildFailure) { $global:LASTEXITCODE=9; return }
    $dir=Join-Path (Get-Location).Path 'target\deploy\release'
    New-Item -ItemType Directory -Force $dir | Out-Null
    Set-Content -LiteralPath (Join-Path $dir 'wecom-orca-bridge.exe') $global:mockCandidate
    $global:LASTEXITCODE=0
}
function rustc { 'host: x86_64-pc-windows-msvc' }
try {
    New-Item -ItemType Directory -Force $fixture | Out-Null
    $env:USERPROFILE=Join-Path $fixture 'fake-home'
    New-Item -ItemType Directory -Force $env:USERPROFILE | Out-Null
    Copy-Item -Recurse (Join-Path $repo 'scripts') (Join-Path $fixture 'scripts')
    Set-Content (Join-Path $fixture 'Cargo.toml') '[mock]'
    Set-Content (Join-Path $fixture 'config.example.toml') 'mock'
    $global:mockCfg=Join-Path $fixture 'config.toml'
    Set-Content $global:mockCfg 'fixture'
    $release=Join-Path $fixture 'target\release'
    New-Item -ItemType Directory -Force $release | Out-Null
    $binary=Join-Path $release 'wecom-orca-bridge.exe'
    Set-Content $binary 'old-release'
    $old=[pscustomobject]@{Id=67890;ProcessName='wecom-orca-bridge';StartTime=(Get-Date)}
    $global:mockLive=$old
    Write-MockDiscovery $global:mockCfg $old

    $deploy=Join-Path $fixture 'scripts\deploy.ps1'
    $stop=Join-Path $fixture 'scripts\stop.ps1'
    $start=Join-Path $fixture 'scripts\start.ps1'
    $copyHash=(Get-FileHash $binary).Hash
    $global:mockBuildFailure=$true
    try { & $deploy -SkipPlugin -Restart; throw 'Build failure was ignored.' } catch { Assert-True ($_.Exception.Message -like '*Candidate build failed*') 'Not expected build failure' }
    Assert-True ($global:mockShutdown -eq 0 -and (Get-FileHash $binary).Hash -eq $copyHash) 'Failed build changed or stopped old release'
    $global:mockBuildFailure=$false
    $global:mockBusy=1
    try { & $deploy -SkipPlugin -Restart; throw 'Active turns were ignored.' } catch { Assert-True ($_.Exception.Message -like '*active work*') 'Busy preflight failed unexpectedly' }
    Assert-True ($global:mockShutdown -eq 0 -and (Get-FileHash $binary).Hash -eq $copyHash) 'Busy upgrade changed old release'
    $global:mockBusy=0
    & $stop -ConfigPath (Join-Path $fixture 'different.toml') -AdminFile (Join-Path $fixture 'data\admin.json')
    Assert-True ($LASTEXITCODE -ne 0 -and $global:mockShutdown -eq 0) 'Stopped the wrong config'
    $global:mockFailMetrics=$true
    & $stop -ConfigPath $global:mockCfg -Force
    Assert-True ($LASTEXITCODE -ne 0 -and $global:mockShutdown -eq 0) 'Unverified PID was accepted'
    $global:mockFailMetrics=$false

    & $deploy -SkipPlugin -Restart -StopTimeoutSec 2 -StartTimeoutSec 2
    Assert-True ($global:mockShutdown -eq 1 -and $global:mockStart -eq 1) 'Successful upgrade did not stop/start exactly once'
    Assert-True ((Get-FileHash "$binary.previous").Hash -eq $copyHash) 'Previous binary not preserved'
    Assert-True ((Get-Content $binary -Raw).Trim() -eq 'new-candidate') 'Candidate not installed'
    & $start -Daemon
    Assert-True ($global:mockStart -eq 1) 'Duplicate process started'
    $global:mockCandidate='bad-candidate'
    $global:mockStartFail=$true
    try { & $deploy -SkipPlugin -Restart -StopTimeoutSec 2 -StartTimeoutSec 2; throw 'Failed startup was accepted.' } catch { Assert-True ($_.Exception.Message -like '*startup health*') 'Wrong startup failure' }
    Assert-True ($global:mockStart -eq 2 -and $global:mockShutdown -eq 2 -and -not $global:mockLive) 'Rollback must not auto-run previous binary'
    Assert-True ((Get-Content $binary -Raw).Trim() -eq 'new-candidate') 'Previous executable not restored on dead candidate'
    Assert-True ((Get-Content "$binary.failed" -Raw).Trim() -eq 'bad-candidate') 'Failed executable not retained'
    Write-Host 'PASS: build failure, busy gate, wrong config, invalid metrics, staged hash replacement, rollback backup, hidden verified startup, duplicate guard.'
} finally {
    $env:USERPROFILE=$oldHome
    Set-Location $repo
    $fullFixture=[IO.Path]::GetFullPath($fixture)
    $tempPrefix=[IO.Path]::GetFullPath([IO.Path]::GetTempPath()).TrimEnd('\')+'\'
    if ($fullFixture.StartsWith($tempPrefix,[StringComparison]::OrdinalIgnoreCase) -and (Split-Path -Leaf $fixture) -like 'bridge-deploy-test-*') {
        Remove-Item -LiteralPath $fixture -Recurse -Force -ErrorAction SilentlyContinue
    }
}

# Expected child-process failures leave LASTEXITCODE nonzero in the CI shell.
# Only reach this exit after every assertion and fixture cleanup has completed.
exit 0
