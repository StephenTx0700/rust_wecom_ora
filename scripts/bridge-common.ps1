# Exact local deployment discovery. Never send credentials to a non-loopback endpoint.
function Get-BridgeConfigPath([string]$Root, [string]$ConfigPath) {
    if ($ConfigPath) { return [IO.Path]::GetFullPath($ConfigPath) }
    $local = Join-Path $Root 'config.toml'
    $managed = Join-Path $env:USERPROFILE '.wecom-orca-bridge\config.toml'
    if ((Test-Path -LiteralPath $local) -or -not (Test-Path -LiteralPath $managed)) { return $local }
    return $managed
}
function Find-BridgeDiscovery([string]$ConfigPath, [string]$AdminFile) {
    $data = Join-Path (Split-Path -Parent $ConfigPath) 'data'
    $candidates = if ($AdminFile) { @([IO.Path]::GetFullPath($AdminFile)) } else {
        @((Join-Path $data 'admin.json'), (Join-Path $env:USERPROFILE '.wecom-orca-bridge\admin.json'))
    }
    foreach ($file in $candidates | Select-Object -Unique) {
        if (-not (Test-Path -LiteralPath $file -PathType Leaf)) { continue }
        try { $record = Get-Content -LiteralPath $file -Raw | ConvertFrom-Json } catch { continue }
        if (-not $record.config_path) { continue }
        try {
            $recordConfig = [IO.Path]::GetFullPath([string]$record.config_path)
            if ($recordConfig -ne $ConfigPath) { continue }
            $uri = [uri]$record.url
            $pidValue = [int]$record.pid
        } catch { continue }
        if (-not $uri.IsAbsoluteUri -or $uri.Scheme -ne 'http' -or
            -not $uri.IsLoopback -or $uri.Host -notin @('127.0.0.1','localhost','[::1]','::1') -or $uri.UserInfo -or $uri.AbsolutePath -ne '/' -or
            $uri.Query -or $uri.Fragment -or -not $record.token -or $pidValue -le 0) { continue }
        $proc = Get-Process -Id $pidValue -ErrorAction SilentlyContinue
        if (-not $proc -or $proc.ProcessName -notlike 'wecom-orca-bridge*') { continue }
        return [pscustomobject]@{ Record=$record; Process=$proc; Path=$file }
    }
}
function Get-BridgeMetrics($Discovery) {
    if (-not $Discovery) { return $null }
    $record=$Discovery.Record
    try {
        $metrics=Invoke-RestMethod -Method Get -Uri "$($record.url.TrimEnd('/'))/api/metrics" -Headers @{ 'X-Admin-Token'=[string]$record.token } -TimeoutSec 5 -MaximumRedirection 0
        if ($metrics.ok -and [int]$metrics.pid -eq $Discovery.Process.Id -and
            (!$record.git_sha -or $record.git_sha -eq $metrics.git_sha)) { return $metrics }
    } catch {}
}
function Get-BridgeProcesses {
    @(Get-Process -Name 'wecom-orca-bridge*' -ErrorAction SilentlyContinue)
}
function Test-ExactProcessAlive($Process) {
    $current=Get-Process -Id $Process.Id -ErrorAction SilentlyContinue
    if (-not $current) { return $false }
    try { return $current.StartTime -eq $Process.StartTime -and $current.ProcessName -eq $Process.ProcessName }
    catch { return $true }
}
function Wait-BridgeHealthy([string]$ConfigPath,[string]$AdminFile,$Process,[int]$TimeoutSec) {
    $deadline=(Get-Date).AddSeconds($TimeoutSec)
    while ((Get-Date) -lt $deadline -and (Test-ExactProcessAlive $Process)) {
        $found=Find-BridgeDiscovery $ConfigPath $AdminFile
        if ($found -and $found.Process.Id -eq $Process.Id) {
            if (Get-BridgeMetrics $found) { return $found }
        }
        Start-Sleep -Milliseconds 500
    }
}
