#requires -Version 5.1
[CmdletBinding()]
param([switch]$Check, [ValidateRange(0,65535)][int]$Port = 7474, [switch]$AllowGh)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$exe = Join-Path $PSScriptRoot 'cuemesh.exe'
$release = Get-Content -LiteralPath (Join-Path $PSScriptRoot 'release.json') -Raw | ConvertFrom-Json
if ((Get-FileHash -LiteralPath $exe -Algorithm SHA256).Hash -ne $release.sha256) {
    throw 'Executable checksum mismatch'
}
$work = Join-Path $PSScriptRoot 'data'
if ($Check) {
    $work = Join-Path ([IO.Path]::GetTempPath()) ('CueMesh Check ' + [guid]::NewGuid().ToString('N'))
    $Port = 0
}
[void][IO.Directory]::CreateDirectory($work)
$secret = 'cmgw_' + [guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N')
if (!$Check) {
    if ($env:CUEMESH_APP_KEY -notmatch '^cmgw_[A-Za-z0-9_-]{32,128}$') {
        throw 'Set CUEMESH_APP_KEY in the calling shell first. See START-HERE.md.'
    }
    $secret = $env:CUEMESH_APP_KEY
}
$sha = [Security.Cryptography.SHA256]::Create()
try {
    $digest = [BitConverter]::ToString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes($secret))).Replace('-','').ToLowerInvariant()
} finally { $sha.Dispose() }
$routes = Join-Path $work 'gateway.json'
if (!(Test-Path -LiteralPath $routes)) {
    $registry = Get-Content -LiteralPath (Join-Path $PSScriptRoot 'examples\directory.json') -Raw | ConvertFrom-Json
    $registry.apps[0].key_sha256 = $digest
    $temporary = $routes + '.' + [guid]::NewGuid().ToString('N')
    [IO.File]::WriteAllText($temporary, ($registry | ConvertTo-Json -Depth 12), [Text.UTF8Encoding]::new($false))
    [IO.File]::Move($temporary,$routes)
} elseif (!((Get-Content -LiteralPath $routes -Raw | ConvertFrom-Json).apps.key_sha256 -contains $digest)) {
    throw 'App key does not match the existing directory. Use the original key or provision a new app.'
}
$info = New-Object Diagnostics.ProcessStartInfo
$info.FileName = $exe
$info.UseShellExecute = $false
$info.CreateNoWindow = $true
$info.WorkingDirectory = $PSScriptRoot
$info.Arguments = "serve --dir manifests --bind 127.0.0.1:$Port --web-enabled false --owner-pid $PID"
$vars = $info.EnvironmentVariables
$vars.Clear()
$vars['SystemRoot'] = $env:SystemRoot
foreach ($name in 'USERPROFILE','HOME','APPDATA','LOCALAPPDATA','TEMP','TMP','PATH','CUEMESH_HOME') {
    $vars[$name] = $work
}
$vars['PATH'] = Join-Path $env:SystemRoot 'System32'
$vars['CUEMESH_GATEWAY_FILE'] = $routes
$vars['CUEMESH_AUTO_UPGRADE'] = 'off'
$owner = [guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N')
$vars['CUEMESH_TOKEN'] = $owner
if (!$Check) {
    foreach ($name in 'PREVIEW_MAGPIE','PREVIEW_MULTICA_LAN','PREVIEW_MULTICA_CLOUD','PREVIEW_ECHO') {
        $value = [Environment]::GetEnvironmentVariable($name)
        if ($value) { $vars[$name] = $value }
    }
    if ($AllowGh) {
        $gh = Get-Command gh.exe -CommandType Application -ErrorAction Stop | Select-Object -First 1
        $vars['PATH'] = [IO.Path]::GetDirectoryName($gh.Source) + ';' + $vars['PATH']
        if (!$env:PREVIEW_GH) { throw 'Set PREVIEW_GH to a repository-scoped read credential.' }
        $vars['GH_TOKEN'] = $env:PREVIEW_GH
    }
}
function Read-Loopback([string]$Path, [string]$Key) {
    $request = [Net.HttpWebRequest]::Create($base + $Path)
    $request.Proxy = $null
    $request.AllowAutoRedirect = $false
    $request.Timeout = 5000
    $request.Headers['Authorization'] = 'Bearer ' + $Key
    $response = $request.GetResponse()
    try {
        $reader = [IO.StreamReader]::new($response.GetResponseStream())
        try { $reader.ReadToEnd() | ConvertFrom-Json } finally { $reader.Dispose() }
    } finally { $response.Dispose() }
}
$process = [Diagnostics.Process]::Start($info)
try {
    $endpoint = Join-Path $work 'run\cuemesh.endpoint.json'
    $ready = $false
    for ($i=0; $i -lt 250; $i++) {
        if ($process.HasExited) { throw "Service exited with code $($process.ExitCode)" }
        if (Test-Path -LiteralPath $endpoint) {
            $record = Get-Content -LiteralPath $endpoint -Raw | ConvertFrom-Json
            if ($record.pid -eq $process.Id -and $record.bind -match '^127\.0\.0\.1:[0-9]+$') {
                $base = 'http://' + $record.bind
                $ready = $true
                break
            }
        }
        Start-Sleep -Milliseconds 100
    }
    if (!$ready) { throw 'Timed out waiting for loopback service' }
    $runtime = Read-Loopback '/api/v1/runtime' $owner
    $list = Read-Loopback '/v1/services' $secret
    if ($runtime.product -ne 'CueMesh' -or $list.gateway_version -ne 1) { throw 'Unexpected service version' }
    Write-Output "CueMesh $($runtime.version) ready at $base, gateway v1"
    foreach ($entry in $list.data) { Write-Output "$($entry.alias) $($entry.status)" }
    if ($Check) {
        if ($list.data.Count -ne 4) { throw 'Unexpected catalog size' }
        Write-Output 'PASS isolated startup, health and app directory'
    } else {
        Write-Output 'Press Ctrl+C to stop.'
        while (!$process.WaitForExit(500)) {}
        if ($process.ExitCode) { throw "Service exited with code $($process.ExitCode)" }
    }
} finally {
    if (!$process.HasExited) { $process.Kill(); $process.WaitForExit() }
    $process.Dispose()
    if ($Check) {
        $actual = (Resolve-Path -LiteralPath $work).Path
        if ($actual -eq $work -and [IO.Path]::GetDirectoryName($actual) -eq [IO.Path]::GetTempPath().TrimEnd('\') -and
            [IO.Path]::GetFileName($actual) -match '^CueMesh Check [0-9a-f]{32}$') {
            Remove-Item -LiteralPath $actual -Recurse -Force
        }
    }
}
