# PowerShell 7.3+. Only the harness uses PowerShell. All targets are loopback fixtures.
param([Parameter(Mandatory)][string]$Binary, [switch]$TestGitHub)
$ErrorActionPreference = 'Stop'
$sourceBinary = (Resolve-Path -LiteralPath $Binary).Path
$tempRoot = [IO.Path]::GetFullPath([IO.Path]::GetTempPath())
$root = [IO.Directory]::CreateTempSubdirectory('cuemesh-test-').FullName
$listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
$routes = Join-Path $root 'gateway.json'
$trust = Join-Path $root 'trust.json'
$file = Join-Path $root 'echo.json'
$inputFile = Join-Path $root 'input.json'
$key = 'cmgw_' + [Guid]::NewGuid().ToString('N')
$owner = [Guid]::NewGuid().ToString('N')
$secret = [Guid]::NewGuid().ToString('N')
$server = $null

function Start-TestCueMesh([string[]]$Arguments) {
    $info = [Diagnostics.ProcessStartInfo]::new($exe)
    $info.WorkingDirectory = $root
    $info.UseShellExecute = $false
    $info.CreateNoWindow = $true
    $info.RedirectStandardOutput = $true
    $info.RedirectStandardError = $true
    $info.Environment.Clear()
    if ($IsWindows) { $info.Environment['SystemRoot'] = $env:SystemRoot }
    foreach ($name in 'TEMP','TMP','PATH','HOME','USERPROFILE','CUEMESH_HOME') { $info.Environment[$name] = $root }
    $info.Environment['CUEMESH_GATEWAY_FILE'] = $routes
    $info.Environment['CUEMESH_PACKAGE_TRUST'] = $trust
    if ($Arguments[0] -eq 'serve') {
        $info.Environment['CUEMESH_TOKEN'] = $owner
        $info.Environment['SAMPLE_PLUGIN_KEY'] = $secret
        if ($TestGitHub) { $info.Environment['GH_TOKEN'] = [Guid]::NewGuid().ToString('N') }
    } else { $info.Environment['CUEMESH_APP_KEY'] = $key }
    foreach ($argument in $Arguments) { $info.ArgumentList.Add($argument) }
    [Diagnostics.Process]::Start($info)
}

function Read-TestResult($Process) {
    if (!$Process.WaitForExit(20000)) { $Process.Kill(); throw 'CLI timeout' }
    if ($Process.ExitCode -ne 0) { throw $Process.StandardError.ReadToEnd() }
    $Process.StandardOutput.ReadToEnd() | ConvertFrom-Json
}

function Test-Read([string]$AliasName, [string]$Operation, [string]$Body, [string]$Expected, [string]$Result) {
    [IO.File]::WriteAllText($inputFile, $Body)
    $cli = Start-TestCueMesh @('service-package','doctor','--probe',$gateway,'--alias',$AliasName,'--read',$Operation,'--input',$inputFile)
    try {
        $pending = $listener.AcceptTcpClientAsync()
        while (!$pending.Wait(100)) {
            if ($cli.HasExited) { Read-TestResult $cli; throw 'missing upstream request' }
        }
        $socket = $pending.Result
        $stream = $socket.GetStream()
        $stream.ReadTimeout = 3000
        $reader = [IO.StreamReader]::new($stream)
        if (!$reader.ReadLine().StartsWith($Expected)) { throw 'wrong method or path' }
        $authorized = $false
        $size = 0
        while ($line = $reader.ReadLine()) {
            if ($line -eq "Authorization: Bearer $secret") { $authorized = $true }
            if ($line -match '^Content-Length: (\d+)$') { $size = [int]$Matches[1] }
        }
        if (!$authorized) { throw 'wrong bearer' }
        if ($Operation -eq 'echo.read') {
            $buffer = [char[]]::new($size)
            if ($reader.ReadBlock($buffer,0,$size) -ne $size) { throw 'short envelope' }
            $envelope = (-join $buffer) | ConvertFrom-Json
            if ($envelope.capability -ne $Operation -or $envelope.input.text -ne 'hello') { throw 'wrong envelope' }
        }
        $response = "HTTP/1.1 200 OK`r`nContent-Type: application/json`r`nContent-Length: $($Result.Length)`r`nConnection: close`r`n`r`n$Result"
        $stream.Write([Text.Encoding]::ASCII.GetBytes($response))
        $socket.Dispose()
        $report = Read-TestResult $cli
        if ($report.verified_read.operation -ne $Operation) { throw 'read unverified' }
        Write-Output "verified $AliasName $Operation"
    } finally {
        if (!$cli.HasExited) { $cli.Kill() }
    }
}

try {
    $exe = Join-Path $root ([IO.Path]::GetFileName($sourceBinary))
    Copy-Item -LiteralPath $sourceBinary -Destination $exe
    $listener.Start()
    $origin = "http://127.0.0.1:$($listener.LocalEndpoint.Port)"
    $descriptor = Get-Content -Raw "$PSScriptRoot/echo.json" | ConvertFrom-Json
    $descriptor.connection.origin = $origin
    $descriptor | ConvertTo-Json -Depth 10 | Set-Content -LiteralPath $file -Encoding utf8NoBOM
    $policy = Get-Content -Raw "$PSScriptRoot/trust.json" | ConvertFrom-Json
    $policy.pins[0].origin = $origin
    $policy.pins[0].sha256 = (Get-FileHash $file).Hash.ToLowerInvariant()
    $policy | ConvertTo-Json -Depth 10 | Set-Content -LiteralPath $trust
    $r = Get-Content -Raw "$PSScriptRoot/../gateway/desktop.json" | ConvertFrom-Json
    $r.connections += @{id='fpt';version='v1';protocol='shotgrid';target='42';origin=$origin;secret_ref='env:SAMPLE_PLUGIN_KEY'}
    foreach ($c in $r.connections) {
        if ($c.protocol -ne 'github') {
            $c.origin = $origin
            $c.secret_ref = 'env:SAMPLE_PLUGIN_KEY'
        }
    }
    $r.apps[0].key_sha256 = [Convert]::ToHexString([Security.Cryptography.SHA256]::HashData([Text.Encoding]::UTF8.GetBytes($key))).ToLowerInvariant()
    $r.apps[0].bindings += @{alias='fpt';connection='fpt';capabilities=@('work.get','work.list')}
    $r | ConvertTo-Json -Depth 10 | Set-Content -LiteralPath $routes
    $null = Read-TestResult (Start-TestCueMesh @('service-package','install','example-echo','1.0.0','--file',$file))
    $null = Read-TestResult (Start-TestCueMesh @('service-package','enable','example-echo','1.0.0'))
    $report = Read-TestResult (Start-TestCueMesh @('service-package','doctor'))
    if ($report.gh_on_path -or ($report.builtins | Where-Object protocol -eq 'github').state -ne 'dependency_missing') { throw 'expected missing gh' }
    Write-Output 'verified missing gh on isolated PATH'
    if ($TestGitHub) {
        $fixture = Join-Path $root $(if ($IsWindows) { 'gh.exe' } else { 'gh' })
        vx rustc --edition 2021 "$PSScriptRoot/gh_fixture.rs" -o $fixture
        if ($LASTEXITCODE -ne 0 -or !(Test-Path -LiteralPath $fixture)) { throw 'gh fixture build failed' }
    }
    $r = Get-Content -Raw $routes | ConvertFrom-Json
    $r.apps[0].bindings += @{alias='echo';connection='example-echo';capabilities=@('echo.read')}
    $r | ConvertTo-Json -Depth 10 | Set-Content -LiteralPath $routes
    $server = Start-TestCueMesh @('serve','--bind','127.0.0.1:0','--web-enabled','false')
    $endpoint = Join-Path $root 'run/cuemesh.endpoint.json'
    for ($i=0; $i -lt 150 -and !(Test-Path $endpoint); $i++) {
        if ($server.HasExited) { throw 'isolated service exited early' }
        Start-Sleep -Milliseconds 100
    }
    $gateway = 'http://' + (Get-Content -Raw $endpoint | ConvertFrom-Json).bind
    Test-Read echo echo.read '{"text":"hello"}' 'POST /v1/invoke ' '{"version":1,"result":{"echo":"hello"}}'
    Test-Read magpie models.list '{}' 'GET /v1/models ' '{"data":[{"id":"gpt-4.1"}]}'
    Test-Read issues work.get '{"id":"ART-1"}' 'GET /v1/issues/ART-1 ' '{"id":"33333333-3333-4333-8333-333333333333","identifier":"ART-1","workspace_id":"11111111-1111-4111-8111-111111111111"}'
    $tasks = '{"data":[{"id":7,"relationships":{"project":{"data":{"id":42}}}}]}'
    Test-Read fpt work.list '{}' 'GET /api/v1/entity/tasks?' $tasks
    Test-Read fpt work.get '{"id":"7"}' 'GET /api/v1/entity/tasks?' $tasks
    if ($TestGitHub) {
        $report = Read-TestResult (Start-TestCueMesh @('service-package','doctor','--probe',$gateway,'--alias','github','--read','github.pulls.list'))
        if (!$report.gh_on_path -or $report.verified_read.operation -ne 'github.pulls.list') { throw 'GitHub fixture read unverified' }
        Write-Output 'verified github github.pulls.list via offline gh fixture'
    }
} finally {
    $listener.Stop()
    if ($server -and !$server.HasExited) { $server.Kill(); $server.WaitForExit() }
    $actual = (Resolve-Path -LiteralPath $root).Path
    if ($actual -eq $root -and $actual.StartsWith($tempRoot) -and [IO.Path]::GetFileName($actual).StartsWith('cuemesh-test-')) {
        Remove-Item -LiteralPath $actual -Recurse -Force
    }
}
