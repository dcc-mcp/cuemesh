#requires -Version 7.2
using namespace System.Diagnostics
using namespace System.Net.Http
using namespace System.Net.Sockets
using namespace System.Text
using namespace System.IO

# Offline Desktop contract test. No caller environment is passed to CueMesh.
Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
if (!$IsWindows) { throw 'This fixture requires Windows and PowerShell 7.2+.' }
$binary = [Path]::GetFullPath("$PSScriptRoot/../../target/debug/cuemesh.exe")
if (![File]::Exists($binary)) { throw 'Missing target/debug/cuemesh.exe. This test needs the current Windows debug build.' }
$compiler = "$env:SystemRoot\Microsoft.NET\Framework64\v4.0.30319\csc.exe"
if (![File]::Exists($compiler)) { throw 'Missing Windows .NET Framework 4.x C# compiler for the test shim.' }

function Assert-Smoke([bool]$Condition, [string]$Message) {
    if (!$Condition) { throw $Message }
}

function New-IsolatedProcess([string]$Program, [string[]]$Arguments) {
    $info = [ProcessStartInfo]::new($Program)
    $info.UseShellExecute = $false
    $info.CreateNoWindow = $true
    $info.WorkingDirectory = $root
    $info.Environment.Clear()
    $info.Environment['SystemRoot'] = $env:SystemRoot
    $info.Environment['WINDIR'] = $env:SystemRoot
    $info.Environment['PATH'] = $bin
    foreach ($name in 'TEMP','TMP','HOME','USERPROFILE','APPDATA','LOCALAPPDATA','GH_CONFIG_DIR') {
        $info.Environment[$name] = $root
    }
    foreach ($arg in $Arguments) { $info.ArgumentList.Add($arg) }
    return $info
}

function Install-TestShim {
    # The fixture accepts exactly the two invocations used by the read-only adapter.
    [File]::WriteAllText("$root/fixture.cs", @'
using System;
using System.IO;
class Fixture {
    static int Main(string[] args) {
        string call = String.Join(" ", args);
        string token = Environment.GetEnvironmentVariable("GH_TOKEN");
        string log = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "..", "calls.txt");
        if (args.Length == 4 && call == "auth token --hostname github.com" && token == null) {
            File.AppendAllText(log, "auth ");
            Console.WriteLine("offline-gh-fixture");
            return 0;
        }
        if (args.Length == 8 && token == "offline-gh-fixture" &&
            call == "api --hostname github.com --method GET /repos/fixture/offline/pulls?state=open&per_page=20 --jq map({number,title,state})") {
            File.AppendAllText(log, "read");
            Console.WriteLine(@"[{""number"":17,""title"":""Offline pull"",""state"":""open"",""private"":true}]");
            return 0;
        }
        File.AppendAllText(log, "unexpected");
        return 1;
    }
}
'@)
    $info = New-IsolatedProcess $compiler @('/nologo','/noconfig','/r:System.dll','/out:bin/gh.exe','fixture.cs')
    $compilerProcess = [Process]::Start($info)
    try {
        if (!$compilerProcess.WaitForExit(15000)) { $compilerProcess.Kill($true); throw 'Shim build timed out' }
        Assert-Smoke ($compilerProcess.ExitCode -eq 0) 'Could not compile local gh fixture'
    } finally { $compilerProcess.Dispose() }
}

function Save-Registry {
    [File]::WriteAllText("$root/routes.next", ($registry | ConvertTo-Json -Depth 12))
    [File]::Move("$root/routes.next", "$root/routes.json", $true)
}

function New-LoopbackListener {
    $listener = [TcpListener]::new([Net.IPAddress]::Loopback, 0)
    $listener.Start()
    return $listener
}

function Send-FixtureResponse([TcpListener]$Listener, [string]$Path, [string]$Bearer, [string]$Json) {
    $peer = $Listener.AcceptTcpClient()
    try {
        $peer.ReceiveTimeout = 3000
        $stream = $peer.GetStream()
        $reader = [StreamReader]::new($stream, [Encoding]::ASCII)
        Assert-Smoke ($reader.ReadLine() -ceq "GET $Path HTTP/1.1") "Expected upstream GET $Path"
        $authorized = $false
        while ($line = $reader.ReadLine()) {
            if ($line -match '^authorization: (.+)$') { $authorized = $Matches[1] -ceq "Bearer $Bearer" }
        }
        Assert-Smoke $authorized 'Incorrect upstream credential'
        $bytes = [Encoding]::UTF8.GetBytes($Json)
        $header = "HTTP/1.1 200 OK`r`nContent-Type: application/json`r`nContent-Length: $($bytes.Length)`r`nConnection: close`r`n`r`n"
        $stream.Write([Encoding]::ASCII.GetBytes($header))
        $stream.Write($bytes)
    } finally { $peer.Dispose() }
}

function Invoke-Desktop([string]$Path, [string]$Connection, [string]$Body = '{}', [int]$Expected = 200,
                        [hashtable]$Fixture, [string]$Key = $appKey) {
    $method = if ($Connection) { [HttpMethod]::Post } else { [HttpMethod]::Get }
    $request = [HttpRequestMessage]::new($method, "$base$Path")
    $request.Headers.Add('Authorization', "Bearer $Key")
    if ($Connection) {
        $request.Headers.Add('X-CueMesh-Connection', $Connection)
        $request.Content = [StringContent]::new($Body, [Encoding]::UTF8, 'application/json')
    }
    $response = $null
    try {
        # Pump only the expected loopback exchange while the real gateway request is in flight.
        $pending = $client.SendAsync($request)
        while (!$pending.IsCompleted) {
            foreach ($id in $listeners.Keys) {
                if (!$listeners[$id].Pending()) { continue }
                Assert-Smoke ($null -ne $Fixture -and $id -eq $Connection) "Unexpected upstream request to $id"
                Send-FixtureResponse -Listener $listeners[$id] @Fixture
                $Fixture = $null
            }
            Start-Sleep -Milliseconds 10
        }
        $response = $pending.GetAwaiter().GetResult()
        $code = [int]$response.StatusCode
        Assert-Smoke ($code -eq $Expected) "$Path expected HTTP $Expected, got $code"
        Assert-Smoke ($null -eq $Fixture) "No upstream request for $Connection"
        $json = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
        Assert-Smoke ($json -notmatch '127\.0\.0\.1|offline-gh-fixture|secret_ref|MAGPIE_API_KEY|MULTICA_') 'Private configuration in response'
        foreach ($secret in $secrets.Values + @($appKey)) {
            Assert-Smoke (!$json.Contains($secret)) 'Credential in response'
        }
        return ($json | ConvertFrom-Json)
    } finally {
        if ($response) { $response.Dispose() }
        $request.Dispose()
    }
}

function Find-DesktopService([string]$Query, [string]$Connection, [string]$Status = 'configured') {
    $list = Invoke-Desktop "?q=$Query"
    Assert-Smoke ($list.data.Count -eq 1) "Expected one match for $Query"
    $row = $list.data[0]
    $source = $registry.connections | Where-Object id -EQ $Connection
    $grant = $app.bindings | Where-Object connection -EQ $Connection
    Assert-Smoke ($row.alias -ceq $grant.alias -and $row.name -ceq $source.name -and
        $row.protocol -ceq $source.protocol -and $row.version -ceq $source.version -and
        ($row.capabilities -join ',') -ceq ($grant.capabilities -join ',') -and
        ($row.aliases -join ',') -ceq ($source.aliases -join ',')) "Incorrect public metadata for $Connection"
    Assert-Smoke ($row.connection -eq $Connection -and $row.status -eq $Status -and $null -eq $row.available) "Unexpected directory state for $Query (expected $Status)"
    return $row
}

$root = Join-Path ([Path]::GetTempPath()) "cuemesh-desktop-$([guid]::NewGuid().ToString('N'))"
$bin = "$root/bin"
$listeners = @{}
$service = $null
$handler = [HttpClientHandler]::new()
$handler.UseProxy = $false
$handler.AllowAutoRedirect = $false
$client = [HttpClient]::new($handler)
$client.Timeout = [TimeSpan]::FromSeconds(10)
try {
    $null = [Directory]::CreateDirectory($bin)
    $null = [Directory]::CreateDirectory("$root/manifests")
    [File]::WriteAllText("$root/manifests/cuemesh.yaml", "apiVersion: cuemesh.dev/v1`nkind: Team`nmetadata: { name: sandbox }`nagents: []`n")
    Install-TestShim
    $registry = Get-Content -Raw -LiteralPath "$PSScriptRoot/desktop.json" | ConvertFrom-Json
    $app = $registry.apps[0]
    $appKey = 'cmgw_' + [guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N')
    $app.key_sha256 = [Convert]::ToHexString([Security.Cryptography.SHA256]::HashData([Encoding]::UTF8.GetBytes($appKey))).ToLowerInvariant()
    $secrets = @{}
    foreach ($connection in $registry.connections) {
        if ($connection.protocol -eq 'github') { $connection.target = 'fixture/offline'; continue }
        $listener = New-LoopbackListener
        $listeners[$connection.id] = $listener
        $connection.origin = "http://$($listener.LocalEndpoint)"
        $secrets[$connection.secret_ref.Substring(4)] = [guid]::NewGuid().ToString('N')
    }
    Save-Registry
    $reservation = New-LoopbackListener
    $address = $reservation.LocalEndpoint.ToString()
    $reservation.Stop()
    $base = "http://$address/v1/services"
    $info = New-IsolatedProcess $binary @('serve','--bind',$address,'--dir',"$root/manifests")
    $info.Environment['CUEMESH_HOME'] = "$root/home"
    $info.Environment['CUEMESH_TOKEN'] = [guid]::NewGuid().ToString('N')
    $info.Environment['CUEMESH_GATEWAY_FILE'] = "$root/routes.json"
    foreach ($name in $secrets.Keys) { $info.Environment[$name] = $secrets[$name] }
    $info.RedirectStandardOutput = $true
    $info.RedirectStandardError = $true
    $service = [Process]::Start($info)
    $service.BeginOutputReadLine()
    $service.BeginErrorReadLine()
    $timer = [Stopwatch]::StartNew()
    while ($true) {
        if ($service.HasExited) { throw "Isolated CueMesh exited with code $($service.ExitCode)" }
        try { $catalog = Invoke-Desktop ''; break }
        catch [HttpRequestException] {
            if ($timer.Elapsed.TotalSeconds -ge 25) { throw 'Isolated CueMesh did not start in 25 seconds' }
            Start-Sleep -Milliseconds 100
        }
    }
    Assert-Smoke ($catalog.gateway_version -eq 1 -and $catalog.object -eq 'list' -and !$catalog.has_more -and $catalog.data.Count -eq 4) 'Expected Desktop directory v1'
    $null = Invoke-Desktop '' -Key ('cmgw_' + [guid]::NewGuid().ToString('N')) -Expected 401
    Assert-Smoke ((Invoke-Desktop '?q=multica').data.Count -eq 2) 'Expected both issue deployments'
    Assert-Smoke ((Invoke-Desktop '?q=unknown-plugin').data.Count -eq 0) 'Unexpected unknown plugin'
    $lan = Find-DesktopService 'MoNiCa' 'multica-lan'
    $cloud = Find-DesktopService 'cloud-issues' 'multica-cloud'
    $model = Find-DesktopService 'models.list' 'magpie-primary'
    $github = Find-DesktopService 'code' 'github-public'
    Assert-Smoke ($lan.alias -eq 'issues' -and $lan.aliases -contains 'Monica' -and $lan.capabilities -contains 'work.get' -and !$lan.writes.Count) 'Missing read-only Monica grant'
    Assert-Smoke (![File]::Exists("$root/calls.txt")) 'Discovery launched gh'
    Write-Output 'PASS directory v1, search, unknown plugin and app authentication'

    $models = Invoke-Desktop "/$($model.alias)/models.list" $model.connection -Fixture @{
        Path='/v1/models'; Bearer=$secrets.MAGPIE_API_KEY; Json='{"data":[{"id":"gpt-4.1"},{"id":"hidden"}]}'
    }
    Assert-Smoke ($models.data.Count -eq 1 -and $models.data[0].id -eq 'magpie') 'Model selection failed'
    $issue = '{"id":"ART-1"}'
    foreach ($row in $lan,$cloud) {
        $selected = $registry.connections | Where-Object id -EQ $row.connection
        $result = Invoke-Desktop "/$($row.alias)/work.get" $row.connection $issue -Fixture @{
            Path='/v1/issues/ART-1'; Bearer=$secrets[$selected.secret_ref.Substring(4)]
            Json=(@{ id=[guid]::NewGuid().ToString(); identifier='ART-1'; workspace_id=$selected.target; title=$row.connection; status='done' } | ConvertTo-Json)
        }
        Assert-Smoke ($result.connection -eq $row.connection -and $result.title -eq $row.connection -and $result.identifier -eq 'ART-1') 'Wrong issue deployment'
    }
    $pulls = Invoke-Desktop "/$($github.alias)/github.pulls.list" $github.connection
    Assert-Smoke ($pulls.items.Count -eq 1 -and $pulls.items[0].number -eq 17 -and
        $pulls.items[0].title -eq 'Offline pull' -and $pulls.items[0].state -eq 'open' -and
        $pulls.items[0].PSObject.Properties.Name -notcontains 'private') 'Unexpected pull projection'
    Assert-Smoke ([File]::ReadAllText("$root/calls.txt") -ceq 'auth read') 'Unexpected gh invocation sequence'
    Write-Output 'PASS selected reads for Magpie, both Multica deployments and local gh shim'

    $null = Invoke-Desktop '/cloud-issues/work.get' $lan.connection $issue -Expected 409
    $null = Invoke-Desktop '/issues/work.comment' $lan.connection -Expected 403
    $null = Invoke-Desktop '/issues/work.unknown' $lan.connection -Expected 501
    $internal = $registry.connections | Where-Object id -EQ $lan.connection
    $internal.secret_ref = 'env:OFFLINE_MISSING'
    Save-Registry
    $null = Find-DesktopService 'monica' $lan.connection 'authorization_required'
    $null = Invoke-Desktop '/issues/work.get' $lan.connection $issue -Expected 503
    $internal.secret_ref = 'env:MULTICA_INTERNAL_TOKEN'
    $app.bindings = @($app.bindings | Where-Object alias -NE 'issues')
    Save-Registry
    Assert-Smoke ((Invoke-Desktop '?q=monica').data.Count -eq 0) 'Revoked binding still visible'
    $null = Invoke-Desktop '/issues/work.get' $lan.connection $issue -Expected 404
    $null = Find-DesktopService 'multica' $cloud.connection
    Write-Output 'PASS connection mismatch, denied grant, unsupported capability, missing credential and live revocation'

    [File]::Move("$bin/gh.exe", "$root/disabled.exe")
    $null = Find-DesktopService 'github' $github.connection 'dependency_missing'
    $null = Invoke-Desktop '/github/github.pulls.list' $github.connection -Expected 503
    Assert-Smoke ([File]::ReadAllText("$root/calls.txt") -ceq 'auth read') 'Unexpected extra gh invocation'
    foreach ($listener in $listeners.Values) { Assert-Smoke (!$listener.Pending()) 'Unexpected upstream traffic' }
    Write-Output 'PASS absent gh, no Python or Node on service PATH'
} finally {
    $client.Dispose()
    foreach ($listener in $listeners.Values) { $listener.Stop() }
    if ($service) {
        if (!$service.HasExited) { $service.Kill($true) }
        $service.WaitForExit()
        $service.Dispose()
    }
    if ([Directory]::Exists($root)) {
        $resolved = (Resolve-Path -LiteralPath $root).Path
        if ($resolved -ne [Path]::GetFullPath($root)) { throw 'Unexpected cleanup path' }
        Remove-Item -LiteralPath $resolved -Recurse -Force
    }
}
