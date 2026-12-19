#requires -Version 7.0
param(
    [Parameter(Mandatory)][string]$CueMesh,
    [string]$Release = "$PSScriptRoot\..\..\target\handoff\release"
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$exe = (Resolve-Path $CueMesh).Path
$fixture = (Resolve-Path "$Release\examples\fixture.exe").Path
$bridge = (Resolve-Path "$Release\cuemesh-shay.exe").Path
$root = (Resolve-Path "$Release\..").Path
$lab = Join-Path $root ('Shay isolated ' + [guid]::NewGuid().ToString('N'))
$manifest = [IO.Directory]::CreateDirectory("$lab\manifests").FullName
$token = [guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N')
$pipe = 'cuemesh-test-' + [guid]::NewGuid().ToString('N')
$processes = [Collections.Generic.List[Diagnostics.Process]]::new()
function Start-Isolated([string]$Path,[string[]]$Options,[string]$Bearer=$token,[string]$Account='default') {
    $info = [Diagnostics.ProcessStartInfo]::new($Path)
    $info.UseShellExecute=$false
    $info.CreateNoWindow=$true
    $info.WorkingDirectory=$lab
    $info.RedirectStandardOutput=$true
    $info.RedirectStandardError=$true
    foreach($opt in $Options){$info.ArgumentList.Add($opt)}
    $info.Environment.Clear()
    foreach($name in 'HOME','USERPROFILE','TEMP','TMP','APPDATA','LOCALAPPDATA','CUEMESH_HOME'){$info.Environment[$name]=$lab}
    $info.Environment['SystemRoot']=$env:SystemRoot
    $info.Environment['PATH']="$env:SystemRoot\System32"
    $info.Environment['CUEMESH_AUTO_UPGRADE']='off'
    $info.Environment['AGENT_BUDDY_HEADLESS']='1'
    $info.Environment['CUEMESH_CODEX_SESSION_KEEP']='0'
    $info.Environment['CUEMESH_TOKEN']=$Bearer
    $info.Environment['CUEMESH_SHAY_ACCOUNT']=$Account
    $info.Environment['CUEMESH_SHAY_TEST_PIPE']=$pipe
    $p=[Diagnostics.Process]::Start($info)
    $processes.Add($p)
    $p
}
function Wait-Line($Child,[string]$Prefix){
    $line=$Child.StandardOutput.ReadLineAsync()
    if(!$line.Wait(5000) -or $line.Result -notlike "$Prefix*"){
        if($Child.HasExited){throw "startup error ($Prefix) $($Child.StandardError.ReadToEnd())"}
        throw "timeout ($Prefix)"
    }
}
function Invoke-Lab([string]$Method,[string]$Route,$Body=$null){
    $options=@{Method=$Method; Uri="$base$Route"; Headers=@{Authorization="Bearer $token"}; NoProxy=$true; MaximumRedirection=0; TimeoutSec=5}
    if($null -ne $Body){$options.Body=($Body | ConvertTo-Json -Depth 12 -Compress);$options.ContentType='application/json'}
    Invoke-RestMethod @options
}
function New-Work([string]$Key,[string]$Mode){
    $arg=@{action='spawn'; idempotency_key=$Key; label='Helper'; task="PRIVATE-$Mode"; agent_id='worker'; parent_session_id=$sid; parent_run_id=$parent}
    $rpc=Invoke-Lab POST '/mcp' @{jsonrpc='2.0';id=1;method='tools/call';params=@{name='cuemesh_subagent';arguments=$arg}}
    if($rpc.result.isError){throw 'spawn refused'}
    ($rpc.result.content[0].text | ConvertFrom-Json).subagent
}
function Wait-State($Run,[string]$State){
    for($i=0;$i -lt 100;$i++){
        $r=Invoke-Lab GET "/api/v1/runs/$Run"
        if($r.status -eq $State){return}
        if($r.status -in 'failed','completed','cancelled'){throw "expected $State got $($r.status) $($r.error)"}
        Start-Sleep -Milliseconds 120
    }
    throw "timeout waiting for $State, last state $($r.status)"
}
function Check-Result($Condition,[string]$Label){
    if(!$Condition){throw $Label}
    Write-Output "PASS $Label"
}
try {
    $agents=foreach($id in 'lead','worker'){
        @{id=$id;type='generic';entrypoints=@{acp=@{command=@($fixture,$id);protocol='codex-app-server';cwd=$lab}};capabilities=@{acp='supported';sessions='supported'}}
    }
    @{apiVersion='cuemesh.dev/v1';kind='Team';metadata=@{name='handoff-test'};agents=$agents} | ConvertTo-Json -Depth 12 | Set-Content "$manifest\cuemesh.json" -Encoding utf8NoBOM
    $server=Start-Isolated $exe @('serve','--mode','local','--profile','superagent','--dir',$manifest,'--bind','127.0.0.1:0','--web-enabled','false','--owner-pid',"$PID")
    $serverOut=$server.StandardOutput.ReadToEndAsync()
    $serverErr=$server.StandardError.ReadToEndAsync()
    $endpoint="$lab\run\cuemesh.endpoint.json"
    for($i=0;$i -lt 150 -and !(Test-Path $endpoint);$i++){
        if($server.HasExited){throw "server startup failed $($server.StandardError.ReadToEnd())"}
        Start-Sleep -Milliseconds 100
    }
    $record=Get-Content $endpoint -Raw | ConvertFrom-Json
    if($record.pid -ne $server.Id -or $record.bind -notmatch '^127\.0\.0\.1:(\d+)$'){throw 'unexpected endpoint'}
    $port=$Matches[1]
    $base="http://$($record.bind)"
    $sid=(Invoke-Lab POST '/api/v1/sessions' @{agent_id='lead'}).id
    $parent=(Invoke-Lab POST "/api/v1/sessions/$sid/runs" @{content='PRIVATE-leader'}).id
    Wait-State $parent 'running'
    $old=New-Work 'previous' 'ok'
    Wait-State $old.run_id 'running'
    $options=@($port,$parent,'worker','inspect_scene')
    $denied=Start-Isolated $bridge $options 'wrong'
    Check-Result ($denied.WaitForExit(4000) -and $denied.ExitCode -eq 1 -and $denied.StandardError.ReadToEnd().Contains('access denied')) 'unauthorized rejected before IPC'
    $other=Start-Isolated $bridge @('follow',$port,$sid,'worker','inspect_scene') $token 'other'
    Check-Result ($other.WaitForExit(5000) -and $other.ExitCode -eq 1 -and $other.StandardError.ReadToEnd().Contains('account scope mismatch')) 'cross-account scope rejected before IPC'
    $rx=Start-Isolated $fixture @('receiver') 'unused'
    Wait-Line $rx 'LISTEN'
    $recorded=$rx.StandardOutput.ReadToEndAsync()
    $watch=Start-Isolated $bridge $options
    Wait-Line $watch 'READY'
    $dup=Start-Isolated $bridge $options
    Check-Result ($dup.WaitForExit(4000) -and $dup.ExitCode -eq 1) 'second watcher refused'
    $good=New-Work 'success' 'long'
    $again=New-Work 'success' 'long'
    Check-Result ($again.run_id -eq $good.run_id) 'MCP idempotent replay'
    $failed=New-Work 'failure' 'fail'
    $cancel=New-Work 'cancel' 'hold'
    $chat=New-Work 'plain' 'chat'
    $search=New-Work 'search' 'search'
    Wait-State $cancel.run_id 'running'
    Start-Sleep -Milliseconds 1800
    $null=Invoke-Lab POST "/api/v1/runs/$($cancel.run_id)/cancel"
    Wait-State $good.run_id 'completed'
    Wait-State $failed.run_id 'failed'
    Wait-State $cancel.run_id 'cancelled'
    Wait-State $chat.run_id 'completed'
    Wait-State $search.run_id 'completed'
    Start-Sleep -Milliseconds 2400
    if($watch.HasExited){throw "bridge stopped $($watch.StandardError.ReadToEnd())"}
    $null=Invoke-Lab POST "/api/v1/runs/$parent/cancel"
    if(!$watch.WaitForExit(5000) -or $watch.ExitCode -ne 0){throw 'watch did not stop cleanly'}
    if(!$rx.WaitForExit(4000) -or $rx.ExitCode -ne 0){throw 'receiver failed'}
    $raw=$recorded.Result
    $lines=$raw.Trim() -split '\r?\n'
    Check-Result ($lines[-1] -eq 'EOF 0') 'all IPC sessions ended'
    $frames=@($lines | Where-Object {$_ -like '{*'} | ForEach-Object {$_ | ConvertFrom-Json})
    $groups=@($frames | Group-Object {$_.event.session})
    $flows=@(foreach($g in $groups){
        ($g.Group | ForEach-Object {if($_.event.type -eq 'status'){$_.event.status}else{$_.event.type}}) -join ','
    })
    Write-Output "IPC flows $($flows -join ' / ')"
    Check-Result ($groups.Count -eq 3 -and !$raw.Contains($token) -and !$raw.Contains($parent) -and !$raw.Contains($sid)) 'no leaked context, old work, chat, search or duplicate handoffs'
    Check-Result ($flows -contains 'session_start,busy,busy,done,session_end') 'heartbeat and single success'
    Check-Result ($flows -contains 'session_start,busy,failed,session_end') 'failure associated'
    Check-Result ($flows -contains 'session_start,busy,session_end') 'cancellation without success'
    # Exercise the end-user follow launcher with the real isolated headless receiver.
    $install = Join-Path $lab 'Private follow kit'
    $runtime = [IO.Directory]::CreateDirectory("$install\runtime").FullName
    Copy-Item "$Release\together.exe","$Release\cuemesh-shay.exe" $install
    Copy-Item $exe,"$(Split-Path -Parent $exe)\agent-buddy.exe" $runtime
    $scope=@{port=[int]$port; account='default'; session=$sid; worker='worker'; tool='inspect_scene'}
    $scope | ConvertTo-Json | Set-Content "$install\follow.json" -Encoding utf8NoBOM
    $listener=Start-Isolated "$install\together.exe" @('--follow')
    Wait-Line $listener 'READ ONLY'
    Wait-Line $listener 'PASS official'
    Wait-Line $listener 'READY'
    $null=Invoke-Lab DELETE "/api/v1/sessions/$sid"
    Check-Result ($listener.WaitForExit(8000) -and $listener.ExitCode -eq 0) 'follow launcher stops with session; no user login or UI'
}finally{
    foreach($p in $processes){
        if(!$p.HasExited){$p.Kill($true);[void]$p.WaitForExit(5000)}
        $p.Dispose()
    }
    if((Split-Path -Parent $lab) -eq $root -and (Split-Path -Leaf $lab) -match '^Shay isolated [a-f0-9]{32}$'){
        Remove-Item -LiteralPath $lab -Recurse -Force
    }
}
