#requires -Version 7.2
param(
    [Parameter(Mandatory)][string]$Destination,
    [Parameter(Mandatory)][string]$BuddyZip,
    [string]$BuildDirectory,
    [Parameter(Mandatory)][string]$CueMeshZip
)
$ErrorActionPreference='Stop'
$root=[IO.Path]::GetFullPath($Destination)
$kit=Join-Path $root 'CueMesh-Shay-0.2.1'
$archive=Join-Path $root 'CueMesh-Shay-Joint-0.2.1-windows-x64.zip'
if((Test-Path $kit) -or (Test-Path $archive)){throw 'Use an unused delivery directory'}
$runtime=[IO.Directory]::CreateDirectory("$kit/runtime").FullName
$env:CARGO_TARGET_DIR=if($BuildDirectory){[IO.Path]::GetFullPath($BuildDirectory)}else{Join-Path $root 'build'}
$env:CARGO_PROFILE_RELEASE_DEBUG='0'
$manifest=Join-Path $PSScriptRoot Cargo.toml
vx cargo build --locked --release --manifest-path $manifest --bins --examples
if($LASTEXITCODE){throw 'Release build failed'}
foreach($exe in 'together.exe','cuemesh-shay.exe'){
    Copy-Item -LiteralPath "$env:CARGO_TARGET_DIR/release/$exe" -Destination $kit
}
if((Get-FileHash -LiteralPath $CueMeshZip).Hash -ne 'D115420E5A6C7F595E0AA3C03B0E763A7EA5441ECB8196E40F9D406E933F91B7'){throw 'CueMesh ZIP mismatch'}
$zip=[IO.Compression.ZipFile]::OpenRead((Resolve-Path -LiteralPath $CueMeshZip).Path)
try{
    [IO.Compression.ZipFileExtensions]::ExtractToFile($zip.GetEntry('cuemesh.exe'),"$runtime/cuemesh.exe")
    [IO.Compression.ZipFileExtensions]::ExtractToFile($zip.GetEntry('LICENSE'),"$runtime/CueMesh-LICENSE.txt")
}finally{$zip.Dispose()}
if((Get-FileHash -LiteralPath $BuddyZip).Hash -ne '0bba3a2f9619773b09f1c212023f19dfd30bc0beee2e92d40bb80fc80f9ce56c'){throw 'Agent Buddy Final archive mismatch'}
$pins = @{
    'agent-buddy.exe' = @('runtime/agent-buddy.exe','1b96ef16a1665da225cb4fb51b20195c0407af9ef0a7db910a9bde2d6b2e2bb2')
    'companion-preview.exe' = @('companion-preview.exe','2c1214de8e73f14bf622d1b48dd8b8f7df0c959ce9953f3e06ea95a442480f9b')
    'Full-Motion.cmd' = @('Full-Motion.cmd','fe0307296ec42a78631ef3b39d8fc34ff0244f1f14125f06d8b94b35929ac024')
    'LICENSE' = @('runtime/Agent-Buddy-LICENSE.txt','cbf302c09c1682531266dc9b97913f6b35117a8d4bf8a63317d2670bdb598b94')
}
$zip=[IO.Compression.ZipFile]::OpenRead((Resolve-Path -LiteralPath $BuddyZip).Path)
try {
    foreach($entry in $pins.Keys) {
        $file=Join-Path $kit $pins[$entry][0]
        [IO.Compression.ZipFileExtensions]::ExtractToFile($zip.GetEntry("Agent-Buddy-Shay-Final/$entry"),$file)
        if((Get-FileHash -LiteralPath $file).Hash -ne $pins[$entry][1]){throw "Unexpected $entry"}
    }
} finally {$zip.Dispose()}
foreach($name in 'README.zh-CN.md','follow.example.json','Start-Demo.cmd','Start-Follow.cmd'){
    Copy-Item -LiteralPath "$PSScriptRoot/$name" -Destination $kit
}
$hashes = Get-ChildItem -LiteralPath $kit -Recurse -File | Sort-Object FullName | ForEach-Object {
    $relative=[IO.Path]::GetRelativePath($kit,$_.FullName).Replace('\','/')
    "$((Get-FileHash -LiteralPath $_.FullName).Hash.ToLowerInvariant())  $relative"
}
$hashes | Set-Content "$kit/SHA256SUMS.txt" -Encoding ascii
[IO.Compression.ZipFile]::CreateFromDirectory($kit,$archive,[IO.Compression.CompressionLevel]::Optimal,$true)
$hash=(Get-FileHash $archive).Hash.ToLowerInvariant()
"$hash  $([IO.Path]::GetFileName($archive))" | Set-Content "$archive.sha256" -Encoding ascii
Write-Output "$archive $hash"
$test=Join-Path $root 'Clean Windows Test'
[IO.Compression.ZipFile]::ExtractToDirectory($archive,$test)
$folder=Join-Path $test ([IO.Path]::GetFileName($kit))
$info=[Diagnostics.ProcessStartInfo]::new("$folder/together.exe")
$info.Environment.Clear()
$info.Environment['SystemRoot']=$env:SystemRoot
$info.Environment['WINDIR']=$env:SystemRoot
$empty=[IO.Directory]::CreateDirectory("$test/Empty PATH").FullName
foreach($var in 'TEMP','TMP','USERPROFILE','HOME','APPDATA','LOCALAPPDATA','PATH'){$info.Environment[$var]=$empty}
$info.UseShellExecute=$false
$info.WorkingDirectory=$folder
$info.CreateNoWindow=$true
$info.RedirectStandardOutput=$true
$info.RedirectStandardError=$true
$info.Arguments='--verify'
$child=[Diagnostics.Process]::Start($info)
$stdout=$child.StandardOutput.ReadToEndAsync()
$stderr=$child.StandardError.ReadToEndAsync()
if(!$child.WaitForExit(110000)){$child.Kill($true);throw 'Demo timeout'}
$stdout.Result | Tee-Object "$root/verification.txt"
if($child.ExitCode -ne 0){throw "Demo failed: $($stderr.Result)"}
if((Get-ChildItem -Force $empty).Count -ne 0){throw 'Temporary data left after shutdown'}
Write-Output 'PASS extracted build exit=0; temporary home empty'
