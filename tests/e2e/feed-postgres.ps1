# Requires PowerShell 7, cargo and PostgreSQL 16+ binaries (no running service needed).
# pwsh -File tests/e2e/feed-postgres.ps1 [-SubscriptionsOnly | -ControlsOnly | -SyncOnly | -EvolutionOnly | -CodingOnly | -ExternalWakesOnly | -SchedulerOnly | -UserTasksOnly | -TenantsOnly | -Benchmark] [-PersistenceOnly] [-PgBin '...'] [-Toolchain '...'] [-UseVx]
# Run as a normal user on platforms where initdb refuses to run as root.
[CmdletBinding(DefaultParameterSetName='Full')]
param(
    [Parameter(ParameterSetName='Full')][switch]$Benchmark,
    [Parameter(ParameterSetName='Subscriptions')][switch]$SubscriptionsOnly,
    [Parameter(ParameterSetName='Controls')][switch]$ControlsOnly,
    [Parameter(ParameterSetName='Sync')][switch]$SyncOnly,
    [Parameter(ParameterSetName='Evolution')][switch]$EvolutionOnly,
    [Parameter(ParameterSetName='Coding')][switch]$CodingOnly,
    [Parameter(ParameterSetName='ExternalWakes')][switch]$ExternalWakesOnly,
    [Parameter(ParameterSetName='Scheduler')][switch]$SchedulerOnly,
    [Parameter(ParameterSetName='UserTasks')][switch]$UserTasksOnly,
    [Parameter(ParameterSetName='TaskStore',Mandatory=$true)]
    [ValidateSet('Channel','DccLock','Lease','Issues')]
    [string]$TaskStoreContract,
    [Parameter(ParameterSetName='Full')][Parameter(ParameterSetName='Tenants')][switch]$PersistenceOnly,
    [Parameter(ParameterSetName='Tenants')][switch]$TenantsOnly,
    [Alias('ViaVx')][switch]$UseVx,
    [Parameter(ParameterSetName='Full')][Parameter(ParameterSetName='Tenants')][string]$HybridCli,
    [string]$PgBin,
    [string]$Toolchain,
    [string]$ScratchParent = [System.IO.Path]::GetTempPath()
)
$ErrorActionPreference = 'Stop'
if ($PersistenceOnly -and $HybridCli) { throw 'HybridCli requires the CLI and server test suite.' }
if (!$PgBin) {
    $init = Get-Command initdb -CommandType Application -ErrorAction SilentlyContinue
    if ($init) { $PgBin = Split-Path $init.Source }
    elseif ($IsWindows) { $PgBin = Join-Path $env:ProgramFiles 'PostgreSQL/16/bin' }
    else { throw 'Pass -PgBin with the PostgreSQL 16+ binary directory.' }
}
$pgCtl = Join-Path $PgBin 'pg_ctl'
$version = & $pgCtl --version
if ($LASTEXITCODE -ne 0 -or $version -notmatch 'PostgreSQL\) (\d+)' -or [int]$Matches[1] -lt 16) {
    throw 'PostgreSQL 16+ is required.'
}
# A wrapper early on PATH can coexist with the real toolchain binary. Select
# one executable so ProcessStartInfo does not receive an array joined by spaces.
$launcher = if ($UseVx) { 'vx' } else { 'cargo' }
$cargoCommand = @(Get-Command $launcher -CommandType Application | Select-Object -First 1)
if ($cargoCommand.Count -eq 0) { throw "$launcher executable not found." }
$cargo = $cargoCommand[0].Source
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
# Resolve-Path can retain a trailing separator for a directory on Unix. The
# cleanup guard compares normalized paths or rejects its own valid scratch dir.
$scratch = [System.IO.Path]::TrimEndingDirectorySeparator((Resolve-Path -LiteralPath $ScratchParent).ProviderPath)
$leaf = 'cuemesh-feed-pg-' + [Guid]::NewGuid().ToString('N')
$root = Join-Path $scratch $leaf
$data = Join-Path $root 'data'
$log = Join-Path $root 'postgres.log'
$role = 'feed_check'
$secret = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
$started = $false
$clusterProcess = $null

function Invoke-RustTest([string[]]$TestArgs, [string]$RequiredTest, [string]$Package = 'cuemesh-persist') {
    # Pass the disposable DSN to the child only. Do not fall back to an
    # externally configured DSN or change the caller's environment.
    Write-Host "Running $Package test command: $($TestArgs -join ' ')"
    $info = [System.Diagnostics.ProcessStartInfo]::new($cargo)
    $info.WorkingDirectory = $repo
    $info.UseShellExecute = $false
    $info.CreateNoWindow = $true
    $info.RedirectStandardOutput = [bool]$RequiredTest
    $info.Environment['CUEMESH_TEST_POSTGRES_DSN'] = $dsn
    $profileRoot = Join-Path $root ([Guid]::NewGuid().ToString('N'))
    $info.Environment['CUEMESH_HOME'] = Join-Path $profileRoot 'home'
    $info.Environment['CUEMESH_ACCOUNTS_DIR'] = Join-Path $profileRoot 'accounts'
    $info.Environment['CUEMESH_PERSONAL_DIR'] = Join-Path $profileRoot 'personal'
    if ($UseVx) { $info.ArgumentList.Add('cargo') }
    if ($Toolchain) { $info.ArgumentList.Add("+$Toolchain") }
    foreach ($arg in (@('test', '--locked', '-p', $Package) + $TestArgs)) {
        $info.ArgumentList.Add($arg)
    }
    $child = [System.Diagnostics.Process]::Start($info)
    try {
        if ($RequiredTest) {
            $testOutput = $child.StandardOutput.ReadToEnd()
            Write-Host $testOutput
        }
        $child.WaitForExit()
        if ($child.ExitCode -ne 0) { throw "cargo test failed ($($child.ExitCode))" }
        if ($RequiredTest -and $testOutput -notmatch "(?m)^test $([regex]::Escape($RequiredTest)) \.\.\. ok\s*$") {
            throw "cargo did not report a passing $RequiredTest test"
        }
    } finally { $child.Dispose() }
}

function Invoke-SubscriptionTests {
    Invoke-RustTest @('--test', 'subscriptions', 'postgres_subscription_contract', '--', '--ignored', '--exact', '--format=pretty') 'postgres_subscription_contract'
    $live = 'live::tests::live_postgres_workers_share_notifications'
    Invoke-RustTest @('--lib', $live, '--', '--ignored', '--exact', '--format=pretty') $live
}

function Invoke-TenantContracts {
    $test = 'postgres_rejects_bypass_role_for_shared_storage'
    Invoke-RustTest @('--test','tenants',$test,'--','--ignored','--exact','--format=pretty') $test
    # The queue and authorization contracts require independent, empty stores.
    # Give each a fresh namespace under the same non-bypass login.
    $cases = @(
        @{ Schema='cm_upgrade'; Target=@('--lib'); Test='postgres_store::tests::postgres_upgrades_notification_history_and_guards_new_tables' }
        @{ Schema='cm_controls'; Target=@('--test','run_control'); Test='import::postgres_import_keeps_control_and_journal_receipts' }
        @{ Schema='cm_scheduler'; Target=@('--test','scheduler_integration'); Test='postgres_import_keeps_wakes_rewinds_and_sync' }
        @{ Schema='cm_checkpoints'; Target=@('--test','task_checkpoints'); Test='postgres_import_keeps_held_team_receipts' }
        @{ Schema='cm_lease'; Target=@('--lib'); Test='tests::deferred_team_fences_the_earlier_claim_in_postgres' }
        @{ Schema='cm_lock'; Target=@('--lib'); Test='tests::dcc_lock_serializes_same_host_and_allows_distinct_hosts_in_postgres' }
        @{ Schema='cm_issues'; Target=@('--lib'); Test='issues::tests::postgres_issue_store_contract' }
        @{ Schema='cm_handoff'; Target=@('--test','handoff'); Test='postgres_handoff_contract' }
        @{ Schema='cm_channel'; Target=@('--test','prompt_recovery'); Test='postgres_channel_admission_recovery' }
        @{ Schema='cm_live'; Target=@('--lib'); Test='live::tests::postgres_shared_pool_isolates_account_wakes' }
        @{ Schema='cm_coding'; Target=@('--lib'); Test='automation_mcp::coding_thread::tests::postgres_coding_dispatch_and_delivery_are_durable_across_connections'; Package='cuemesh-server' }
        @{ Schema='cm_hybrid'; Target=@('--test','hybrid_memory'); Test='postgres_hybrid_memory_contract' }
        @{ Schema='cm_hybrid_import'; Target=@('--test','hybrid_memory'); Test='postgres_import_keeps_scoped_outbox_and_hub_rls' }
        @{ Schema='cm_root'; Target=@('--test','tenants'); Test='postgres_tenant_isolation_and_import' }
        @{ Schema='cm_http'; Target=@('--lib'); Test='quotas::tests::postgres_tenant_http_contract'; Package='cuemesh-server' }
        @{ Schema='cm_identity'; Target=@('--lib'); Test='identity::tests::tenants::postgres_maps_external_users_to_their_account'; Package='cuemesh-server' }
        @{ Schema='cm_hybrid_cycle'; Target=@('--lib'); Test='sync::tests::hybrid::postgres_hub_and_sqlite_accounts_converge'; Package='cuemesh-server' }
        @{ Schema='cm_hybrid_permissions'; Target=@('--lib'); Test='sync::tests::hybrid::postgres_hub_separates_personal_team_and_foreign_grants'; Package='cuemesh-server' }
        @{ Schema='cm_import'; Target=@('--test','postgres_import'); Test='postgres_offline_import_uses_registered_sources'; Package='cuemesh-cli' }
    )
    if ($PersistenceOnly) {
        $cases = @($cases | Where-Object { !$_.Package })
    }
    $setup = 'CREATE ROLE cm_test_app NOLOGIN NOSUPERUSER NOBYPASSRLS; GRANT CREATE ON DATABASE postgres TO cm_test_app;'
    foreach ($case in $cases) {
        $setup += " CREATE SCHEMA $($case.Schema) AUTHORIZATION cm_test_app;"
    }
    if ($HybridCli) { $setup += " CREATE SCHEMA cm_process AUTHORIZATION cm_test_app;" }
    # initdb gives the bootstrap role superuser privileges. Exercise RLS as
    # a normal application role with no ability to bypass it.
    $info = [System.Diagnostics.ProcessStartInfo]::new((Join-Path $PgBin 'psql'))
    $info.UseShellExecute = $false
    $info.CreateNoWindow = $true
    $info.Environment['PGPASSWORD'] = $secret
    foreach ($arg in @('-X','-q','-h','127.0.0.1','-p',"$port",'-d','postgres','-U',$role,
            '-v','ON_ERROR_STOP=1','-c',$setup)) {
        $info.ArgumentList.Add($arg)
    }
    $child = [System.Diagnostics.Process]::Start($info)
    try {
        $child.WaitForExit()
        if ($child.ExitCode -ne 0) { throw 'Could not prepare tenant test role.' }
    } finally { $child.Dispose() }
    $prefix = $dsn + '&options=-crole%3Dcm_test_app%20-csearch_path%3D'
    foreach ($case in $cases) {
        $dsn = $prefix + $case.Schema
        $package = $case.Package ?? 'cuemesh-persist'
        Invoke-RustTest ($case.Target + @($case.Test,'--','--ignored','--exact','--format=pretty')) $case.Test $package
    }
    if ($HybridCli) {
        $python = if ($UseVx) { $cargo } else { (Get-Command python -CommandType Application | Select-Object -First 1).Source }
        $info = [System.Diagnostics.ProcessStartInfo]::new($python)
        $info.WorkingDirectory = $repo
        $info.UseShellExecute = $false
        $info.CreateNoWindow = $true
        $info.Environment['CUEMESH_TEST_POSTGRES_DSN'] = $prefix + 'cm_process'
        $info.Environment['CUEMESH_ACCOUNTS_DIR'] = Join-Path $root 'cli-accounts'
        if ($UseVx) { $info.ArgumentList.Add('python') }
        foreach ($arg in @('-B','tests/e2e/hybrid-sync.py','--binary',(Resolve-Path -LiteralPath $HybridCli).ProviderPath,'--postgres-hub')) {
            $info.ArgumentList.Add($arg)
        }
        $child = [System.Diagnostics.Process]::Start($info)
        try {
            $child.WaitForExit()
            if ($child.ExitCode -ne 0) { throw 'Hybrid CLI verification failed.' }
        } finally { $child.Dispose() }
    }
}

try {
    New-Item -ItemType Directory -Path $root | Out-Null
    if (!$IsWindows) {
        & chmod 700 $root
        if ($LASTEXITCODE -ne 0) { throw 'Cannot make scratch directory private.' }
    }
    $initDb = Join-Path $PgBin 'initdb'
    $pwfile = Join-Path $root 'init-password'
    try {
        Set-Content -LiteralPath $pwfile -Encoding ascii -Value $secret
        & $initDb -D $data -U $role --auth=scram-sha-256 "--pwfile=$pwfile" --encoding=UTF8 --no-locale
        if ($LASTEXITCODE -ne 0) { throw 'Failed to initialize the disposable cluster.' }
    } finally { Remove-Item -LiteralPath $pwfile -ErrorAction SilentlyContinue }
    # Ask the OS for an unused loopback port. If another process claims it
    # before pg_ctl binds, startup must fail; never connect to that process.
    $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
    $listener.Start()
    try { $port = $listener.LocalEndpoint.Port } finally { $listener.Stop() }
    Add-Content -LiteralPath (Join-Path $data 'postgresql.auto.conf') -Encoding utf8NoBOM -Value @"
listen_addresses = '127.0.0.1'
unix_socket_directories = ''
port = $port
"@
    if ($TenantsOnly) {
        Add-Content -LiteralPath (Join-Path $data 'postgresql.auto.conf') -Encoding utf8NoBOM -Value @"
shared_buffers = '16MB'
max_connections = 24
"@
    }
    & $pgCtl -D $data -l $log -w start
    if ($LASTEXITCODE -ne 0) {
        # No client has connected yet. Preserve the startup diagnostic before
        # finally removes the disposable cluster.
        if (Test-Path -LiteralPath $log) { Get-Content -LiteralPath $log -Tail 12 }
        throw 'Failed to start the disposable cluster.'
    }
    $started = $true
    if ($IsWindows) {
        # pg_ctl can observe the PID file disappear before Windows releases
        # the server's working directory. Keep the original process handle.
        $postmaster = [int](Get-Content -LiteralPath (Join-Path $data 'postmaster.pid') -TotalCount 1)
        $clusterProcess = [System.Diagnostics.Process]::GetProcessById($postmaster)
        $null = $clusterProcess.Handle
    }
    $dsn = "postgresql://${role}:${secret}@127.0.0.1:${port}/postgres?sslmode=disable"
    Write-Host "Testing on $version, loopback only."
    if ($TaskStoreContract) {
        # Each contract needs a fresh queue. Run exactly one per disposable
        # cluster. The caller cannot supply a database or arbitrary test name.
        $test = switch ($TaskStoreContract) {
            'Channel' { 'postgres_channel_admission_recovery' }
            'DccLock' { 'tests::dcc_lock_serializes_same_host_and_allows_distinct_hosts_in_postgres' }
            'Lease'   { 'tests::deferred_team_fences_the_earlier_claim_in_postgres' }
            'Issues'  { 'issues::tests::postgres_issue_store_contract' }
        }
        $target = if ($TaskStoreContract -eq 'Channel') { @('--test', 'prompt_recovery') } else { @('--lib') }
        Invoke-RustTest (@($target) + @($test, '--', '--ignored', '--exact', '--format=pretty')) $test
        return
    }
    if ($UserTasksOnly -or $PSCmdlet.ParameterSetName -eq 'Full') {
        $test = 'postgres_store::user_task_store::postgres_user_tasks_upgrade_and_replay'
        Invoke-RustTest @('--lib', $test, '--', '--ignored', '--exact', '--format=pretty') $test
        if ($UserTasksOnly) { return }
    }
    if ($CodingOnly) {
        $test = 'automation_mcp::coding_thread::tests::postgres_coding_dispatch_and_delivery_are_durable_across_connections'
        Invoke-RustTest @('--lib', $test, '--', '--ignored', '--exact', '--format=pretty') $test 'cuemesh-server'
        return
    }
    if ($TenantsOnly) {
        Invoke-TenantContracts
        return
    }
    if ($EvolutionOnly) {
        $test = 'context_recall::tests::evolution::independent_postgres_writers_cannot_commit_the_same_approval'
        Invoke-RustTest @('--lib', $test, '--', '--ignored', '--exact', '--format=pretty') $test 'cuemesh-server'
        return
    }
    if ($ControlsOnly) {
        # The first three tests use their own schemas. Leave the fresh public
        # schema to the handoff contract, which claims actual queued children.
        foreach ($test in @('postgres_checks_history_and_retries_the_entire_pending_range',
            'postgres_runtime_capacity_claim_waiting_reason_and_cancel_contract')) {
            Invoke-RustTest @('--test', 'migrations', $test, '--', '--ignored', '--exact', '--format=pretty') $test
        }
        Invoke-RustTest @('--test', 'run_control', 'postgres_control_contract', '--', '--ignored', '--exact', '--format=pretty') 'postgres_control_contract'
        Invoke-RustTest @('--test', 'handoff', 'postgres_handoff_contract', '--', '--ignored', '--exact', '--format=pretty') 'postgres_handoff_contract'
        return
    }
    if ($SubscriptionsOnly) {
        Invoke-SubscriptionTests
        return  # finally still shuts down and removes this cluster.
    }
    if ($SyncOnly) {
        Invoke-RustTest @('--test', 'hybrid_memory', 'postgres_hybrid_memory_contract', '--', '--ignored', '--exact', '--format=pretty') 'postgres_hybrid_memory_contract'
        Invoke-RustTest @('--test', 'sync', 'postgres_sync_contract', '--', '--ignored', '--exact', '--format=pretty') 'postgres_sync_contract'
        return
    }
    Invoke-RustTest @('--test', 'external_wakes', 'postgres_external_wake_contract', '--', '--ignored', '--exact', '--format=pretty') 'postgres_external_wake_contract'
    if ($ExternalWakesOnly) { return }
    # The feed contract expects an empty global feed. Then test recovery while
    # the scheduler queue is still empty; run the resume fixtures afterwards.
    Invoke-RustTest @('--test', 'migrations', 'postgres_checks_history_and_retries_the_entire_pending_range', '--', '--ignored', '--exact')
    Invoke-RustTest @('--test', 'migrations', 'postgres_runtime_capacity_claim_waiting_reason_and_cancel_contract', '--', '--ignored', '--exact')
    Invoke-RustTest @('--test', 'notifications', 'postgres_notification_contract', '--', '--ignored', '--exact', '--format=pretty') 'postgres_notification_contract'
    $checkpointTest = 'postgres_checkpoint_rewind_and_reconciliation'
    Invoke-RustTest @('--test', 'task_checkpoints', $checkpointTest, '--', '--ignored', '--exact', '--format=pretty') $checkpointTest
    $schedulerTest = 'postgres_scheduler_upgrade_and_rewind'
    Invoke-RustTest @('--test', 'scheduler_integration', $schedulerTest, '--', '--ignored', '--exact', '--format=pretty') $schedulerTest
    if ($SchedulerOnly) {
        # The legacy handoff fixture owns the default schema and its queue.
        Invoke-RustTest @('--test', 'handoff', 'postgres_handoff_contract', '--', '--ignored', '--exact', '--format=pretty') 'postgres_handoff_contract'
        return
    }
    Invoke-RustTest @('--test', 'app_registry', 'postgres_app_registry_contract', '--', '--ignored', '--exact', '--format=pretty') 'postgres_app_registry_contract'
    Invoke-RustTest @('--test', 'run_control', 'postgres_control_contract', '--', '--ignored', '--exact', '--format=pretty') 'postgres_control_contract'
    Invoke-RustTest @('--lib', 'feed::tests::postgres_feed_memory_contract', '--', '--ignored', '--exact')
    Invoke-RustTest @('--test', 'prompt_recovery', 'postgres_uncertain_prompt_restart', '--', '--ignored', '--exact')
    Invoke-RustTest @('--test', 'prompt_recovery', 'postgres_runtime_fallback_requeue_and_side_effect_guard', '--', '--ignored', '--exact')
    Invoke-RustTest @('--lib', 'resume::tests::postgres_resume_contract', '--', '--ignored', '--exact')
    Invoke-RustTest @('--test', 'feed_database', 'postgres_concurrent_', '--', '--ignored')
    Invoke-SubscriptionTests
    if ($Benchmark) {
        Invoke-RustTest @('--test', 'feed_database', 'postgres_feed_read_benchmark', '--', '--ignored', '--exact', '--nocapture')
    }
    # Last: these leave this database in the hub sync role.
    Invoke-RustTest @('--test', 'hybrid_memory', 'postgres_hybrid_memory_contract', '--', '--ignored', '--exact', '--format=pretty') 'postgres_hybrid_memory_contract'
    Invoke-RustTest @('--test', 'sync', 'postgres_sync_contract', '--', '--ignored', '--exact', '--format=pretty') 'postgres_sync_contract'
    Invoke-TenantContracts
} finally {
    if ($started -or (Test-Path -LiteralPath (Join-Path $data 'postmaster.pid'))) {
        & $pgCtl -D $data -m fast -w stop
        if ($LASTEXITCODE -ne 0) { throw "Could not stop owned cluster; retained for cleanup: $root" }
        if ($clusterProcess) {
            try {
                if (!$clusterProcess.WaitForExit(10000)) { throw "PostgreSQL process has not exited: $root" }
            } finally { $clusterProcess.Dispose() }
        }
    }
    if (Test-Path -LiteralPath $root) {
        $resolved = [System.IO.Path]::TrimEndingDirectorySeparator((Resolve-Path -LiteralPath $root).ProviderPath)
        if ((Split-Path -Parent $resolved) -ne $scratch -or (Split-Path -Leaf $resolved) -ne $leaf) {
            throw 'Unexpected scratch directory. Skipping cleanup.'
        }
        Remove-Item -LiteralPath $root -Force -Recurse
        Write-Host 'Removed disposable PostgreSQL cluster.'
    }
}
