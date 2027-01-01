<#
.SYNOPSIS
  Local end-to-end check: build -> start Kafka + Connect -> validate config -> run connector -> read records.
.PARAMETER Keep
  Leave the containers running for manual testing, with the Kafka UI on http://localhost:8080 (KAFKA_UI_PORT).
.PARAMETER PluginZip
  Test a prebuilt connector package (open-source or third-party) instead of this project, in any format Fabric
  accepts: .zip, .tar.gz, .tgz, .tar, .jar, or .jar.gz. This project's code is not built or tested; only the Fabric
  settings emulation and the package checks run, then the same local test.
.PARAMETER FabricSource
  The Fabric settings to test, in the format of local/fabric-source.json (default). Use your own file for -PluginZip
  so that the kit's sample is not overwritten. The connector class is taken from its className.
.PARAMETER ExpectRecords
  Records that must arrive on the eventstream topic (default 1 with -PluginZip, 10 for this project).
.PARAMETER DataWaitMinutes
  When fewer records arrive within a minute while the connector is RUNNING (a real source with no new data), ask the
  user to create data in the source and wait up to this many minutes. Default 15 in an interactive terminal, 0 (fail at
  once) when input or output is redirected, as in CI and agent runs.
.EXAMPLE
  ./scripts/local-e2e.ps1 -PluginZip C:\Downloads\my-connector.zip -FabricSource C:\my-fabric-source.json -Keep
#>
param([switch]$Keep, [string]$PluginZip, [string]$FabricSource, [int]$ExpectRecords = 0, [int]$DataWaitMinutes = -1)
$ErrorActionPreference = 'Stop'
# Minutes to wait for the user to create source data when too few records arrive. Default: 15 in an interactive
# terminal, 0 (fail at once) when input or output is redirected, as in CI and agent runs.
if ($DataWaitMinutes -lt 0) {
    $DataWaitMinutes = if ([Console]::IsInputRedirected -or [Console]::IsOutputRedirected) { 0 } else { 15 }
}

$Root = Split-Path -Parent $PSScriptRoot
$ComposeFile = Join-Path $Root 'local/docker-compose.yml'
$Connect = "http://localhost:$(if ($env:CONNECT_PORT) { $env:CONNECT_PORT } else { 8083 })"
$Name = 'custom-connector-local'
$Topic = 'eventstream-target'
$External = [bool]$PluginZip
if ($ExpectRecords -le 0) { $ExpectRecords = if ($External) { 1 } else { 10 } }
$MvnArgs = @('-q', '-B', 'verify')
if ($External) {
    if (-not (Test-Path $PluginZip -PathType Leaf)) { throw "-PluginZip not found: $PluginZip" }
    $PluginZip = (Resolve-Path $PluginZip).Path
    $MvnArgs += "-Dpackage.zip=$PluginZip"
}
if ($FabricSource) {
    if (-not (Test-Path $FabricSource -PathType Leaf)) { throw "-FabricSource not found: $FabricSource" }
    $MvnArgs += "-Dfabric.source=$((Resolve-Path $FabricSource).Path)"
}
# The plugin directory mounted by the worker: this project's target/plugin unless -PluginZip sets it.
Remove-Item Env:PLUGIN_DIR -ErrorAction SilentlyContinue
$PluginDir = $null

function Step($msg) { Write-Host "`n==> $msg" -ForegroundColor Cyan }
function Fail($msg) { throw "FAILED: $msg" }
function Compose { docker compose -f $ComposeFile @args; if ($LASTEXITCODE -ne 0) { Fail "docker compose $args" } }

function Assert-NotFailed {
    try { $status = Invoke-RestMethod "$Connect/connectors/$Name/status" } catch { return }
    if ((@($status.connector.state) + @($status.tasks.state)) -contains 'FAILED') {
        $status | ConvertTo-Json -Depth 5 | Write-Host; Fail 'connector or task FAILED'
    }
}

# Records on the topic, from its end offsets (reads nothing).
function Get-TopicRecordCount {
    $lines = docker compose -f $ComposeFile exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic $Topic 2>$null
    $sum = 0
    foreach ($l in @($lines)) { if ("$l" -match ':(\d+)\s*$') { $sum += [long]$Matches[1] } }
    $sum
}

function Wait-Running {
    $ok = $false
    for ($i = 0; $i -lt 60; $i++) {
        try { $status = Invoke-RestMethod "$Connect/connectors/$Name/status" } catch { Start-Sleep 2; continue }
        $states = @($status.connector.state) + @($status.tasks.state)
        if ($states -contains 'FAILED') { $status | ConvertTo-Json -Depth 5; Fail 'connector or task FAILED' }
        if ($status.tasks.Count -gt 0 -and -not ($states | Where-Object { $_ -ne 'RUNNING' })) { $ok = $true; break }
        Start-Sleep 2
    }
    $status | ConvertTo-Json -Depth 5 | Write-Host
    if (-not $ok) { Fail 'connector did not reach RUNNING' }
}

function Get-CommittedOffsets {
    try { return @((Invoke-RestMethod "$Connect/connectors/$Name/offsets").offsets) } catch { return @() }
}


# Sum of the committed source positions over all partitions (the demo source uses numeric positions).
function Get-CommittedPositions {
    try { $offsets = (Invoke-RestMethod "$Connect/connectors/$Name/offsets").offsets } catch { return 0 }
    $sum = 0
    foreach ($o in $offsets) { $sum += [long]$o.offset.position }
    return $sum
}


$passed = $false
try {
    if ($External) { Step "Fabric settings emulation and package checks for $PluginZip (this project is not built)" }
    else { Step 'Build, unit/contract tests, Fabric emulation and package checks' }
    Push-Location $Root
    try { mvn @MvnArgs; if ($LASTEXITCODE -ne 0) { Fail 'mvn verify (see the errors above: package checks or Fabric settings)' } } finally { Pop-Location }
    # The exact package checked (mvn writes its path; never an older zip left in target/).
    $Zip = Get-Item ((Get-Content (Join-Path $Root 'target/fabric/package-path.txt') -Raw).Trim())
    Write-Host $Zip.FullName
    $Warnings = Join-Path $Root 'target/fabric/package-warnings.txt'
    if (Test-Path $Warnings) { Write-Host "Package warnings (Fabric accepts the package; review these):" -ForegroundColor Yellow; Get-Content $Warnings | Write-Host -ForegroundColor Yellow }

    # Connector config as Fabric + the service would create it from the Fabric settings (written by mvn verify).
    $ConfigJson = Get-Content (Join-Path $Root 'target/fabric/connector.local.json') -Raw
    $Class = ($ConfigJson | ConvertFrom-Json).'connector.class'

    if ($External) {
        Step 'Extract the package for the local worker'
        # A temporary folder with a fixed path inside target/ (git-ignored), recreated on every run. A fixed path matters
        # with Docker Desktop's per-folder file sharing (Hyper-V backend): it asks to share a new folder once, and a
        # random folder name would ask (and block) on every run.
        $PluginDir = Join-Path $Root 'target/plugin-zip'
        if (Test-Path $PluginDir) { Remove-Item -Recurse -Force $PluginDir }
        New-Item -ItemType Directory -Path $PluginDir | Out-Null
        # Like the runtime: extract by file extension (the package checks above already rejected other formats).
        $PackageName = $Zip.Name.ToLowerInvariant()
        if ($PackageName.EndsWith('.jar')) {
            Copy-Item $Zip.FullName $PluginDir
        } elseif ($PackageName.EndsWith('.zip')) {
            Expand-Archive -Path $Zip.FullName -DestinationPath $PluginDir
        } elseif ($PackageName.EndsWith('.tar.gz') -or $PackageName.EndsWith('.tgz') -or $PackageName.EndsWith('.tar')) {
            tar -xf $Zip.FullName -C $PluginDir
            if ($LASTEXITCODE -ne 0) { Fail "tar could not extract $($Zip.Name)" }
        } elseif ($PackageName.EndsWith('.gz')) {
            $source = [IO.File]::OpenRead($Zip.FullName)
            try {
                $gzip = New-Object IO.Compression.GZipStream($source, [IO.Compression.CompressionMode]::Decompress)
                $target = [IO.File]::Create((Join-Path $PluginDir $Zip.BaseName))
                try { $gzip.CopyTo($target) } finally { $target.Dispose(); $gzip.Dispose() }
            } finally { $source.Dispose() }
        } else {
            Fail "unsupported package format: $($Zip.Name)"
        }
        $env:PLUGIN_DIR = $PluginDir
        Write-Host "PLUGIN_DIR=$PluginDir"
    }

    Step 'Start Kafka + Kafka Connect'
    docker compose -f $ComposeFile down -v *> $null
    $services = @('connect') + $(if ($Keep) { @('kafka-ui') } else { @() })
    Compose up -d --build --wait --quiet-pull @services

    Step 'Plugin is loaded'
    $plugins = $null
    for ($i = 0; $i -lt 60 -and -not $plugins; $i++) {
        try { $plugins = Invoke-RestMethod "$Connect/connector-plugins" } catch { Start-Sleep 2 }
    }
    if (-not $plugins) { Fail 'Kafka Connect REST API did not become ready' }
    if ($plugins.class -notcontains $Class) { Fail "$Class not found in /connector-plugins (check className and the plugin directory)" }

    Step 'Validate config (what the service does before creating the connector)'
    $validateBody = ($ConfigJson | ConvertFrom-Json) | Add-Member -PassThru -NotePropertyName name -NotePropertyValue $Name | ConvertTo-Json
    $validation = Invoke-RestMethod -Method Put -ContentType 'application/json' -Body $validateBody `
        "$Connect/connector-plugins/$Class/config/validate"
    if ($validation.error_count -ne 0) {
        $validation.configs.value | Where-Object { $_.errors } | ForEach-Object { Write-Host "$($_.name): $($_.errors)" }
        Fail "config validation reported $($validation.error_count) error(s)"
    }

    Step 'Create connector'
    Invoke-RestMethod -Method Put -ContentType 'application/json' -Body $ConfigJson "$Connect/connectors/$Name/config" | Out-Null

    Step 'Wait for connector and tasks to be RUNNING'
    Wait-Running

    Step "Read $ExpectRecords record(s) from '$Topic'"
    if ($DataWaitMinutes -gt 0) {
        $count = Get-TopicRecordCount
        for ($i = 0; $i -lt 30 -and $count -lt $ExpectRecords; $i++) { Start-Sleep 2; $count = Get-TopicRecordCount }
    }
    if ($DataWaitMinutes -gt 0 -and $count -lt $ExpectRecords) {
        # A real source may simply have no data yet. While the connector is healthy, ask the user to create some.
        Write-Host ("`nOnly $count of $ExpectRecords record(s) so far and the connector is RUNNING: the source probably has no new data.`n" +
            "Create or change data in the source now (for example insert or update rows, or send messages).`n" +
            "Waiting up to $DataWaitMinutes minute(s). Press Ctrl+C to stop.") -ForegroundColor Yellow
        $deadline = (Get-Date).AddMinutes($DataWaitMinutes)
        $last = $count
        while ($count -lt $ExpectRecords -and (Get-Date) -lt $deadline) {
            Start-Sleep 5
            Assert-NotFailed
            $count = Get-TopicRecordCount
            if ($count -ne $last) { Write-Host "  $count of $ExpectRecords record(s) received"; $last = $count }
        }
    }
    $records = docker compose -f $ComposeFile exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 `
        --topic $Topic --from-beginning --max-messages $ExpectRecords --timeout-ms 60000 --property print.key=true 2>$null
    $records | Select-Object -First 10 | Write-Host
    $count = @($records | Where-Object { $_ }).Count
    if ($count -lt $ExpectRecords) { Fail "expected $ExpectRecords record(s) on $Topic, got $count. Is the source reachable, and does it have data?" }

    Step 'Only the eventstream topic was written to'
    $topics = docker compose -f $ComposeFile exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
    $unexpected = $topics | Where-Object { $_ -and $_ -notmatch "^(__consumer_offsets|_connect-.*|$Topic)$" }
    if ($unexpected) { Fail "unexpected topics: $unexpected" }

    if (-not $External) {
        # The demo source uses numeric positions, which can be checked to advance. Sources with opaque positions (such
        # as tokens, cursors or replay IDs) may produce nothing new after the restart, so they get the offsets-kept check.
        $offsets = @()
        for ($i = 0; $i -lt 30 -and $offsets.Count -eq 0; $i++) { $offsets = Get-CommittedOffsets; if ($offsets.Count -eq 0) { Start-Sleep 2 } }
        if ($offsets.Count -eq 0) { Fail 'no committed offsets before restart' }
        $numeric = -not ($offsets | Where-Object { "$($_.offset.position)" -notmatch '^\d+$' })
    }
    if ($External -or -not $numeric) {
        Step 'Restart the connector: it returns to RUNNING and keeps its committed source offsets'
        $partitionsBefore = @(Get-CommittedOffsets | ForEach-Object { $_.partition | ConvertTo-Json -Compress })
        Invoke-RestMethod -Method Post -ContentType 'application/json' "$Connect/connectors/$Name/restart?includeTasks=true" | Out-Null
        Start-Sleep 5
        Wait-Running
        $offsets = @()
        for ($i = 0; $i -lt 30 -and $offsets.Count -eq 0; $i++) { $offsets = Get-CommittedOffsets; if ($offsets.Count -eq 0) { Start-Sleep 2 } }
        if ($offsets.Count -eq 0) { Fail 'no committed source offsets after restart: the connector would re-read everything after every restart or update' }
        $partitionsAfter = @($offsets | ForEach-Object { $_.partition | ConvertTo-Json -Compress })
        $lost = @($partitionsBefore | Where-Object { $partitionsAfter -cnotcontains $_ })
        if ($lost.Count -gt 0) { Fail "committed offsets disappeared after restart for: $($lost -join ', ')" }
        $offsets | Select-Object -First 5 | ConvertTo-Json -Depth 5 -Compress | Write-Host
    } else {
        Step 'Restart the connector and check it resumes from its committed offsets and keeps producing'
        $before = 0
        for ($i = 0; $i -lt 30 -and $before -eq 0; $i++) { $before = Get-CommittedPositions; if ($before -eq 0) { Start-Sleep 2 } }
        if ($before -eq 0) { Fail 'no committed offsets before restart' }
        Invoke-RestMethod -Method Post -ContentType 'application/json' "$Connect/connectors/$Name/restart?includeTasks=true" | Out-Null
        Start-Sleep 5
        Wait-Running
        $after = $before
        for ($i = 0; $i -lt 45 -and $after -le $before; $i++) { Start-Sleep 2; $after = Get-CommittedPositions }
        if ($after -le $before) { Fail "offsets did not advance after restart ($before -> $after)" }
        Write-Host "committed positions advanced after restart: $before -> $after"
    }

    $passed = $true
    Write-Host "`nPASSED." -ForegroundColor Green
    Write-Host "`nSettings to enter in Fabric (target/fabric/fabric-settings.md):`n"
    Get-Content (Join-Path $Root 'target/fabric/fabric-settings.md') | Write-Host
}
finally {
    # On failure, show the worker log before the containers are removed.
    if (-not $passed -and (docker compose -f $ComposeFile ps -aq connect 2>$null)) {
        Write-Host "`n==> Kafka Connect logs (last 300 lines)"
        docker compose -f $ComposeFile logs connect --no-color --tail 300
    }
    if ($Keep) {
        Write-Host "Containers left running. Kafka UI: http://localhost:$(if ($env:KAFKA_UI_PORT) { $env:KAFKA_UI_PORT } else { 8080 })"
        if ($PluginDir) {
            Write-Host "The worker loads the package from $PluginDir. Stop with:"
            Write-Host "  `$env:PLUGIN_DIR='$PluginDir'; docker compose -f local/docker-compose.yml down -v; Remove-Item -Recurse '$PluginDir'"
        } else {
            Write-Host "Stop with: docker compose -f local/docker-compose.yml down -v"
        }
    } else {
        docker compose -f $ComposeFile down -v *> $null
        if ($PluginDir) { Remove-Item -Recurse -Force $PluginDir -ErrorAction SilentlyContinue }
    }
}
