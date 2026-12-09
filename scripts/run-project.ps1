[CmdletBinding()]
param(
    [ValidateSet('Demo', 'Real')][string]$Mode = 'Demo',
    [string]$SourceDir = '',
    [ValidateRange(1, 10000)][int]$PreviewRows = 1000,
    [switch]$Stop,
    [switch]$Build,
    [switch]$StopAfter,
    [switch]$NoOpen
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$dockerExe = Join-Path $env:ProgramFiles 'Docker/Docker/resources/bin/docker.exe'
if (-not (Test-Path -LiteralPath $dockerExe)) {
    $dockerCommand = Get-Command docker -ErrorAction SilentlyContinue
    if (-not $dockerCommand) { throw 'Install Docker Desktop first.' }
    $dockerExe = $dockerCommand.Source
}
$composeArgs = @('compose', '--project-name', 'docker', '--env-file', (Join-Path $repoRoot 'docker/.env'),
                 '-f', (Join-Path $repoRoot 'docker/docker-compose.yml'))
$services = @('minio', 'spark-master', 'spark-worker-1', 'spark-worker-2')

function Get-DockerDesktopExecutable {
    # ProgramFiles can refer to the x86 directory in a 32-bit caller.
    # Prefer the installation containing the CLI already selected above.
    $candidates = @([IO.Path]::GetFullPath((Join-Path (Split-Path -Parent $dockerExe) '..\..\Docker Desktop.exe')))
    foreach ($base in @($env:ProgramW6432, $env:ProgramFiles, ${env:ProgramFiles(x86)})) {
        if ($base) { $candidates += Join-Path $base 'Docker\Docker\Docker Desktop.exe' }
    }
    if ($env:LOCALAPPDATA) {
        $candidates += Join-Path $env:LOCALAPPDATA 'Programs\Docker\Docker\Docker Desktop.exe'
    }
    foreach ($candidate in @($candidates | Select-Object -Unique)) {
        if (Test-Path -LiteralPath $candidate -PathType Leaf) { return (Resolve-Path -LiteralPath $candidate).Path }
    }
    throw ('Docker Desktop executable not found. Checked: ' + ($candidates -join '; '))
}

function Invoke-DockerChecked {
    param([string[]]$DockerArgs, [string]$LogFile = '')
    $previousPreference = $ErrorActionPreference
    try {
        # Native stderr must not abort PowerShell 5.1 before exit-code handling.
        $ErrorActionPreference = 'Continue'
        if ($LogFile) {
            & $dockerExe @DockerArgs *> $LogFile
            $commandExit = $LASTEXITCODE
            Get-Content -LiteralPath $LogFile -Tail 16 | ForEach-Object { Write-Host $_ }
        } else {
            & $dockerExe @DockerArgs
            $commandExit = $LASTEXITCODE
        }
    } finally { $ErrorActionPreference = $previousPreference }
    if ($commandExit -ne 0) { throw "Docker command failed (exit $commandExit). Log: $LogFile" }
}

function Test-DockerEngine {
    $previousPreference = $ErrorActionPreference
    try {
        $ErrorActionPreference = 'Continue'
        & $dockerExe info --format '{{.ServerVersion}}' 2>$null | Out-Null
        return ($LASTEXITCODE -eq 0)
    } finally { $ErrorActionPreference = $previousPreference }
}

function Get-RunningWslNames {
    param([string]$WslExe)
    $previousPreference = $ErrorActionPreference
    try {
        $ErrorActionPreference = 'Continue'
        $names = @(& $WslExe --list --running --quiet 2>$null)
        if ($LASTEXITCODE -ne 0) { throw 'Cannot inspect WSL; leaving its VM untouched.' }
        return @($names | ForEach-Object { ($_ -replace "`0", '').Trim() } | Where-Object { $_ })
    } finally { $ErrorActionPreference = $previousPreference }
}

function Stop-ProjectServices {
    if (Test-DockerEngine) {
        $projectIds = @(Invoke-DockerChecked -DockerArgs @('ps', '-q', '--filter', 'label=com.docker.compose.project=docker'))
        if ($projectIds.Count) { Invoke-DockerChecked -DockerArgs (@('stop') + $projectIds) }
        $remaining = @(Invoke-DockerChecked -DockerArgs @('ps', '-q'))
        if ($remaining.Count) {
            Write-Warning 'Project stopped. Other containers are running, so Docker Desktop and WSL stay on.'
            return
        }
    }
    if (Get-Process -Name 'Docker Desktop', 'com.docker.backend' -ErrorAction SilentlyContinue) {
        Invoke-DockerChecked -DockerArgs @('desktop', 'stop', '--timeout', '30')
    }
    $wslCommand = Get-Command wsl.exe -ErrorAction SilentlyContinue
    if ($wslCommand) {
        foreach ($name in @(Get-RunningWslNames $wslCommand.Source)) {
            if ($name -in @('docker-desktop', 'docker-desktop-data')) {
                & $wslCommand.Source --terminate $name
                if ($LASTEXITCODE -ne 0) { throw "Could not stop Docker WSL distribution: $name" }
            }
        }
        if (@(Get-RunningWslNames $wslCommand.Source).Count -eq 0) {
            & $wslCommand.Source --shutdown
            if ($LASTEXITCODE -ne 0) { throw 'WSL shutdown failed.' }
        } else { Write-Host 'Other WSL distributions stay running.' }
    }
    Write-Host 'Project stopped. Containers, data, volumes and local evidence are preserved.'
}

function Get-PublishedPort {
    param($ServiceConfig, [int]$Target)
    $mapping = @($ServiceConfig.ports | Where-Object { [int]$_.target -eq $Target })
    if ($mapping.Count -ne 1) { throw "Missing/ambiguous port mapping for $Target" }
    return [int]$mapping[0].published
}

# Dot-sourcing exposes helpers for offline checks without starting services.
if ($MyInvocation.InvocationName -eq '.') { return }
if ($Stop) { Stop-ProjectServices; return }
if (-not (Test-Path -LiteralPath (Join-Path $repoRoot 'docker/.env'))) {
    throw 'Create docker/.env from docker/.env.example and configure local credentials first.'
}

$sourceContainer = ''
if ($Mode -eq 'Real') {
    if (-not $SourceDir) {
        $SourceDir = Join-Path $repoRoot '79rows'
        if (-not (Test-Path -LiteralPath $SourceDir)) { $SourceDir = Join-Path $repoRoot 'data/raw/cicids2017' }
    } elseif (-not [IO.Path]::IsPathRooted($SourceDir)) { $SourceDir = Join-Path $repoRoot $SourceDir }
    $sourceAbsolute = (Resolve-Path -LiteralPath $SourceDir).Path
    $prefix = $repoRoot.TrimEnd('\', '/') + [IO.Path]::DirectorySeparatorChar
    if (-not $sourceAbsolute.StartsWith($prefix, [StringComparison]::OrdinalIgnoreCase)) {
        throw 'SourceDir must be inside this repository so the read-only /workspace mount can access it.'
    }
    $csvFiles = @(Get-ChildItem -LiteralPath $sourceAbsolute -File -Filter '*.csv')
    if ($csvFiles.Count -ne 8) { throw 'Real mode requires exactly the eight original 79-column CSVs.' }
    $sourceContainer = '/workspace/' + $sourceAbsolute.Substring($prefix.Length).Replace('\', '/')
}

$runId = $Mode.ToLowerInvariant() + '-' + (Get-Date -Format 'yyyyMMdd-HHmmss') + '-' + [guid]::NewGuid().ToString('N').Substring(0, 8)
$batchId = [guid]::NewGuid().ToString('N')
$runDirectory = Join-Path $repoRoot "docs/evidence/local/$runId"
New-Item -ItemType Directory -Path $runDirectory -ErrorAction Stop | Out-Null
$containerDirectory = "/tmp/$runId"
$containerReport = "$containerDirectory/pipeline-report.json"
$workflowStarted = $false
$openedDocker = $false
Push-Location $repoRoot
try {
    Write-Host "Mode: $Mode. Evidence: $runDirectory"
    Write-Host ('Windows free RAM: {0:N0} MiB' -f ((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1024))
    if ($Mode -eq 'Real') { Write-Host 'REAL mode audits/uploads eight CSVs, writes a NEW output run, and exports only CSV previews. This is one processing run, not a repeated benchmark.' }
    if (-not (Test-DockerEngine)) {
        $desktopExe = Get-DockerDesktopExecutable
        Write-Host "Starting Docker Desktop: $desktopExe"
        Start-Process -FilePath $desktopExe -WindowStyle Hidden
        $openedDocker = $true
        $engineReady = $false
        foreach ($attempt in 1..60) {
            if (Test-DockerEngine) { $engineReady = $true; break }
            Start-Sleep -Seconds 2
        }
        if (-not $engineReady) { throw 'Docker engine did not become ready.' }
    }
    Invoke-DockerChecked -DockerArgs ($composeArgs + @('config', '--quiet'))
    $resolved = (Invoke-DockerChecked -DockerArgs ($composeArgs + @('config', '--format', 'json'))) | ConvertFrom-Json
    $minioPort = Get-PublishedPort $resolved.services.minio 9000
    $consolePort = Get-PublishedPort $resolved.services.minio 9001
    $masterPort = Get-PublishedPort $resolved.services.'spark-master' 8080
    $masterUrl = "http://localhost:$masterPort"
    $consoleUrl = "http://localhost:$consolePort"
    $bucket = $resolved.services.'spark-master'.environment.MINIO_BUCKET
    $existingMaster = $null
    try { $existingMaster = Invoke-RestMethod "$masterUrl/json/" -TimeoutSec 3 } catch { }
    if ($existingMaster -and @($existingMaster.activeapps).Count) { throw 'A Spark application is already running; let it finish before this workflow.' }
    $engineInfo = (Invoke-DockerChecked -DockerArgs @('info', '--format', '{{json .}}')) | ConvertFrom-Json
    Write-Host ('Docker: {0} CPU, {1:N2} GiB RAM' -f $engineInfo.NCPU, ($engineInfo.MemTotal / 1GB))
    Invoke-DockerChecked -DockerArgs @('ps', '--format', '{{.Names}} {{.Status}}')
    $existingServices = 0
    foreach ($service in $services) {
        if (@(Invoke-DockerChecked -DockerArgs ($composeArgs + @('ps', '-a', '-q', $service))).Count) { $existingServices++ }
    }
    $workflowStarted = $true
    if ($existingServices -eq 4 -and -not $Build) {
        Write-Host 'Starting the existing four containers with their current images.'
        Invoke-DockerChecked -DockerArgs ($composeArgs + @('start') + $services)
    } else {
        Write-Host 'Building images and creating/refreshing the four project services.'
        Invoke-DockerChecked -DockerArgs ($composeArgs + @('up', '-d', '--build') + $services) -LogFile (Join-Path $runDirectory 'startup.log')
    }
    $servicesReady = $false
    foreach ($attempt in 1..60) {
        try {
            $minio = Invoke-WebRequest "http://localhost:$minioPort/minio/health/live" -UseBasicParsing -TimeoutSec 3
            $master = Invoke-RestMethod "$masterUrl/json/" -TimeoutSec 3
            if ($minio.StatusCode -eq 200 -and @($master.workers | Where-Object state -eq 'ALIVE').Count -eq 2) { $servicesReady = $true; break }
        } catch { }
        Start-Sleep -Seconds 2
    }
    if (-not $servicesReady) { throw 'MinIO/Spark did not become ready with two ALIVE workers.' }
    if (@($master.activeapps).Count) { throw 'Another Spark application started; refusing a concurrent run.' }
    Write-Host "Spark UI: $masterUrl ; MinIO Console: $consoleUrl"
    if (-not $NoOpen) { Start-Process $masterUrl; Start-Process $consoleUrl }
    $jobArgs = $composeArgs + @('exec', '-T', '-e', "BATCH_ID=$batchId", '-e', "SPARK_APP_NAME=$runId")
    $audit = $null
    if ($Mode -eq 'Demo') {
        Write-Host 'Running the existing 12-record synthetic pipeline. Watch Spark UI.'
        Invoke-DockerChecked -DockerArgs ($jobArgs + @('spark-master', 'python3', '-m', 'tests.smoke_pipeline', '--execute', '--report', $containerReport)) -LogFile (Join-Path $runDirectory 'processing.log')
    } else {
        $auditPath = "$containerDirectory/source-audit.json"
        Invoke-DockerChecked -DockerArgs ($composeArgs + @('exec', '-T', 'spark-master', 'python3', '-m', 'processing.audit_source', '--source-dir', $sourceContainer, '--report', $auditPath, '--workers', '2')) -LogFile (Join-Path $runDirectory 'source-audit.log')
        Invoke-DockerChecked -DockerArgs ($composeArgs + @('cp', "spark-master:$auditPath", (Join-Path $runDirectory 'source-audit.json')))
        $audit = Get-Content (Join-Path $runDirectory 'source-audit.json') -Raw -Encoding UTF8 | ConvertFrom-Json
        if (-not $audit.structurally_ready_for_upload) { throw 'Source audit failed; no real upload/processing will be started.' }
        $uploadArgs = $composeArgs + @('exec', '-T', 'spark-master', 'python3', '-m', 'storage.upload_minio', '--source-dir', $sourceContainer, '--audit-report', $auditPath)
        Invoke-DockerChecked -DockerArgs $uploadArgs -LogFile (Join-Path $runDirectory 'upload-plan.log')
        Invoke-DockerChecked -DockerArgs ($composeArgs + @('exec', '-T', 'spark-master', 'python3', '-c', 'from scripts.export_output_preview import ensure_bucket; ensure_bucket()')) -LogFile (Join-Path $runDirectory 'bucket-setup.log')
        Invoke-DockerChecked -DockerArgs ($uploadArgs + @('--execute')) -LogFile (Join-Path $runDirectory 'upload.log')
        $outputBase = "s3a://$bucket/runs/$runId"
        $jobArgs += @('-e', 'SPARK_EXECUTOR_MEMORY=2g', '-e', 'SPARK_STORAGE_LEVEL=DISK_ONLY', '-e', 'SPARK_CACHE_BATCH_SIZE=1000', '-e', "INPUT_PATH=s3a://$bucket/raw/cicids2017/*.csv")
        foreach ($entry in @{CLEANED_PATH='cleaned'; FEATURES_PATH='features'; AGGREGATES_PATH='aggregates'; QUARANTINE_PATH='quarantine'; REJECTED_PATH='rejected'; REPORT_PATH='report'; PERFORMANCE_PATH='performance'}.GetEnumerator()) {
            $jobArgs += @('-e', "$($entry.Key)=$outputBase/$($entry.Value)")
        }
        Write-Host 'Processing the real dataset into a NEW run. Watch Spark UI; inspect processing.log if it fails.'
        Invoke-DockerChecked -DockerArgs ($jobArgs + @('spark-master', 'python3', '-m', 'processing.main', '--execute', '--local-report', $containerReport)) -LogFile (Join-Path $runDirectory 'processing.log')
    }
    $localReport = Join-Path $runDirectory 'pipeline-report.json'
    Invoke-DockerChecked -DockerArgs ($composeArgs + @('cp', "spark-master:$containerReport", $localReport))
    $report = Get-Content -LiteralPath $localReport -Raw -Encoding UTF8 | ConvertFrom-Json
    if ($report.run_status -ne 'VERIFIED') { throw 'Pipeline did not return VERIFIED.' }
    if ($Mode -eq 'Real') {
        if ($report.input_records -ne $audit.input_records -or @($report.files).Count -ne @($audit.files).Count) { throw 'Spark input differs from the source audit.' }
        foreach ($source in $audit.files) {
            $matching = @($report.files | Where-Object source_file -eq $source.source_file)
            if ($matching.Count -ne 1 -or $matching[0].source_sha256 -ne $source.source_sha256 -or $matching[0].input_bytes -ne $source.input_bytes) { throw 'Spark source hash/size differs from the audit.' }
        }
    }
    Write-Host "Exporting at most $PreviewRows rows per Parquet dataset into viewing CSVs."
    Invoke-DockerChecked -DockerArgs ($composeArgs + @('exec', '-T', 'spark-master', 'python3', '/workspace/scripts/export_output_preview.py', '--report', $containerReport, '--output-dir', "$containerDirectory/csv", '--kind', $Mode, '--max-rows', [string]$PreviewRows)) -LogFile (Join-Path $runDirectory 'export-preview.log')
    $csvDirectory = Join-Path $runDirectory 'csv'
    New-Item -ItemType Directory -Path $csvDirectory -ErrorAction Stop | Out-Null
    Invoke-DockerChecked -DockerArgs ($composeArgs + @('cp', "spark-master:$containerDirectory/csv/.", $csvDirectory))
    $summary = [ordered]@{mode=$Mode; batch_id=$report.batch_id; run_status=$report.run_status; input_records=$report.input_records; valid_records=$report.valid_records; quarantined_records=$report.quarantined_records; rejected_records=$report.rejected_records; spark_ui=$masterUrl; minio_console=$consoleUrl; output_paths=$report.outputs; csv_preview_directory=$csvDirectory; preview_limit=$PreviewRows; source_hashes_checked=($Mode -eq 'Real'); timing_note='One processing run; not a warmup/repeated benchmark.'}
    $summary | ConvertTo-Json -Depth 10 | Set-Content (Join-Path $runDirectory 'run-info.json') -Encoding UTF8
    $report | Select-Object run_status,input_records,valid_records,quarantined_records,rejected_records | Format-List | Out-Host
    Write-Host "Output CSV previews and full report: $runDirectory"
    Import-Csv (Join-Path $csvDirectory 'xem-ket-qua.csv') | Select-Object -First 8 | Format-Table -AutoSize | Out-Host
    if (-not $NoOpen) {
        $codeCommand = Get-Command code -ErrorAction SilentlyContinue
        if ($codeCommand) { & $codeCommand.Source --reuse-window (Join-Path $csvDirectory 'xem-ket-qua.csv') }
        else { Invoke-Item $csvDirectory }
    }
    Write-Host 'Done. Services stay available for inspection unless -StopAfter was supplied. Use -Stop when finished.'
} catch {
    Write-Warning "Workflow failed. Keep the real logs in $runDirectory. No success is inferred from a partial output."
    throw
} finally {
    try { if ($StopAfter -and ($workflowStarted -or $openedDocker)) { Stop-ProjectServices } }
    finally { Pop-Location }
}
