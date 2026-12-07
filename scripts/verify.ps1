[CmdletBinding()]
param(
    [switch]$Smoke,
    [switch]$KeepServices
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
Push-Location $repoRoot

function Invoke-Docker {
    param([Parameter(Mandatory)][string[]]$DockerArgs)
    & docker @DockerArgs
    if ($LASTEXITCODE -ne 0) {
        throw "Docker command failed with exit code $LASTEXITCODE."
    }
}

function Wait-ContainerEndpoint {
    param(
        [Parameter(Mandatory)][string]$Service,
        [Parameter(Mandatory)][string]$Url,
        [Parameter(Mandatory)][string[]]$ComposeArgs
    )
    foreach ($attempt in 1..60) {
        # Windows PowerShell 5.1 turns redirected native stderr into an error
        # record. A transient curl failure must retry, not trigger Stop.
        $previousErrorActionPreference = $ErrorActionPreference
        try {
            $ErrorActionPreference = 'Continue'
            & docker @ComposeArgs exec -T $Service curl -fsS $Url 2>$null | Out-Null
            $probeExitCode = $LASTEXITCODE
        }
        finally {
            $ErrorActionPreference = $previousErrorActionPreference
        }
        if ($probeExitCode -eq 0) { return }
        Start-Sleep -Seconds 2
    }
    throw "Timed out waiting for $Service ($Url)."
}

$started = $false
try {
    if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
        throw 'Docker was not found. Install Docker Desktop or Docker Engine with Compose v2.'
    }

    & docker info *> $null
    if ($LASTEXITCODE -ne 0) {
        throw 'Docker is installed but its engine is not running.'
    }

    if (-not (Test-Path -LiteralPath 'docker/.env')) {
        Copy-Item -LiteralPath 'docker/.env.example' -Destination 'docker/.env'
        Write-Host 'Created docker/.env from docker/.env.example. Change its credentials before shared use.'
    }

    # Keep verification isolated from the normal Compose project and its data.
    $env:MINIO_API_PORT = if ($env:MINIO_API_PORT) { $env:MINIO_API_PORT } else { '19000' }
    $env:MINIO_CONSOLE_PORT = if ($env:MINIO_CONSOLE_PORT) { $env:MINIO_CONSOLE_PORT } else { '19001' }
    $env:SPARK_MASTER_UI_PORT = if ($env:SPARK_MASTER_UI_PORT) { $env:SPARK_MASTER_UI_PORT } else { '18080' }
    $env:SPARK_MASTER_PORT = if ($env:SPARK_MASTER_PORT) { $env:SPARK_MASTER_PORT } else { '17077' }
    $env:SPARK_WORKER_1_UI_PORT = if ($env:SPARK_WORKER_1_UI_PORT) { $env:SPARK_WORKER_1_UI_PORT } else { '18081' }
    $env:SPARK_WORKER_2_UI_PORT = if ($env:SPARK_WORKER_2_UI_PORT) { $env:SPARK_WORKER_2_UI_PORT } else { '18082' }

    $composeArgs = @(
        'compose', '--project-name', 'bigdata-verify',
        '--env-file', 'docker/.env', '-f', 'docker/docker-compose.yml'
    )

    Invoke-Docker ($composeArgs + @('config', '--quiet'))
    Write-Host 'Compose configuration is valid.'

    if (-not $Smoke) {
        Write-Host 'Verification complete. Add -Smoke to build images and run all tests.'
        return
    }

    $started = $true
    Invoke-Docker ($composeArgs + @('up', '-d', '--build', 'minio', 'spark-master', 'spark-worker-1'))
    Wait-ContainerEndpoint -Service 'minio' -Url 'http://localhost:9000/minio/health/live' -ComposeArgs $composeArgs
    Wait-ContainerEndpoint -Service 'spark-master' -Url 'http://localhost:8080' -ComposeArgs $composeArgs

    Invoke-Docker ($composeArgs + @('exec', '-T', 'spark-master', 'python3', '-m', 'unittest', 'discover', '-s', 'tests', '-v'))
    Invoke-Docker ($composeArgs + @('exec', '-T', 'spark-master', 'python3', '-m', 'tests.smoke_pipeline', '--execute', '--report', '/tmp/pipeline-smoke.json'))

    Write-Host 'All unit tests and the MinIO/Spark smoke pipeline passed.'
    if ($KeepServices) {
        Write-Host 'Verification services are still running under project bigdata-verify.'
    }
}
catch {
    if ($started) {
        & docker @composeArgs logs --no-color
    }
    throw
}
finally {
    if ($started -and -not $KeepServices) {
        & docker @composeArgs down --volumes --remove-orphans
    }
    Pop-Location
}
