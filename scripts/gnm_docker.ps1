# gnm_docker.ps1 - safe helper for inspecting, starting, and stopping local GNM containers.
#   .\scripts\gnm_docker.ps1 status        # what is running, stopped, and using RAM/disk
#   .\scripts\gnm_docker.ps1 quiet         # stop duplicate ingestion and finished restores (deletes nothing)
#   .\scripts\gnm_docker.ps1 preview-up    # start the isolated local preview DB + API
#   .\scripts\gnm_docker.ps1 preview-down  # stop the isolated local preview DB + API
#   .\scripts\gnm_docker.ps1 test-up       # start the disposable pytest PostgreSQL container
#
# Guardrail: this script only runs docker ps / inspect / stats / system df / start / stop.
# It never calls rm, rmi, volume rm, prune, or compose down. Volumes are never deleted.

param(
    [Parameter(Position = 0)]
    [ValidateSet('status', 'quiet', 'preview-up', 'preview-down', 'test-up')]
    [string]$Action = 'status'
)

$ErrorActionPreference = 'Stop'

# Older v1.3 rehearsal stack: runs a local GDELT scheduler that duplicates Azure.
$Rehearsal = @(
    'gnm-v13-dec04-rehearsal-scheduler-1',
    'gnm-v13-dec04-rehearsal-article_enrichment-1',
    'gnm-v13-dec04-rehearsal-api-1',
    'gnm-v13-dec04-rehearsal-web-1',
    'gnm-v13-dec04-rehearsal-postgres-1'
)

# Stale v1.3 fixed sample preview (keep its postgres-data volume; stop processes when idle).
$LegacyPreview = @(
    'gnm-v13-linux-web-1',
    'gnm-v13-linux-api-1',
    'gnm-v13-linux-postgres-1'
)

# Finished verification restores and superseded test DB containers (dumps live outside Docker).
$FinishedWork = @(
    'gnm-v152-op-restore',
    'gnm-v151-restore',
    'gnm-v151-tests'
)

$Preview = @('gnm-v152-preview', 'gnm-v152-api')
$TestDb  = @('gnm-v152-tests')

function Show-Status {
    Write-Host ''
    Write-Host '=== Running GNM containers ==='
    docker ps --filter 'name=gnm' --format 'table {{.Names}}\t{{.Image}}\t{{.Status}}\t{{.Ports}}'
    Write-Host ''
    Write-Host '=== Stopped GNM containers (kept on disk) ==='
    docker ps -a --filter 'name=gnm' --filter 'status=exited' --format 'table {{.Names}}\t{{.Image}}\t{{.Status}}'
    Write-Host ''
    Write-Host '=== Compose projects ==='
    docker compose ls -a
    Write-Host ''
    Write-Host '=== Memory held by running containers ==='
    docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}' | Select-String 'NAME|gnm'
    Write-Host ''
    Write-Host '=== Disk usage ==='
    docker system df
    Write-Host ''
    Write-Host 'Legend:'
    Write-Host '  gnm-v13-dec04-rehearsal = old v1.3 rehearsal with a live GDELT scheduler (keep stopped).'
    Write-Host '  gnm-v13-linux           = old v1.3 fixed sample (keep its postgres-data volume).'
    Write-Host '  gnm-v152-preview / api  = isolated local preview (http://127.0.0.1:8186).'
    Write-Host '  gnm-v152-tests          = disposable pytest PostgreSQL (127.0.0.1:55582).'
    Write-Host '  gnm-v152-op-restore     = isolated 1.5M-row backup restore (keep stopped when idle).'
}

function Stop-Containers([string[]]$names, [string]$why) {
    foreach ($n in $names) {
        $state = (docker inspect -f '{{.State.Status}}' $n 2>$null)
        if (-not $state) { Write-Host "  $n : not present"; continue }
        if ($state -ne 'running') { Write-Host "  $n : already $state"; continue }
        Write-Host "  stopping $n ($why)"
        docker stop $n | Out-Null
    }
}

switch ($Action) {
    'status' { Show-Status }
    'quiet' {
        Stop-Containers $Rehearsal 'duplicate local GDELT scheduler'
        Stop-Containers $LegacyPreview 'older v1.3 fixed sample'
        Stop-Containers $FinishedWork 'completed verification restore/test DB'
        Write-Host ''
        Write-Host 'Nothing was deleted. All volumes, images, and containers remain intact.'
        Show-Status
    }
    'preview-up' {
        foreach ($n in $Preview) {
            if (-not (docker inspect $n 2>$null)) {
                Write-Host "  $n : not present; recreate from current tagged images (see docs/LOCAL_DEVELOPMENT.md)."
                continue
            }
            $state = (docker inspect -f '{{.State.Status}}' $n)
            if ($state -eq 'running') { Write-Host "  $n : already running"; continue }
            Write-Host "  starting $n"
            docker start $n | Out-Null
        }
        Write-Host 'Preview API: http://127.0.0.1:8186/health (loopback only).'
    }
    'preview-down' {
        Stop-Containers $Preview 'preview session finished'
    }
    'test-up' {
        foreach ($n in $TestDb) {
            if ((docker inspect -f '{{.State.Status}}' $n 2>$null) -ne 'running') {
                Write-Host "  starting $n"
                docker start $n | Out-Null
            }
        }
        Write-Host 'Disposable test DBs listening on 127.0.0.1:55582.'
    }
}
