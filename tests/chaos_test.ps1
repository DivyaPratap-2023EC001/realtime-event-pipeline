param(
    [int]$TotalEvents = 4000,
    [int]$Rate = 800,
    [int]$Devices = 1000
)

$ErrorActionPreference = "Continue"
$runId = "chaos-" + (Get-Date -Format "yyyyMMddHHmmss")
$workDir = (Get-Location).Path

Write-Host "=== CHAOS TEST: $runId ($TotalEvents events across $Devices devices @ $Rate ev/s) ===" -ForegroundColor Cyan

try {
    # Ensure both workers are running before test
    docker compose up -d worker-1 worker-2 2>&1 | Out-Null
    Start-Sleep -Seconds 2

    # 1. Start generator in background job (--no-deps avoids Compose stderr noise and starts faster)
    $job = Start-Job -ScriptBlock {
        param($dir, $rid, $tot, $rt, $dev)
        Set-Location $dir
        $ErrorActionPreference = "Continue"
        docker compose run --rm --no-deps generator `
            --url http://ingestion:8000/v1/events/batch `
            --devices $dev --total $tot --rate $rt `
            --batch-size 50 --anomaly-rate 0.02 --run-id $rid 2>&1 |
            ForEach-Object { "$_" }
    } -ArgumentList $workDir, $runId, $TotalEvents, $Rate, $Devices

    # 2. Wait until events for this run are actively flowing into Postgres, then SIGKILL worker-1 mid-stream
    $flowDeadline = (Get-Date).AddSeconds(15)
    while ((Get-Date) -lt $flowDeadline) {
        $seenRaw = docker compose exec -T postgres psql -U pipeline -d pipeline -t -A -c "SELECT COUNT(*) FROM events WHERE event_id LIKE '$runId-%';"
        $seen = 0
        [int]::TryParse(($seenRaw -join "").Trim(), [ref]$seen) | Out-Null
        if ($seen -ge 200) {
            Write-Host "[CHAOS] Live traffic confirmed ($seen events ingested) -> firing SIGKILL on worker-1!" -ForegroundColor Yellow
            break
        }
        Start-Sleep -Milliseconds 250
    }

    docker compose kill -s SIGKILL worker-1 2>&1 | Out-Null
    docker compose ps -a worker-1 worker-2

    # 3. Wait for generator to finish sending all events
    Write-Host "[CHAOS] Waiting for generator to finish..." -ForegroundColor Cyan
    $genOutput = Receive-Job -Job $job -Wait -AutoRemoveJob
    $genOutput | ForEach-Object { Write-Host $_ }

    # 4. Poll Redis XPENDING & Postgres until survivor worker-2 finishes draining + XAUTOCLAIM
    Write-Host "[CHAOS] Waiting for worker-2 to reclaim worker-1 PEL via XAUTOCLAIM and drain stream..." -ForegroundColor Cyan
    $deadline = (Get-Date).AddSeconds(35)
    $stored = 0
    $pending = -1

    while ((Get-Date) -lt $deadline) {
        $pendingRaw = docker compose exec -T redis redis-cli --raw XPENDING telemetry:stream anomaly-workers
        $pending = [int](($pendingRaw | Select-Object -First 1).ToString().Trim())

        $storedRaw = docker compose exec -T postgres psql -U pipeline -d pipeline -t -A -c "SELECT COUNT(*) FROM events WHERE event_id LIKE '$runId-%';"
        $stored = [int](($storedRaw -join "").Trim())

        if ($stored -ge $TotalEvents -and $pending -eq 0) {
            break
        }
        Start-Sleep -Seconds 1
    }

    $anomaliesRaw = docker compose exec -T postgres psql -U pipeline -d pipeline -t -A -c "SELECT COUNT(*) FROM anomalies WHERE event_id LIKE '$runId-%';"
    $anomalies = [int](($anomaliesRaw -join "").Trim())
    $lost = $TotalEvents - $stored

    Write-Host ""
    Write-Host "=== CHAOS TEST RESULTS ($runId) ===" -ForegroundColor Cyan
    Write-Host "Events Sent       : $TotalEvents"
    Write-Host "Events Stored     : $stored"
    Write-Host "Events Lost       : $lost"
    Write-Host "Pending PEL Count : $pending"
    Write-Host "Anomalies Flagged : $anomalies"

    Write-Host ""
    Write-Host "=== worker-2 XAUTOCLAIM Recovery Evidence ===" -ForegroundColor Cyan
    docker compose logs --since 60s worker-2 2>&1 | Select-String "Reclaimed" | Select-Object -Last 5

    if ($lost -eq 0 -and $pending -eq 0) {
        Write-Host ""
        Write-Host "PASS: Zero events lost despite SIGKILL on worker-1 mid-stream!" -ForegroundColor Green
        exit 0
    } else {
        Write-Host ""
        Write-Host "FAIL: Lost=$lost, Pending=$pending" -ForegroundColor Red
        exit 1
    }
}
finally {
    Write-Host "[CHAOS] Restoring worker-1..." -ForegroundColor Cyan
    docker compose up -d worker-1 2>&1 | Out-Null
}