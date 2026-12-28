param(
  [ValidateSet("scale","kill","dlq","verify")]
  [string]$Test = "scale"
)
$pgUser = if ($env:POSTGRES_USER) { $env:POSTGRES_USER } else { "flightops_admin" }
$pgDb   = if ($env:POSTGRES_DB)   { $env:POSTGRES_DB }   else { "flightops" }

switch ($Test) {
  "scale" {
    docker compose stop worker
    docker compose exec ingestor python /app/scripts/burst_batches.py --count 30 --replays 5
    Read-Host "Verify 30 queued messages in RabbitMQ (:15672) / Grafana (:3000), then press ENTER to scale to 4 workers"
    docker compose up -d --scale worker=4 worker
  }
  "kill" {
    $w = (docker compose ps -q worker | Select-Object -First 1)
    docker compose exec ingestor python /app/scripts/burst_batches.py --count 15 --replays 3
    Start-Sleep -Seconds 1
    docker kill $w
    Write-Host "Killed worker $w mid-batch. Surviving workers re-consume unacked delivery..."
    Start-Sleep -Seconds 8
    docker compose up -d --scale worker=4 worker
    Get-Content scripts/verify_idempotency.sql | docker compose exec -T postgres psql -U $pgUser -d $pgDb
  }
  "dlq" {
    $stamp = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
    Copy-Item staging/inbox_samples/corrupt_flight_payload.json "staging/inbox/corrupt_test_$stamp.json"
    Write-Host "Poison payload dropped into staging/inbox/. Watch 3x TTL retries -> batches.dlq!"
  }
  "verify" {
    Get-Content scripts/verify_idempotency.sql | docker compose exec -T postgres psql -U $pgUser -d $pgDb
  }
}
