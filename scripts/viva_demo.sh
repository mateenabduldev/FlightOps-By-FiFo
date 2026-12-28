#!/usr/bin/env bash
set -euo pipefail

echo "=== FlightOps Viva Demonstration Menu ==="
echo "1) Test 1: Pause workers -> burst 30 batches -> scale to 4 replicas"
echo "2) Test 2: Kill one worker replica mid-batch + verify SQL zero duplicates"
echo "3) Test 3: Inject malformed JSON poison file -> observe 3 retries -> batches.dlq"
echo "4) Run SQL idempotency audit"
read -rp "Choose [1-4]: " CHOICE

case "$CHOICE" in
  1)
    echo "Stopping all worker replicas..."
    docker compose stop worker
    echo "Bursting 30 staged batches (25 unique + 5 duplicate replays) into RabbitMQ..."
    docker compose exec ingestor python /app/scripts/burst_batches.py --count 30 --replays 5
    echo "Open Grafana (http://localhost:3000) & RabbitMQ (:15672) to verify backlog = 30."
    read -rp "Press ENTER to scale workers to 4 replicas and drain the queue..."
    docker compose up -d --scale worker=4 worker
    echo "4 workers started! Watch queue drain in Grafana."
    ;;
  2)
    WORKER_CID=$(docker compose ps -q worker | head -n 1)
    echo "Bursting 15 batches and killing worker container $WORKER_CID mid-flight..."
    docker compose exec ingestor python /app/scripts/burst_batches.py --count 15 --replays 3
    sleep 1
    docker kill "$WORKER_CID"
    echo "Killed $WORKER_CID! Surviving workers are absorbing unacked messages."
    sleep 8
    echo "Restoring 4 worker replicas..."
    docker compose up -d --scale worker=4 worker
    docker compose exec -T postgres psql -U "${POSTGRES_USER:-flightops_admin}" -d "${POSTGRES_DB:-flightops}" < scripts/verify_idempotency.sql
    ;;
  3)
    DEST="staging/inbox/corrupt_test_$(date +%s).json"
    cp staging/inbox_samples/corrupt_flight_payload.json "$DEST"
    echo "Dropped poison file at $DEST."
    echo "Wait ~25s (inbox poll + 3 retries x 5s TTL), then check RabbitMQ batches.dlq & Grafana DeadLetterGrowing!"
    ;;
  4)
    docker compose exec -T postgres psql -U "${POSTGRES_USER:-flightops_admin}" -d "${POSTGRES_DB:-flightops}" < scripts/verify_idempotency.sql
    ;;
  *)
    echo "Invalid choice."
    exit 1
    ;;
esac
