.PHONY: up down logs scale4 scale1 burst dlq-test test db-check

up:
	docker compose up --build -d

down:
	docker compose down

logs:
	docker compose logs -f ingestor worker api

scale1:
	docker compose up -d --scale worker=1 worker

scale4:
	docker compose up -d --scale worker=4 worker

burst:
	docker compose exec ingestor python /app/scripts/burst_batches.py --count 30

dlq-test:
	cp staging/inbox_samples/corrupt_flight_payload.json staging/inbox/corrupt_test_$$(date +%s).json

db-check:
	docker compose exec postgres psql -U $${POSTGRES_USER:-flightops_admin} -d $${POSTGRES_DB:-flightops} -f - < scripts/verify_idempotency.sql

test:
	python3 -m unittest discover -s tests -v
