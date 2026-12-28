# FlightOps: Real-Time Airspace Telemetry & Weather Delay Pipeline
**Department of Electrical Engineering, UET Lahore — Team FiFo (2025-AI-395 & 2025-AI-374)**

End-to-end containerized data engineering pipeline monitoring live commercial aircraft across Pakistani airspace (**OPLA** Lahore, **OPIS** Islamabad, **OPKC** Karachi) correlated with live AviationWeather METAR visibility data.

## Architecture (10 Docker Compose Services · 13 Containers at 4 Worker Replicas)

| # | Service | Role | Port(s) |
|---|---------|------|---------|
| 1 | `postgres` | PostgreSQL 16 idempotent storage (`flight_telemetry`, `airport_weather`, `pipeline_batches`, `airports`, `fleet_routes`) | `5432` |
| 2 | `rabbitmq` | Durable `batches.raw`, delayed TTL `batches.retry` (5s -> raw), `batches.dlq`, Prometheus plugin | `5672`, `15672`, (`15692` internal) |
| 3 | `redis` | Cross-worker sliding track history for holding-pattern detection + Pub/Sub WebSocket fanout | `6379` (internal) |
| 4 | `ingestor` | Fetches OpenSky + METAR every 2 min, scans `staging/inbox/` every 10s, atomic writes, pushes Pushgateway metrics | — |
| 5 | `worker` (x4) | Scaled transformation workers   (`prefetch_count=1`),  Haversine ETA, holding detection, risk scoring, manual acks | `8001` (internal `/metrics`) |
| 6 | `api` | FastAPI REST + WebSocket (`/ws/telemetry`) bridged to Redis Pub/Sub | `8000` |
| 7 | `dashboard` | Nginx serving self-contained dark-mode SVG Radar UI + proxying `/api` and `/ws` | `8080` |
| 8 | `pushgateway` | Collects push metrics from scheduled `ingestor` runs | `9091` |
| 9 | `prometheus` | Scrapes Pushgateway, RabbitMQ, API, and all worker replicas via Docker Compose DNS A records | `9090` |
| 10 | `grafana` | Auto-provisioned Pipeline Health Dashboard & Alert Rules (`WorkerDown`, `QueueBacklog`, `DeadLetterGrowing`, `IngestorStale`) | `3000` |

## Quick Start

```bash
cp .env.example .env
# Recommended for viva: keep FLIGHTOPS_MODE=hybrid (tries live APIs, falls back gracefully if rate-limited)
docker compose up --build -d
```

### Live Endpoints
- **Live Airspace Radar Dashboard:** http://localhost:8080
- **Grafana Health Dashboards:** http://localhost:3000 (`admin` / password from `.env`)
- **RabbitMQ Management UI:** http://localhost:15672 (`flightops` / password from `.env`)
- **Prometheus Targets & Queries:** http://localhost:9090
- **FastAPI Integrity Audit:** http://localhost:8000/api/integrity

## Viva Demonstrations
- **Linux / macOS / WSL:** `bash scripts/viva_demo.sh`
- **Windows PowerShell:** `./scripts/viva_demo.ps1 -Test scale` (or `kill`, `dlq`, `verify`)

## Local Unit Tests
```bash
python3 -m unittest discover -s tests -v
```
