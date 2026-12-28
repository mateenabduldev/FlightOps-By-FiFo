"""FlightOps Scheduled Ingestor: OpenSky + AviationWeather METAR + CSV Inbox Scanner.

Guarantees:
  1. Atomic writes to shared staging volume (.tmp -> os.replace) before publishing to RabbitMQ.
  2. Replay-safe deterministic UUIDv5 batch IDs recorded in pipeline_batches.
  3. Pushes batch telemetry metrics to Prometheus Pushgateway on every cycle.
  4. `hybrid` mode falls back gracefully to Pakistani airspace simulation if APIs rate-limit/timeout.
"""
from __future__ import annotations

import json
import logging
import os
import shutil
import signal
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

import requests
from prometheus_client import CollectorRegistry, Counter, Gauge, push_to_gateway

from common.config import settings
from common.db import get_conn, upsert_batch_audit
from common.models import deterministic_batch_id, sha256_bytes
from common.rabbit import connect as rmq_connect, declare_topology, publish_json
from common.sim_data import generate_metar_sim_payload, generate_opensky_sim_payload

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [INGESTOR] %(levelname)s %(message)s",
)
log = logging.getLogger("ingestor")

_RUNNING = True
_OAUTH_CACHE: Dict[str, Any] = {"token": None, "expires_at": 0.0}

def _stop(_sig, _frame):
    global _RUNNING
    log.info("Shutdown signal received; exiting ingestor loop.")
    _RUNNING = False

signal.signal(signal.SIGTERM, _stop)
signal.signal(signal.SIGINT, _stop)

# Metrics pushed to Pushgateway after each run
_REGISTRY = CollectorRegistry()
INGEST_LAST_SUCCESS = Gauge(
    "flightops_ingest_last_success_timestamp_seconds",
    "Unix timestamp of the last successful ingest cycle",
    registry=_REGISTRY,
)
INGEST_CYCLE_DURATION = Gauge(
    "flightops_ingest_duration_seconds",
    "Wall-clock duration of the latest ingest cycle",
    registry=_REGISTRY,
)
INGEST_RECORDS = Gauge(
    "flightops_ingest_records_count",
    "Records persisted in the latest batch by source",
    ["source"],
    registry=_REGISTRY,
)
INGEST_BATCHES_TOTAL = Counter(
    "flightops_ingest_batches_total",
    "Total batches staged and published by source and mode",
    ["source", "mode"],
    registry=_REGISTRY,
)


def _push_metrics() -> None:
    try:
        push_to_gateway(settings.pushgateway_url, job="flightops_ingestor", registry=_REGISTRY)
    except Exception as exc:
        log.warning("Pushgateway push failed (%s); continuing.", exc)


def _atomic_write(target: Path, data: bytes) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(target.suffix + ".tmp")
    tmp.write_bytes(data)
    os.replace(tmp, target)


def _get_opensky_token() -> Optional[str]:
    if not settings.opensky_client_id or not settings.opensky_client_secret:
        return None
    now = time.time()
    if _OAUTH_CACHE["token"] and now < _OAUTH_CACHE["expires_at"] - 30:
        return _OAUTH_CACHE["token"]
    resp = requests.post(
        "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token",
        data={
            "grant_type": "client_credentials",
            "client_id": settings.opensky_client_id,
            "client_secret": settings.opensky_client_secret,
        },
        timeout=15,
    )
    resp.raise_for_status()
    body = resp.json()
    _OAUTH_CACHE["token"] = body.get("access_token")
    _OAUTH_CACHE["expires_at"] = now + float(body.get("expires_in", 300))
    return _OAUTH_CACHE["token"]


def fetch_opensky() -> Tuple[Dict[str, Any], str]:
    if settings.mode == "sim":
        return generate_opensky_sim_payload(), "sim"
    url = "https://opensky-network.org/api/states/all"
    params = {
        "lamin": settings.bbox_lamin,
        "lomin": settings.bbox_lomin,
        "lamax": settings.bbox_lamax,
        "lomax": settings.bbox_lomax,
    }
    headers = {"User-Agent": "FlightOps-UET-Lahore/1.0"}
    try:
        token = _get_opensky_token()
        if token:
            headers["Authorization"] = f"Bearer {token}"
        resp = requests.get(url, params=params, headers=headers, timeout=20)
        resp.raise_for_status()
        payload = resp.json()
        if not payload.get("states") and settings.mode == "hybrid":
            log.info("OpenSky returned 0 states in bbox; falling back to simulator (hybrid mode).")
            return generate_opensky_sim_payload(), "sim-fallback"
        return payload, "live"
    except Exception as exc:
        if settings.mode == "hybrid":
            log.warning("OpenSky live fetch failed (%s); using simulator fallback.", exc)
            return generate_opensky_sim_payload(), "sim-fallback"
        raise


def fetch_metar() -> Tuple[Any, str]:
    if settings.mode == "sim":
        return generate_metar_sim_payload(), "sim"
    url = "https://aviationweather.gov/api/data/metar"
    params = {"ids": settings.metar_stations, "format": "json"}
    headers = {"User-Agent": "FlightOps-UET-Lahore/1.0"}
    try:
        resp = requests.get(url, params=params, headers=headers, timeout=15)
        resp.raise_for_status()
        data = resp.json()
        if not data and settings.mode == "hybrid":
            log.info("METAR returned empty list; falling back to simulator (hybrid mode).")
            return generate_metar_sim_payload(), "sim-fallback"
        return data, "live"
    except Exception as exc:
        if settings.mode == "hybrid":
            log.warning("METAR live fetch failed (%s); using simulator fallback.", exc)
            return generate_metar_sim_payload(), "sim-fallback"
        raise


def stage_and_enqueue(
    *,
    source: str,
    raw_bytes: bytes,
    ext: str,
    identifier: str,
    mode_tag: str,
    record_hint: int,
    channel,
    conn,
    filename_override: Optional[str] = None,
) -> str:
    date_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    batch_id = deterministic_batch_id(source, identifier)
    digest = sha256_bytes(raw_bytes)
    fname = filename_override or f"{batch_id}.{ext}"
    rel_path = f"raw/{date_str}/{source}/{fname}"
    abs_path = Path(settings.staging_dir) / rel_path

    _atomic_write(abs_path, raw_bytes)
    upsert_batch_audit(
        conn,
        batch_id=batch_id,
        source=source,
        file_path=rel_path,
        payload_sha256=digest,
        status="pending",
        record_count=record_hint,
    )
    conn.commit()

    publish_json(
        channel,
        settings.queue_raw,
        {
            "batch_id": batch_id,
            "source": source,
            "file_path": rel_path,
            "payload_sha256": digest,
            "mode": mode_tag,
            "retry_count": 0,
            "enqueued_at": datetime.now(timezone.utc).isoformat(),
        },
    )
    INGEST_RECORDS.labels(source=source).set(record_hint)
    INGEST_BATCHES_TOTAL.labels(source=source, mode=mode_tag).inc()
    log.info("Staged & queued %s batch %s (%s, %d records) -> %s", source, batch_id[:8], mode_tag, record_hint, rel_path)
    return batch_id


def scan_inbox(channel, conn) -> None:
    """Scan staging/inbox/ for CSV registries or drop-in JSON files (supports DLQ test!)."""
    inbox = Path(settings.staging_dir) / "inbox"
    processed_dir = Path(settings.staging_dir) / "processed"
    if not inbox.exists():
        return

    # Sort airports_registry.csv first so foreign keys exist before fleet_routes.csv!
    candidates = sorted(
        [p for p in inbox.iterdir() if p.is_file() and not p.name.startswith(".") and p.suffix.lower() in (".csv", ".json")],
        key=lambda p: (0 if "airport" in p.name.lower() else 1, p.name.lower()),
    )
    for path in candidates:
        raw_bytes = path.read_bytes()
        digest = sha256_bytes(raw_bytes)
        lower = path.name.lower()
        if lower.endswith(".csv") and "airport" in lower:
            source = "csv_airports"
            ext = "csv"
        elif lower.endswith(".csv") and "route" in lower:
            source = "csv_routes"
            ext = "csv"
        elif lower.endswith(".json") and "metar" in lower:
            source = "metar"
            ext = "json"
        elif lower.endswith(".json"):
            source = "opensky"
            ext = "json"
        else:
            source = "csv_unknown"
            ext = path.suffix.lstrip(".")

        identifier = f"inbox:{path.name}:{digest[:16]}"
        line_hint = max(0, len(raw_bytes.splitlines()) - 1) if ext == "csv" else 1
        stage_and_enqueue(
            source=source,
            raw_bytes=raw_bytes,
            ext=ext,
            identifier=identifier,
            mode_tag="inbox",
            record_hint=line_hint,
            channel=channel,
            conn=conn,
            filename_override=path.name,
        )
        # Archive drop-in CSV/JSON safely to staging/processed/ so it isn't re-queued infinitely
        processed_dir.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        shutil.move(str(path), str(processed_dir / f"{stamp}_{path.name}"))


def run_cycle() -> None:
    t0 = time.monotonic()
    conn = None
    rmq = None
    try:
        conn = get_conn()
        rmq = rmq_connect()
        channel = rmq.channel()
        declare_topology(channel)

        # 1) Always scan CSV/JSON drop-ins first (so airport coordinates are loaded early)
        scan_inbox(channel, conn)

        # 2) Fetch METAR weather observations
        metar_payload, metar_mode = fetch_metar()
        metar_bytes = json.dumps(metar_payload, separators=(",", ":")).encode("utf-8")
        metar_count = len(metar_payload) if isinstance(metar_payload, list) else 1
        metar_bucket = f"{int(time.time()) // max(30, settings.ingest_interval_s)}:{sha256_bytes(metar_bytes)[:8]}"
        stage_and_enqueue(
            source="metar",
            raw_bytes=metar_bytes,
            ext="json",
            identifier=metar_bucket,
            mode_tag=metar_mode,
            record_hint=metar_count,
            channel=channel,
            conn=conn,
        )

        # 3) Fetch OpenSky ADS-B states
        osky_payload, osky_mode = fetch_opensky()
        osky_bytes = json.dumps(osky_payload, separators=(",", ":")).encode("utf-8")
        osky_count = len(osky_payload.get("states") or []) if isinstance(osky_payload, dict) else 0
        osky_ts = osky_payload.get("time", int(time.time()))
        stage_and_enqueue(
            source="opensky",
            raw_bytes=osky_bytes,
            ext="json",
            identifier=f"{osky_ts}:{sha256_bytes(osky_bytes)[:8]}",
            mode_tag=osky_mode,
            record_hint=osky_count,
            channel=channel,
            conn=conn,
        )

        INGEST_LAST_SUCCESS.set(time.time())
        INGEST_CYCLE_DURATION.set(round(time.monotonic() - t0, 3))
        _push_metrics()
    except Exception as exc:
        log.exception("Ingest cycle failed: %s", exc)
        if conn:
            conn.rollback()
    finally:
        if rmq and rmq.is_open:
            rmq.close()
        if conn:
            conn.close()


def main() -> None:
    log.info("Starting FlightOps Ingestor (mode=%s, interval=%ss, stations=%s)",
             settings.mode, settings.ingest_interval_s, settings.metar_stations)
    while _RUNNING:
        run_cycle()
        # Responsive sleep so inbox drop-ins are detected every ~10s while APIs run on interval
        slept = 0
        while _RUNNING and slept < settings.ingest_interval_s:
            time.sleep(5)
            slept += 5
            # Lightweight inbox poll every 10 seconds for snappy viva CSV / DLQ demos
            if slept % 10 == 0 and slept < settings.ingest_interval_s:
                inbox = Path(settings.staging_dir) / "inbox"
                if inbox.exists() and any(p.is_file() and not p.name.startswith(".") for p in inbox.iterdir()):
                    conn = rmq = None
                    try:
                        conn = get_conn()
                        rmq = rmq_connect()
                        ch = rmq.channel()
                        declare_topology(ch)
                        scan_inbox(ch, conn)
                        _push_metrics()
                    except Exception as exc:
                        log.warning("Inbox poll failed: %s", exc)
                    finally:
                        if rmq and rmq.is_open:
                            rmq.close()
                        if conn:
                            conn.close()


if __name__ == "__main__":
    main()
