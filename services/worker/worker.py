"""FlightOps Scaled Transformation Worker.

Design highlights:
  - prefetch_count=1 ensures balanced distribution across 4 replicas & crisp mid-batch kill demo.
  - Cross-worker holding-pattern track history stored in Redis (consistent across replicas!).
  - Manual acks ONLY after PostgreSQL upsert + Redis Pub/Sub succeed.
  - Bounded retries (3x via batches.retry with 5s TTL) before routing poison messages to batches.dlq.
  - Exposes Prometheus /metrics on port 8001 (scraped per-replica via Compose DNS A records).
"""
from __future__ import annotations

import json
import logging
import os
import signal
import socket
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

import redis
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from common.config import settings
from common.db import (
    get_conn,
    load_airports,
    load_fleet_routes,
    load_latest_weather_map,
    upsert_airports,
    upsert_batch_audit,
    upsert_fleet_routes,
    upsert_telemetry,
    upsert_weather,
)
from common.geo import (
    compute_eta_minutes,
    detect_holding_pattern,
    evaluate_operational_risk,
    find_nearest_airport,
)
from common.models import (
    parse_airports_csv,
    parse_fleet_routes_csv,
    parse_metar_payload,
    parse_opensky_payload,
)
from common.rabbit import connect as rmq_connect, declare_topology, publish_json

WORKER_ID = os.getenv("WORKER_ID") or f"worker-{socket.gethostname()[:8]}"

logging.basicConfig(
    level=logging.INFO,
    format=f"%(asctime)s [{WORKER_ID}] %(levelname)s %(message)s",
)
log = logging.getLogger("worker")

# Prometheus metrics
WORKER_UP = Gauge("flightops_worker_up", "1 when worker replica is active", ["worker_id"])
BATCHES_PROCESSED = Counter(
    "flightops_worker_batches_processed_total",
    "Total batches handled by status",
    ["status", "worker_id"],
)
RECORDS_UPSERTED = Counter(
    "flightops_worker_records_upserted_total",
    "Total records upserted into PostgreSQL",
    ["source", "worker_id"],
)
DLQ_ROUTED = Counter(
    "flightops_worker_dlq_routed_total",
    "Total poison batches routed to batches.dlq",
    ["reason", "worker_id"],
)
PROCESS_DURATION = Histogram(
    "flightops_worker_processing_duration_seconds",
    "Batch processing latency",
    ["source"],
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)
HOLDING_GAUGE = Gauge(
    "flightops_holding_aircraft_gauge",
    "Active holding aircraft observed in latest batch by airport",
    ["airport_icao"],
)
HIGH_RISK_GAUGE = Gauge(
    "flightops_high_risk_aircraft_gauge",
    "Active high-risk aircraft observed in latest batch by airport",
    ["airport_icao"],
)

_RUNNING = True
def _stop(_sig, _frame):
    global _RUNNING
    log.info("SIGTERM received; stopping after current batch.")
    _RUNNING = False

signal.signal(signal.SIGTERM, _stop)
signal.signal(signal.SIGINT, _stop)


def _load_track_history(rds: redis.Redis, icao24: str) -> List[Dict[str, Any]]:
    key = f"flightops:track:{icao24}"
    raw_items = rds.lrange(key, -6, -1)
    out: List[Dict[str, Any]] = []
    for item in raw_items:
        try:
            out.append(json.loads(item))
        except json.JSONDecodeError:
            continue
    return out


def _save_track_point(rds: redis.Redis, icao24: str, point: Dict[str, Any]) -> None:
    key = f"flightops:track:{icao24}"
    rds.rpush(key, json.dumps(point))
    rds.ltrim(key, -8, -1)
    rds.expire(key, settings.track_ttl_seconds)


def _process_batch(msg: Dict[str, Any], conn, rds: redis.Redis) -> int:
    batch_id = msg["batch_id"]
    source = msg["source"]
    rel_path = msg["file_path"]
    retry_count = int(msg.get("retry_count", 0))
    abs_path = Path(settings.staging_dir) / rel_path

    upsert_batch_audit(
        conn,
        batch_id=batch_id,
        source=source,
        file_path=rel_path,
        status="processing",
        retry_count=retry_count,
        processed_by=WORKER_ID,
    )
    conn.commit()

    # Deliberate small delay so queue drain during --scale worker=4 and `docker kill` are dramatic & visible
    if settings.worker_sim_delay_ms > 0:
        time.sleep(settings.worker_sim_delay_ms / 1000.0)

    if not abs_path.exists():
        raise FileNotFoundError(f"Staged file missing: {abs_path}")
    raw_text = abs_path.read_text(encoding="utf-8")

    events_to_publish: List[Dict[str, Any]] = []
    record_count = 0

    if source == "csv_airports":
        rows = parse_airports_csv(raw_text)
        record_count = upsert_airports(conn, rows)
        events_to_publish.append({"type": "airports_updated", "count": record_count, "batch_id": batch_id})

    elif source == "csv_routes":
        rows = parse_fleet_routes_csv(raw_text)
        record_count = upsert_fleet_routes(conn, rows)
        events_to_publish.append({"type": "routes_updated", "count": record_count, "batch_id": batch_id})

    elif source == "metar":
        payload = json.loads(raw_text)
        rows, row_errors = parse_metar_payload(payload)
        record_count = upsert_weather(conn, rows, batch_id)
        airports = load_airports(conn)
        for w in rows:
            ap = airports.get(w["airport_icao"], {})
            min_vis = ap.get("min_vis_meters", 800)
            if w["visibility_m"] is not None and w["visibility_m"] < min_vis:
                events_to_publish.append({
                    "type": "weather_alert",
                    "airport_icao": w["airport_icao"],
                    "city": ap.get("city", w["airport_icao"]),
                    "visibility_m": w["visibility_m"],
                    "min_vis_meters": min_vis,
                    "flight_cat": w["flight_cat"],
                    "weather_code": w["weather_code"] or "LOW_VIS",
                    "obs_time": w["obs_time"].isoformat(),
                })
        if row_errors:
            log.warning("METAR partial warnings in %s: %s", batch_id[:8], row_errors[:2])
        events_to_publish.append({
            "type": "weather_update",
            "weather": [{**r, "obs_time": r["obs_time"].isoformat()} for r in rows],
        })

    elif source == "opensky":
        payload = json.loads(raw_text)
        flights, row_errors = parse_opensky_payload(payload)
        airports = load_airports(conn)
        routes = load_fleet_routes(conn)
        weather_map = load_latest_weather_map(conn)

        enriched: List[Dict[str, Any]] = []
        holding_counts: Dict[str, int] = {k: 0 for k in ("OPLA", "OPIS", "OPKC")}
        high_risk_counts: Dict[str, int] = {k: 0 for k in ("OPLA", "OPIS", "OPKC")}

        for fl in flights:
            cs = (fl.get("callsign") or "").upper()
            route = routes.get(cs)
            preferred_icao = route.get("dest_icao") if route else None
            target_icao, dist_km = find_nearest_airport(fl["lat"], fl["lon"], airports, preferred_icao=preferred_icao)
            eta_min = compute_eta_minutes(dist_km, fl["speed_kmh"], fl["on_ground"])

            history = _load_track_history(rds, fl["icao24"])
            obs_epoch = fl["obs_time"].timestamp()
            is_holding, holding_reason = detect_holding_pattern(
                on_ground=fl["on_ground"],
                alt_ft=fl["alt_ft"],
                dist_km=dist_km,
                current_heading=fl["heading_deg"],
                current_ts=obs_epoch,
                history=history,
            )
            _save_track_point(rds, fl["icao24"], {
                "ts": obs_epoch,
                "heading_deg": fl["heading_deg"],
                "dist_km": dist_km,
                "alt_ft": fl["alt_ft"],
            })

            ap_meta = airports.get(target_icao or "", {})
            wx_meta = weather_map.get(target_icao or "", {})
            risk_level = evaluate_operational_risk(
                is_holding=is_holding,
                dist_km=dist_km,
                alt_ft=fl["alt_ft"],
                on_ground=fl["on_ground"],
                visibility_m=wx_meta.get("visibility_m"),
                min_vis_meters=ap_meta.get("min_vis_meters", 800),
                flight_cat=wx_meta.get("flight_cat"),
            )

            fl_enriched = {
                **fl,
                "target_icao": target_icao,
                "dist_km": dist_km,
                "eta_minutes": eta_min,
                "is_holding": is_holding,
                "holding_reason": holding_reason,
                "risk_level": risk_level,
                "origin_iata": route.get("origin_iata") if route else None,
                "dest_iata": route.get("dest_iata") if route else None,
            }
            enriched.append(fl_enriched)

            if target_icao in holding_counts and is_holding:
                holding_counts[target_icao] += 1
            if target_icao in high_risk_counts and risk_level == "HIGH":
                high_risk_counts[target_icao] += 1

            if is_holding:
                events_to_publish.append({
                    "type": "holding_alert",
                    "callsign": fl["callsign"] or fl["icao24"].upper(),
                    "target_icao": target_icao,
                    "dist_km": dist_km,
                    "visibility_m": wx_meta.get("visibility_m"),
                    "min_vis_meters": ap_meta.get("min_vis_meters", 800),
                    "reason": holding_reason,
                    "obs_time": fl["obs_time"].isoformat(),
                })

        record_count = upsert_telemetry(conn, enriched, batch_id, WORKER_ID)
        for icao, cnt in holding_counts.items():
            HOLDING_GAUGE.labels(airport_icao=icao).set(cnt)
        for icao, cnt in high_risk_counts.items():
            HIGH_RISK_GAUGE.labels(airport_icao=icao).set(cnt)

        if row_errors:
            log.warning("OpenSky partial row drops in %s: %s", batch_id[:8], row_errors[:2])
        events_to_publish.append({
            "type": "telemetry_update",
            "flights": [
                {**e, "obs_time": e["obs_time"].isoformat()}
                for e in enriched
            ],
            "worker_id": WORKER_ID,
            "batch_id": batch_id,
        })

    else:
        raise ValueError(f"Unsupported batch source: '{source}'")

    upsert_batch_audit(
        conn,
        batch_id=batch_id,
        source=source,
        file_path=rel_path,
        status="done",
        record_count=record_count,
        error_message=None,
        retry_count=retry_count,
        processed_by=WORKER_ID,
    )
    conn.commit()

    # Fan-out real-time events via Redis Pub/Sub after DB commit succeeds
    events_to_publish.append({
        "type": "batch_done",
        "batch_id": batch_id[:8],
        "source": source,
        "record_count": record_count,
        "worker_id": WORKER_ID,
        "ts": datetime.now(timezone.utc).isoformat(),
    })
    for evt in events_to_publish:
        rds.publish(settings.redis_channel, json.dumps(evt, default=str))

    return record_count


def main() -> None:
    start_http_server(settings.worker_metrics_port)
    WORKER_UP.labels(worker_id=WORKER_ID).set(1)
    log.info("Prometheus metrics live on :%d/metrics", settings.worker_metrics_port)

    while _RUNNING:
        rmq = None
        conn = None
        try:
            rds = redis.from_url(settings.redis_url, decode_responses=True)
            conn = get_conn()
            rmq = rmq_connect()
            ch = rmq.channel()
            declare_topology(ch)
            ch.basic_qos(prefetch_count=1)

            log.info("Connected to RabbitMQ; consuming from '%s' (prefetch=1).", settings.queue_raw)
            for method, _props, body in ch.consume(settings.queue_raw, auto_ack=False, inactivity_timeout=2.0):
                if not _RUNNING:
                    break
                if method is None:
                    continue

                t0 = time.monotonic()
                msg: Dict[str, Any] = {}
                try:
                    msg = json.loads(body.decode("utf-8"))
                    src = msg.get("source", "unknown")
                    count = _process_batch(msg, conn, rds)
                    elapsed = time.monotonic() - t0
                    PROCESS_DURATION.labels(source=src).observe(elapsed)
                    RECORDS_UPSERTED.labels(source=src, worker_id=WORKER_ID).inc(count)
                    BATCHES_PROCESSED.labels(status="done", worker_id=WORKER_ID).inc()
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                    log.info("DONE %s (%s): %d records in %.0fms", msg["batch_id"][:8], src, count, elapsed * 1000)

                except Exception as exc:
                    if conn:
                        conn.rollback()
                    retry_count = int(msg.get("retry_count", 0))
                    err_text = f"{type(exc).__name__}: {exc}"
                    next_retry = retry_count + 1

                    if msg and next_retry <= settings.max_retries:
                        # Transient/parse error: republish to delayed retry queue (TTL -> raw)
                        msg["retry_count"] = next_retry
                        msg["last_error"] = err_text
                        upsert_batch_audit(
                            conn,
                            batch_id=msg["batch_id"],
                            source=msg.get("source", "unknown"),
                            file_path=msg.get("file_path", ""),
                            status="pending",
                            error_message=err_text,
                            retry_count=next_retry,
                            processed_by=WORKER_ID,
                        )
                        conn.commit()
                        publish_json(ch, settings.queue_retry, msg)
                        BATCHES_PROCESSED.labels(status="retry", worker_id=WORKER_ID).inc()
                        log.warning("RETRY %d/%d for %s: %s", next_retry, settings.max_retries, msg["batch_id"][:8], err_text)
                    else:
                        # Exhausted retries or corrupt envelope -> route to Dead-Letter Queue
                        if msg.get("batch_id"):
                            upsert_batch_audit(
                                conn,
                                batch_id=msg["batch_id"],
                                source=msg.get("source", "unknown"),
                                file_path=msg.get("file_path", ""),
                                status="failed",
                                error_message=err_text,
                                retry_count=retry_count,
                                processed_by=WORKER_ID,
                            )
                            conn.commit()
                        dlq_payload = {
                            **msg,
                            "failed_by": WORKER_ID,
                            "error": err_text,
                            "raw_body": body.decode("utf-8", errors="replace"),
                            "failed_at": datetime.now(timezone.utc).isoformat(),
                        }
                        publish_json(ch, settings.queue_dlq, dlq_payload)
                        BATCHES_PROCESSED.labels(status="dlq", worker_id=WORKER_ID).inc()
                        DLQ_ROUTED.labels(reason=type(exc).__name__, worker_id=WORKER_ID).inc()
                        log.error("DLQ routed %s after %d retries: %s", msg.get("batch_id", "corrupt")[:8], retry_count, err_text)

                    ch.basic_ack(delivery_tag=method.delivery_tag)

            ch.cancel()
        except Exception as exc:
            log.warning("Worker loop disconnected (%s); reconnecting in 3s...", exc)
            time.sleep(3)
        finally:
            if rmq and rmq.is_open:
                rmq.close()
            if conn:
                conn.close()

    WORKER_UP.labels(worker_id=WORKER_ID).set(0)


if __name__ == "__main__":
    main()
