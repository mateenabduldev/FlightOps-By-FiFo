"""PostgreSQL idempotent upsert helpers and batch audit log operations."""
from __future__ import annotations

import psycopg2
import psycopg2.extras
from typing import Any, Dict, List, Optional

from common.config import settings


def get_conn():
    conn = psycopg2.connect(settings.pg_dsn)
    conn.autocommit = False
    return conn


def upsert_batch_audit(
    conn,
    *,
    batch_id: str,
    source: str,
    file_path: str,
    status: str,
    payload_sha256: Optional[str] = None,
    record_count: int = 0,
    error_message: Optional[str] = None,
    retry_count: int = 0,
    processed_by: Optional[str] = None,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO pipeline_batches
                (batch_id, source, file_path, payload_sha256, status, record_count, error_message, retry_count, processed_by, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (batch_id) DO UPDATE SET
                status = EXCLUDED.status,
                record_count = GREATEST(pipeline_batches.record_count, EXCLUDED.record_count),
                error_message = EXCLUDED.error_message,
                retry_count = GREATEST(pipeline_batches.retry_count, EXCLUDED.retry_count),
                processed_by = COALESCE(EXCLUDED.processed_by, pipeline_batches.processed_by),
                updated_at = NOW();
            """,
            (batch_id, source, file_path, payload_sha256, status, record_count, error_message, retry_count, processed_by),
        )


def load_airports(conn) -> Dict[str, Dict[str, Any]]:
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT airport_icao, iata_code, city, lat, lon, min_vis_meters, runway_elev_ft FROM airports;")
        return {r["airport_icao"]: dict(r) for r in cur.fetchall()}


def load_fleet_routes(conn) -> Dict[str, Dict[str, Any]]:
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT callsign, origin_iata, dest_iata, dest_icao, airline FROM fleet_routes;")
        return {r["callsign"].upper(): dict(r) for r in cur.fetchall()}


def load_latest_weather_map(conn) -> Dict[str, Dict[str, Any]]:
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT airport_icao, visibility_m, wind_kt, flight_cat, weather_code FROM v_latest_weather;")
        return {r["airport_icao"]: dict(r) for r in cur.fetchall()}


def upsert_airports(conn, rows: List[Dict[str, Any]]) -> int:
    if not rows:
        return 0
    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(
            cur,
            """
            INSERT INTO airports (airport_icao, iata_code, city, country, lat, lon, min_vis_meters, runway_elev_ft, updated_at)
            VALUES (%(airport_icao)s, %(iata_code)s, %(city)s, %(country)s, %(lat)s, %(lon)s, %(min_vis_meters)s, %(runway_elev_ft)s, NOW())
            ON CONFLICT (airport_icao) DO UPDATE SET
                iata_code = COALESCE(EXCLUDED.iata_code, airports.iata_code),
                city = EXCLUDED.city,
                country = EXCLUDED.country,
                lat = EXCLUDED.lat,
                lon = EXCLUDED.lon,
                min_vis_meters = EXCLUDED.min_vis_meters,
                runway_elev_ft = EXCLUDED.runway_elev_ft,
                updated_at = NOW();
            """,
            rows,
        )
    return len(rows)


def upsert_fleet_routes(conn, rows: List[Dict[str, Any]]) -> int:
    if not rows:
        return 0
    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(
            cur,
            """
            INSERT INTO fleet_routes (callsign, origin_iata, dest_iata, dest_icao, airline, updated_at)
            VALUES (%(callsign)s, %(origin_iata)s, %(dest_iata)s, %(dest_icao)s, %(airline)s, NOW())
            ON CONFLICT (callsign) DO UPDATE SET
                origin_iata = EXCLUDED.origin_iata,
                dest_iata = EXCLUDED.dest_iata,
                dest_icao = EXCLUDED.dest_icao,
                airline = EXCLUDED.airline,
                updated_at = NOW();
            """,
            rows,
        )
    return len(rows)


def upsert_weather(conn, rows: List[Dict[str, Any]], batch_id: str) -> int:
    if not rows:
        return 0
    data = [{**r, "batch_id": batch_id} for r in rows]
    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(
            cur,
            """
            INSERT INTO airport_weather
                (airport_icao, obs_time, temp_c, visibility_m, wind_kt, flight_cat, weather_code, raw_ob, batch_id, updated_at)
            VALUES
                (%(airport_icao)s, %(obs_time)s, %(temp_c)s, %(visibility_m)s, %(wind_kt)s, %(flight_cat)s, %(weather_code)s, %(raw_ob)s, %(batch_id)s, NOW())
            ON CONFLICT (airport_icao, obs_time) DO UPDATE SET
                temp_c = EXCLUDED.temp_c,
                visibility_m = EXCLUDED.visibility_m,
                wind_kt = EXCLUDED.wind_kt,
                flight_cat = EXCLUDED.flight_cat,
                weather_code = EXCLUDED.weather_code,
                raw_ob = EXCLUDED.raw_ob,
                batch_id = EXCLUDED.batch_id,
                updated_at = NOW();
            """,
            data,
        )
    return len(rows)


def upsert_telemetry(conn, rows: List[Dict[str, Any]], batch_id: str, worker_id: str) -> int:
    if not rows:
        return 0
    data = [{**r, "batch_id": batch_id, "processed_by": worker_id} for r in rows]
    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(
            cur,
            """
            INSERT INTO flight_telemetry
                (icao24, callsign, origin_country, obs_time, lat, lon, alt_ft, on_ground,
                 speed_kmh, heading_deg, vert_rate_fpm, target_icao, dist_km, eta_minutes,
                 is_holding, holding_reason, risk_level, batch_id, processed_by, ingested_at)
            VALUES
                (%(icao24)s, %(callsign)s, %(origin_country)s, %(obs_time)s, %(lat)s, %(lon)s, %(alt_ft)s, %(on_ground)s,
                 %(speed_kmh)s, %(heading_deg)s, %(vert_rate_fpm)s, %(target_icao)s, %(dist_km)s, %(eta_minutes)s,
                 %(is_holding)s, %(holding_reason)s, %(risk_level)s, %(batch_id)s, %(processed_by)s, NOW())
            ON CONFLICT (icao24, obs_time) DO UPDATE SET
                callsign = COALESCE(EXCLUDED.callsign, flight_telemetry.callsign),
                lat = EXCLUDED.lat,
                lon = EXCLUDED.lon,
                alt_ft = EXCLUDED.alt_ft,
                on_ground = EXCLUDED.on_ground,
                speed_kmh = EXCLUDED.speed_kmh,
                heading_deg = EXCLUDED.heading_deg,
                vert_rate_fpm = EXCLUDED.vert_rate_fpm,
                target_icao = EXCLUDED.target_icao,
                dist_km = EXCLUDED.dist_km,
                eta_minutes = EXCLUDED.eta_minutes,
                is_holding = EXCLUDED.is_holding,
                holding_reason = EXCLUDED.holding_reason,
                risk_level = EXCLUDED.risk_level,
                batch_id = EXCLUDED.batch_id,
                processed_by = EXCLUDED.processed_by,
                ingested_at = NOW();
            """,
            data,
        )
    return len(rows)
