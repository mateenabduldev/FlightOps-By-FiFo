"""FlightOps FastAPI Live WebSocket & REST API."""
from __future__ import annotations

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Set

import psycopg2.extras
import redis.asyncio as aioredis
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Gauge, generate_latest

from common.config import settings
from common.db import get_conn

logging.basicConfig(level=logging.INFO, format="%(asctime)s [API] %(levelname)s %(message)s")
log = logging.getLogger("api")

WS_CLIENTS = Gauge("flightops_ws_connected_clients", "Connected WebSocket dashboard clients")


class ConnectionManager:
    def __init__(self) -> None:
        self.active: Set[WebSocket] = set()

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self.active.add(ws)
        WS_CLIENTS.set(len(self.active))

    def disconnect(self, ws: WebSocket) -> None:
        self.active.discard(ws)
        WS_CLIENTS.set(len(self.active))

    async def broadcast(self, message: str) -> None:
        dead: List[WebSocket] = []
        for ws in list(self.active):
            try:
                await ws.send_text(message)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)


manager = ConnectionManager()


def _serialize_rows(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    out = []
    for r in rows:
        d = {}
        for k, v in r.items():
            if hasattr(v, "isoformat"):
                d[k] = v.isoformat()
            elif type(v).__name__ == "Decimal":
                d[k] = float(v)
            else:
                d[k] = v
        out.append(d)
    return out


def _query_snapshot() -> Dict[str, Any]:
    conn = get_conn()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("SELECT * FROM v_latest_flights ORDER BY is_holding DESC, risk_level DESC, dist_km ASC NULLS LAST;")
            flights = _serialize_rows(cur.fetchall())

            cur.execute("SELECT * FROM v_latest_weather ORDER BY airport_icao;")
            weather = _serialize_rows(cur.fetchall())

            cur.execute("SELECT airport_icao, iata_code, city, lat, lon, min_vis_meters FROM airports ORDER BY airport_icao;")
            airports = _serialize_rows(cur.fetchall())

            cur.execute(
                "SELECT batch_id::text, source, status, record_count, retry_count, processed_by, updated_at, error_message "
                "FROM pipeline_batches ORDER BY updated_at DESC LIMIT 15;"
            )
            batches = _serialize_rows(cur.fetchall())
        return {
            "type": "snapshot",
            "flights": flights,
            "weather": weather,
            "airports": airports,
            "batches": batches,
        }
    finally:
        conn.close()


async def _redis_listener(stop_event: asyncio.Event) -> None:
    while not stop_event.is_set():
        rds = None
        try:
            rds = aioredis.from_url(settings.redis_url, decode_responses=True)
            pubsub = rds.pubsub()
            await pubsub.subscribe(settings.redis_channel)
            log.info("Subscribed to Redis Pub/Sub channel '%s'.", settings.redis_channel)
            while not stop_event.is_set():
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg and msg.get("data"):
                    await manager.broadcast(str(msg["data"]))
                await asyncio.sleep(0.05)
        except Exception as exc:
            log.warning("Redis listener error (%s); retrying in 2s.", exc)
            await asyncio.sleep(2.0)
        finally:
            if rds:
                await rds.aclose()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    stop_event = asyncio.Event()
    task = asyncio.create_task(_redis_listener(stop_event))
    yield
    stop_event.set()
    task.cancel()


app = FastAPI(title="FlightOps Airspace Telemetry API", version="1.0.0", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)


@app.get("/api/health")
def health():
    return {"status": "ok", "service": "flightops-api"}


@app.get("/api/metrics")
def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/api/snapshot")
def snapshot():
    return _query_snapshot()


@app.get("/api/flights")
def get_flights():
    return _query_snapshot()["flights"]


@app.get("/api/weather")
def get_weather():
    return _query_snapshot()["weather"]


@app.get("/api/batches")
def get_batches():
    return _query_snapshot()["batches"]


@app.get("/api/integrity")
def check_integrity():
    conn = get_conn()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                "SELECT COUNT(*) AS total_rows, "
                "(SELECT COUNT(*) FROM (SELECT 1 FROM flight_telemetry GROUP BY icao24, obs_time HAVING COUNT(*) > 1) d) AS duplicate_telemetry_keys, "
                "(SELECT COUNT(*) FROM pipeline_batches WHERE status='done') AS done_batches, "
                "(SELECT COUNT(*) FROM pipeline_batches WHERE status='failed') AS failed_batches "
                "FROM flight_telemetry;"
            )
            return dict(cur.fetchone())
    finally:
        conn.close()


@app.websocket("/ws/telemetry")
async def ws_telemetry(ws: WebSocket):
    await manager.connect(ws)
    try:
        # Push initial snapshot from PostgreSQL immediately on connect
        snap = await asyncio.to_thread(_query_snapshot)
        await ws.send_text(json.dumps(snap, default=str))
        while True:
            # Keep socket alive; ignore client heartbeats/pings
            await ws.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(ws)
    except Exception:
        manager.disconnect(ws)
