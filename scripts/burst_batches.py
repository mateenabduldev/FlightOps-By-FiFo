"""Burst N staged OpenSky batches into RabbitMQ for Scaling & Idempotency viva demos.

Creates (count - replays) distinct time-bucketed batches plus deliberate replays
so Team FiFo proves BOTH rapid 4-worker queue draining AND zero duplicate rows.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, "/app")
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.config import settings
from common.db import get_conn, upsert_batch_audit
from common.models import deterministic_batch_id, sha256_bytes
from common.rabbit import connect as rmq_connect, declare_topology, publish_json
from common.sim_data import generate_opensky_sim_payload


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=30, help="Total batches to burst")
    parser.add_argument("--replays", type=int, default=5, help="Deliberate duplicate-obs_time replays")
    args = parser.parse_args()

    conn = get_conn()
    rmq = rmq_connect()
    ch = rmq.channel()
    declare_topology(ch)

    date_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    base_ts = int(time.time())
    unique_count = max(1, args.count - args.replays)
    first_payload_bytes = None
    first_ts = base_ts - unique_count * 120

    for i in range(args.count):
        if i < unique_count:
            ts = base_ts - (unique_count - i) * 120
            payload = generate_opensky_sim_payload(now_ts=ts)
            raw_bytes = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            ident = f"burst:{ts}:{i}"
            if first_payload_bytes is None:
                first_payload_bytes = raw_bytes
        else:
            raw_bytes = first_payload_bytes
            ident = f"burst-replay:{first_ts}:{i}"

        digest = sha256_bytes(raw_bytes)
        batch_id = deterministic_batch_id("opensky", ident)
        rel_path = f"raw/{date_str}/opensky/{batch_id}.json"
        abs_path = Path(settings.staging_dir) / rel_path
        abs_path.parent.mkdir(parents=True, exist_ok=True)
        abs_path.write_bytes(raw_bytes)

        upsert_batch_audit(
            conn,
            batch_id=batch_id,
            source="opensky",
            file_path=rel_path,
            payload_sha256=digest,
            status="pending",
            record_count=11,
        )
        publish_json(
            ch,
            settings.queue_raw,
            {
                "batch_id": batch_id,
                "source": "opensky",
                "file_path": rel_path,
                "payload_sha256": digest,
                "mode": "viva-burst",
                "retry_count": 0,
                "enqueued_at": datetime.now(timezone.utc).isoformat(),
            },
        )
    conn.commit()
    rmq.close()
    conn.close()
    print(f"Queued {args.count} staged batches ({unique_count} unique + {args.replays} idempotency replays) -> batches.raw")


if __name__ == "__main__":
    main()
