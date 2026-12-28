"""RabbitMQ connection and bounded retry-TTL -> DLQ topology."""
from __future__ import annotations

import json
import pika
from typing import Any, Dict

from common.config import settings


def connect() -> pika.BlockingConnection:
    credentials = pika.PlainCredentials(settings.rmq_user, settings.rmq_password)
    params = pika.ConnectionParameters(
        host=settings.rmq_host,
        port=settings.rmq_port,
        credentials=credentials,
        heartbeat=30,
        blocked_connection_timeout=60,
    )
    return pika.BlockingConnection(params)


def declare_topology(channel: pika.adapters.blocking_connection.BlockingChannel) -> None:
    """Declare durable raw, retry (TTL -> dead-letters back to raw), and DLQ queues."""
    channel.queue_declare(queue=settings.queue_dlq, durable=True)
    channel.queue_declare(queue=settings.queue_raw, durable=True)
    channel.queue_declare(
        queue=settings.queue_retry,
        durable=True,
        arguments={
            "x-message-ttl": settings.retry_ttl_ms,
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": settings.queue_raw,
        },
    )


def publish_json(channel, queue_name: str, payload: Dict[str, Any], headers: Dict[str, Any] | None = None) -> None:
    channel.basic_publish(
        exchange="",
        routing_key=queue_name,
        body=json.dumps(payload, default=str).encode("utf-8"),
        properties=pika.BasicProperties(
            delivery_mode=2,  # persistent on disk
            content_type="application/json",
            headers=headers or {},
        ),
    )
