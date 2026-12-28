import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    # Postgres
    pg_host: str = os.getenv("POSTGRES_HOST", "postgres")
    pg_port: int = int(os.getenv("POSTGRES_PORT", "5432"))
    pg_db: str = os.getenv("POSTGRES_DB", "flightops")
    pg_user: str = os.getenv("POSTGRES_USER", "flightops_admin")
    pg_password: str = os.getenv("POSTGRES_PASSWORD", "change_me_flightops_2026")

    # RabbitMQ
    rmq_host: str = os.getenv("RABBITMQ_HOST", "rabbitmq")
    rmq_port: int = int(os.getenv("RABBITMQ_PORT", "5672"))
    rmq_user: str = os.getenv("RABBITMQ_USER", "flightops")
    rmq_password: str = os.getenv("RABBITMQ_PASSWORD", "change_me_rabbit_2026")

    # Queues
    queue_raw: str = "batches.raw"
    queue_retry: str = "batches.retry"
    queue_dlq: str = "batches.dlq"
    max_retries: int = int(os.getenv("WORKER_MAX_RETRIES", "3"))
    retry_ttl_ms: int = int(os.getenv("WORKER_RETRY_TTL_MS", "5000"))

    # Redis
    redis_url: str = os.getenv("REDIS_URL", "redis://redis:6379/0")
    redis_channel: str = "flightops:telemetry"
    track_ttl_seconds: int = 900  # 15 minutes

    # Storage
    staging_dir: str = os.getenv("STAGING_DIR", "/staging")

    # Ingestion
    mode: str = os.getenv("FLIGHTOPS_MODE", "hybrid").lower()
    ingest_interval_s: int = int(os.getenv("INGEST_INTERVAL_SECONDS", "120"))
    metar_stations: str = os.getenv("METAR_STATIONS", "OPLA,OPIS,OPKC")
    pushgateway_url: str = os.getenv("PUSHGATEWAY_URL", "http://pushgateway:9091")

    # OpenSky bounding box (Pakistan airspace)
    bbox_lamin: float = float(os.getenv("OPENSKY_BBOX_LAMIN", "23.5"))
    bbox_lomin: float = float(os.getenv("OPENSKY_BBOX_LOMIN", "60.5"))
    bbox_lamax: float = float(os.getenv("OPENSKY_BBOX_LAMAX", "37.5"))
    bbox_lomax: float = float(os.getenv("OPENSKY_BBOX_LOMAX", "77.5"))
    opensky_client_id: str = os.getenv("OPENSKY_CLIENT_ID", "")
    opensky_client_secret: str = os.getenv("OPENSKY_CLIENT_SECRET", "")

    # Worker
    worker_metrics_port: int = int(os.getenv("WORKER_METRICS_PORT", "8001"))
    worker_sim_delay_ms: int = int(os.getenv("WORKER_SIM_DELAY_MS", "250"))

    @property
    def pg_dsn(self) -> str:
        return (
            f"host={self.pg_host} port={self.pg_port} dbname={self.pg_db} "
            f"user={self.pg_user} password={self.pg_password}"
        )


settings = Settings()
