-- FlightOps PostgreSQL Schema & Idempotency Design
-- Supports atomic ON CONFLICT upserts and zero-duplicate replays

CREATE TABLE IF NOT EXISTS airports (
    airport_icao     VARCHAR(4) PRIMARY KEY,
    iata_code        VARCHAR(3),
    city             VARCHAR(64) NOT NULL,
    country          VARCHAR(64) NOT NULL DEFAULT 'Pakistan',
    lat              DOUBLE PRECISION NOT NULL,
    lon              DOUBLE PRECISION NOT NULL,
    min_vis_meters   INTEGER NOT NULL DEFAULT 800,
    runway_elev_ft   INTEGER NOT NULL DEFAULT 0,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Seed core Pakistani airspace hubs (can also be updated via staging/inbox/airports_registry.csv)
INSERT INTO airports (airport_icao, iata_code, city, country, lat, lon, min_vis_meters, runway_elev_ft)
VALUES
    ('OPLA', 'LHE', 'Lahore',    'Pakistan', 31.5216, 74.4036, 800, 712),
    ('OPIS', 'ISB', 'Islamabad', 'Pakistan', 33.5605, 72.8526, 800, 1768),
    ('OPKC', 'KHI', 'Karachi',   'Pakistan', 24.9065, 67.1608, 800, 100)
ON CONFLICT (airport_icao) DO NOTHING;

-- Optional route enrichment supplied via CSV inbox drop-in (OpenSky ADS-B lacks route pairs!)
CREATE TABLE IF NOT EXISTS fleet_routes (
    callsign         VARCHAR(16) PRIMARY KEY,
    origin_iata      VARCHAR(8) NOT NULL,
    dest_iata        VARCHAR(8) NOT NULL,
    dest_icao        VARCHAR(4) REFERENCES airports(airport_icao),
    airline          VARCHAR(64),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Core cleaned telemetry table (composite idempotency key guarantees zero duplicates)
CREATE TABLE IF NOT EXISTS flight_telemetry (
    id               BIGSERIAL,
    icao24           VARCHAR(12) NOT NULL,
    callsign         VARCHAR(16),
    origin_country   VARCHAR(64),
    obs_time         TIMESTAMPTZ NOT NULL,
    lat              DOUBLE PRECISION NOT NULL,
    lon              DOUBLE PRECISION NOT NULL,
    alt_ft           INTEGER,
    on_ground        BOOLEAN NOT NULL DEFAULT FALSE,
    speed_kmh        NUMERIC(7,2),
    heading_deg      NUMERIC(6,2),
    vert_rate_fpm    INTEGER,
    target_icao      VARCHAR(4) REFERENCES airports(airport_icao),
    dist_km          NUMERIC(8,2),
    eta_minutes      NUMERIC(7,1),
    is_holding       BOOLEAN NOT NULL DEFAULT FALSE,
    holding_reason   TEXT,
    risk_level       VARCHAR(16) NOT NULL DEFAULT 'LOW' CHECK (risk_level IN ('LOW', 'MEDIUM', 'HIGH')),
    batch_id         UUID,
    processed_by     VARCHAR(64),
    ingested_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (icao24, obs_time)
);

CREATE INDEX IF NOT EXISTS idx_flight_obs_time ON flight_telemetry (obs_time DESC);
CREATE INDEX IF NOT EXISTS idx_flight_target_risk ON flight_telemetry (target_icao, risk_level, obs_time DESC);
CREATE INDEX IF NOT EXISTS idx_flight_holding ON flight_telemetry (is_holding) WHERE is_holding = TRUE;

-- Latest METAR observations per airport
CREATE TABLE IF NOT EXISTS airport_weather (
    airport_icao     VARCHAR(4) NOT NULL REFERENCES airports(airport_icao),
    obs_time         TIMESTAMPTZ NOT NULL,
    temp_c           NUMERIC(5,2),
    visibility_m     INTEGER,
    wind_kt          INTEGER,
    flight_cat       VARCHAR(12) NOT NULL DEFAULT 'UNKNOWN',
    weather_code     VARCHAR(32),
    raw_ob           TEXT,
    batch_id         UUID,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (airport_icao, obs_time)
);

CREATE INDEX IF NOT EXISTS idx_weather_obs_time ON airport_weather (airport_icao, obs_time DESC);

-- Batch lifecycle audit log (pending -> processing -> done | failed)
CREATE TABLE IF NOT EXISTS pipeline_batches (
    batch_id         UUID PRIMARY KEY,
    source           VARCHAR(32) NOT NULL,
    file_path        TEXT NOT NULL,
    payload_sha256   VARCHAR(64),
    status           VARCHAR(16) NOT NULL CHECK (status IN ('pending', 'processing', 'done', 'failed')),
    record_count     INTEGER NOT NULL DEFAULT 0,
    error_message    TEXT,
    retry_count      INTEGER NOT NULL DEFAULT 0,
    processed_by     VARCHAR(64),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_batches_status_updated ON pipeline_batches (status, updated_at DESC);

-- Helpful view: latest snapshot per active aircraft
CREATE OR REPLACE VIEW v_latest_flights AS
SELECT DISTINCT ON (ft.icao24)
    ft.icao24,
    COALESCE(NULLIF(TRIM(ft.callsign), ''), UPPER(ft.icao24)) AS callsign,
    ft.origin_country,
    ft.obs_time,
    ft.lat,
    ft.lon,
    ft.alt_ft,
    ft.on_ground,
    ft.speed_kmh,
    ft.heading_deg,
    ft.vert_rate_fpm,
    ft.target_icao,
    ft.dist_km,
    ft.eta_minutes,
    ft.is_holding,
    ft.holding_reason,
    ft.risk_level,
    ft.processed_by,
    fr.origin_iata,
    fr.dest_iata
FROM flight_telemetry ft
LEFT JOIN fleet_routes fr ON UPPER(TRIM(ft.callsign)) = UPPER(fr.callsign)
ORDER BY ft.icao24, ft.obs_time DESC;

-- Helpful view: latest METAR per airport
CREATE OR REPLACE VIEW v_latest_weather AS
SELECT DISTINCT ON (aw.airport_icao)
    aw.airport_icao,
    a.city,
    a.iata_code,
    a.min_vis_meters,
    aw.obs_time,
    aw.temp_c,
    aw.visibility_m,
    aw.wind_kt,
    aw.flight_cat,
    aw.weather_code,
    aw.raw_ob
FROM airport_weather aw
JOIN airports a ON a.airport_icao = aw.airport_icao
ORDER BY aw.airport_icao, aw.obs_time DESC;
