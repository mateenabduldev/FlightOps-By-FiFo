\echo '=== 1. Duplicate composite key check (MUST return 0 rows!) ==='
SELECT icao24, obs_time, COUNT(*) AS dup_count
FROM flight_telemetry
GROUP BY icao24, obs_time
HAVING COUNT(*) > 1;

\echo '=== 2. Duplicate weather key check (MUST return 0 rows!) ==='
SELECT airport_icao, obs_time, COUNT(*) AS dup_count
FROM airport_weather
GROUP BY airport_icao, obs_time
HAVING COUNT(*) > 1;

\echo '=== 3. Worker load distribution across replicas ==='
SELECT processed_by, status, COUNT(*) AS batches, SUM(record_count) AS total_records
FROM pipeline_batches
GROUP BY processed_by, status
ORDER BY status, processed_by;

\echo '=== 4. Holding patterns & high-risk summary ==='
SELECT target_icao, COUNT(*) AS flights,
       COUNT(*) FILTER (WHERE is_holding) AS holding,
       COUNT(*) FILTER (WHERE risk_level = 'HIGH') AS high_risk
FROM v_latest_flights
GROUP BY target_icao
ORDER BY target_icao;
