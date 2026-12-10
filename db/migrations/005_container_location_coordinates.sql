ALTER TABLE containers
    ADD COLUMN IF NOT EXISTS origin_latitude DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS origin_longitude DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS destination_latitude DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS destination_longitude DOUBLE PRECISION;

ALTER TABLE sensor_readings
    ADD COLUMN IF NOT EXISTS latitude DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS longitude DOUBLE PRECISION;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'containers'::regclass
          AND conname = 'ck_containers_origin_coordinates'
    ) THEN
        ALTER TABLE containers ADD CONSTRAINT ck_containers_origin_coordinates CHECK (
            (origin_latitude IS NULL AND origin_longitude IS NULL)
            OR (origin_latitude BETWEEN -90 AND 90 AND origin_longitude BETWEEN -180 AND 180)
        );
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'containers'::regclass
          AND conname = 'ck_containers_destination_coordinates'
    ) THEN
        ALTER TABLE containers ADD CONSTRAINT ck_containers_destination_coordinates CHECK (
            (destination_latitude IS NULL AND destination_longitude IS NULL)
            OR (destination_latitude BETWEEN -90 AND 90 AND destination_longitude BETWEEN -180 AND 180)
        );
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'sensor_readings'::regclass
          AND conname = 'ck_sensor_readings_coordinates'
    ) THEN
        ALTER TABLE sensor_readings ADD CONSTRAINT ck_sensor_readings_coordinates CHECK (
            (latitude IS NULL AND longitude IS NULL)
            OR (latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180)
        );
    END IF;
END $$;

CREATE OR REPLACE VIEW "MART_LIVE_MONITORING" AS
WITH latest_reading AS (
    SELECT DISTINCT ON (container_id) *
    FROM sensor_readings
    ORDER BY container_id, event_time DESC, received_at DESC
), open_alerts AS (
    SELECT container_id, COUNT(*) AS open_alert_count
    FROM container_alerts
    WHERE state = 'open'
    GROUP BY container_id
)
SELECT
    c.container_id,
    c.product,
    c.quantity_kg,
    c.origin,
    c.destination,
    c.status AS container_status,
    c.currency,
    r.event_id AS latest_event_id,
    r.event_time AS last_reading_at,
    r.temperature_c,
    r.humidity_pct,
    r.vibration_g,
    GREATEST(EXTRACT(EPOCH FROM (NOW() - r.event_time)), 0)::BIGINT AS sensor_freshness_seconds,
    COALESCE(a.risk_score, 0) AS risk_score,
    CASE
      WHEN r.event_id IS NULL THEN 'no_data'
      WHEN NOW() - r.event_time > INTERVAL '30 minutes' THEN 'stale'
      ELSE COALESCE(a.risk_status, 'unscored')
    END AS health_status,
    COALESCE(oa.open_alert_count, 0) AS open_alert_count,
    c.updated_at,
    c.contract_price_per_kg,
    (c.quantity_kg * c.contract_price_per_kg)::NUMERIC(16, 2) AS shipment_value,
    r.latitude AS current_latitude,
    r.longitude AS current_longitude,
    c.origin_latitude,
    c.origin_longitude,
    c.destination_latitude,
    c.destination_longitude,
    r.source AS latest_reading_source
FROM containers c
LEFT JOIN latest_reading r ON r.container_id = c.container_id
LEFT JOIN risk_assessments a ON a.event_id = r.event_id AND a.container_id = c.container_id
LEFT JOIN open_alerts oa ON oa.container_id = c.container_id;
