ALTER TABLE containers
    ADD COLUMN IF NOT EXISTS origin_latitude DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS origin_longitude DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS destination_latitude DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS destination_longitude DOUBLE PRECISION;

ALTER TABLE sensor_readings
    ADD COLUMN IF NOT EXISTS latitude DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS longitude DOUBLE PRECISION;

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

CREATE OR REPLACE VIEW "MART_EXECUTIVE_OVERVIEW" AS
SELECT
    COUNT(*)::BIGINT AS total_containers,
    COUNT(*) FILTER (WHERE container_status = 'in_transit')::BIGINT AS in_transit_containers,
    COUNT(*) FILTER (WHERE health_status = 'healthy')::BIGINT AS healthy_containers,
    COALESCE(ROUND(100.0 * COUNT(*) FILTER (WHERE health_status = 'healthy') / NULLIF(COUNT(*), 0), 2), 0) AS health_rate_pct,
    COUNT(*) FILTER (WHERE health_status = 'warning')::BIGINT AS warning_containers,
    COUNT(*) FILTER (WHERE health_status = 'critical')::BIGINT AS critical_containers,
    COUNT(*) FILTER (WHERE health_status IN ('stale', 'no_data'))::BIGINT AS stale_or_unmonitored_containers,
    COALESCE(ROUND(AVG(risk_score)::NUMERIC, 2), 0) AS average_risk_score,
    COALESCE(SUM(open_alert_count), 0)::BIGINT AS open_alerts,
    (SELECT COUNT(*)::BIGINT FROM "MART_FINANCIAL_ARBITRAGE") AS priced_opportunities,
    COALESCE((SELECT SUM(net_opportunity) FROM "MART_FINANCIAL_ARBITRAGE" WHERE net_opportunity > 0), 0)::NUMERIC(16, 2) AS positive_net_opportunity,
    NOW() AS refreshed_at,
    COALESCE(SUM(shipment_value), 0)::NUMERIC(18, 2) AS total_financial_exposure
FROM "MART_LIVE_MONITORING";
