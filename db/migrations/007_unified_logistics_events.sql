ALTER TABLE containers
    ADD COLUMN IF NOT EXISTS route_progress_pct NUMERIC(5, 2);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'containers'::regclass
          AND conname = 'ck_containers_route_progress_pct'
    ) THEN
        ALTER TABLE containers ADD CONSTRAINT ck_containers_route_progress_pct
            CHECK (route_progress_pct IS NULL OR route_progress_pct BETWEEN 0 AND 100);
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
    r.source AS latest_reading_source,
    c.route_progress_pct,
    CASE
        WHEN r.source = 'simulation' THEN 'Illustrative demo route'
        WHEN r.source IS NULL THEN 'No reported sensor position'
        ELSE 'Device-reported position'
    END::TEXT AS route_source
FROM containers c
LEFT JOIN latest_reading r ON r.container_id = c.container_id
LEFT JOIN risk_assessments a ON a.event_id = r.event_id AND a.container_id = c.container_id
LEFT JOIN open_alerts oa ON oa.container_id = c.container_id;

CREATE OR REPLACE VIEW "MART_LOGISTICS_HISTORY" AS
SELECT * FROM "MART_KAGGLE_LOGISTICS";

CREATE OR REPLACE VIEW "MART_COMBINED_LOGISTICS" AS
SELECT
    ('LIVE:' || r.event_id)::TEXT AS record_id,
    'Current telemetry'::TEXT AS record_type,
    r.container_id::TEXT AS container_id,
    NULL::TEXT AS source_asset_id,
    c.product::TEXT AS product,
    c.origin::TEXT AS origin,
    c.destination::TEXT AS destination,
    (r.event_time AT TIME ZONE 'UTC')::TIMESTAMP WITHOUT TIME ZONE AS event_time,
    r.latitude::DOUBLE PRECISION AS latitude,
    r.longitude::DOUBLE PRECISION AS longitude,
    r.latitude::DOUBLE PRECISION AS current_latitude,
    r.longitude::DOUBLE PRECISION AS current_longitude,
    r.temperature_c::NUMERIC AS temperature_c,
    r.humidity_pct::NUMERIC AS humidity_pct,
    r.vibration_g::NUMERIC AS vibration_g,
    a.risk_score::NUMERIC AS risk_score,
    a.risk_status::TEXT AS health_status,
    c.status::TEXT AS container_status,
    CASE c.status
        WHEN 'in_transit' THEN 'In Transit'
        WHEN 'delayed' THEN 'Delayed'
        WHEN 'delivered' THEN 'Delivered'
        WHEN 'exception' THEN 'Exception'
        ELSE c.status
    END::TEXT AS shipment_status,
    c.container_id::TEXT AS tracking_reference,
    c.route_progress_pct::NUMERIC AS route_progress_pct,
    CASE
        WHEN r.source = 'simulation' THEN 'Illustrative demo route'
        WHEN r.source IS NULL THEN 'No reported sensor position'
        ELSE 'Device-reported position'
    END::TEXT AS route_source,
    GREATEST(EXTRACT(EPOCH FROM (NOW() - r.event_time)), 0)::BIGINT AS sensor_freshness_seconds,
    COALESCE(oa.open_alert_count, 0)::BIGINT AS open_alert_count,
    r.source::TEXT AS latest_reading_source,
    r.event_id::TEXT AS latest_event_id,
    NULL::TEXT AS sample_id,
    NULL::INTEGER AS inventory_level,
    NULL::TEXT AS traffic_status,
    NULL::INTEGER AS waiting_time_minutes,
    NULL::NUMERIC AS transaction_amount_source_units,
    NULL::NUMERIC AS delayed_transaction_amount_source_units,
    NULL::INTEGER AS user_purchase_frequency,
    NULL::TEXT AS logistics_delay_reason,
    NULL::TEXT AS delay_reason_label,
    NULL::NUMERIC AS asset_utilization_pct,
    NULL::INTEGER AS demand_forecast,
    NULL::SMALLINT AS logistics_delay_flag,
    NULL::TEXT AS delay_status,
    NULL::NUMERIC AS delay_indicator_pct,
    NULL::DOUBLE PRECISION AS reported_latitude,
    NULL::DOUBLE PRECISION AS reported_longitude,
    'operational'::TEXT AS observed_source
FROM sensor_readings r
JOIN containers c USING (container_id)
LEFT JOIN risk_assessments a USING (event_id, container_id)
LEFT JOIN LATERAL (
    SELECT COUNT(*) AS open_alert_count
    FROM container_alerts ca
    WHERE ca.container_id = r.container_id AND ca.state = 'open'
) oa ON TRUE

UNION ALL

SELECT
    ('HIST:' || h.sample_id)::TEXT AS record_id,
    'Historical observation'::TEXT AS record_type,
    COALESCE(c.container_id, 'DEMO-' || UPPER(REPLACE(h.source_asset_id, '_', '-')))::TEXT AS container_id,
    h.source_asset_id::TEXT AS source_asset_id,
    c.product::TEXT AS product,
    c.origin::TEXT AS origin,
    c.destination::TEXT AS destination,
    h.event_time::TIMESTAMP WITHOUT TIME ZONE AS event_time,
    h.latitude::DOUBLE PRECISION AS latitude,
    h.longitude::DOUBLE PRECISION AS longitude,
    NULL::DOUBLE PRECISION AS current_latitude,
    NULL::DOUBLE PRECISION AS current_longitude,
    h.temperature_c::NUMERIC AS temperature_c,
    h.humidity_pct::NUMERIC AS humidity_pct,
    NULL::NUMERIC AS vibration_g,
    NULL::NUMERIC AS risk_score,
    NULL::TEXT AS health_status,
    CASE h.shipment_status
        WHEN 'In Transit' THEN 'in_transit'
        WHEN 'Delayed' THEN 'delayed'
        WHEN 'Delivered' THEN 'delivered'
        ELSE NULL
    END::TEXT AS container_status,
    h.shipment_status::TEXT AS shipment_status,
    COALESCE(c.container_id, 'DEMO-' || UPPER(REPLACE(h.source_asset_id, '_', '-')))::TEXT AS tracking_reference,
    NULL::NUMERIC AS route_progress_pct,
    'Historical observation; coordinates are not route-valid'::TEXT AS route_source,
    NULL::BIGINT AS sensor_freshness_seconds,
    NULL::BIGINT AS open_alert_count,
    'historical'::TEXT AS latest_reading_source,
    NULL::TEXT AS latest_event_id,
    h.sample_id::TEXT AS sample_id,
    h.inventory_level::INTEGER AS inventory_level,
    h.traffic_status::TEXT AS traffic_status,
    h.waiting_time_minutes::INTEGER AS waiting_time_minutes,
    h.transaction_amount_source_units::NUMERIC AS transaction_amount_source_units,
    h.delayed_transaction_amount_source_units::NUMERIC AS delayed_transaction_amount_source_units,
    h.user_purchase_frequency::INTEGER AS user_purchase_frequency,
    h.logistics_delay_reason::TEXT AS logistics_delay_reason,
    h.delay_reason_label::TEXT AS delay_reason_label,
    h.asset_utilization_pct::NUMERIC AS asset_utilization_pct,
    h.demand_forecast::INTEGER AS demand_forecast,
    h.logistics_delay_flag::SMALLINT AS logistics_delay_flag,
    h.delay_status::TEXT AS delay_status,
    h.delay_indicator_pct::NUMERIC AS delay_indicator_pct,
    h.latitude::DOUBLE PRECISION AS reported_latitude,
    h.longitude::DOUBLE PRECISION AS reported_longitude,
    'historical'::TEXT AS observed_source
FROM "MART_LOGISTICS_HISTORY" h
LEFT JOIN containers c
  ON c.container_id = 'DEMO-' || UPPER(REPLACE(h.source_asset_id, '_', '-'));
