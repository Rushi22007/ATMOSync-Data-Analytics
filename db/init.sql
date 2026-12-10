CREATE TABLE IF NOT EXISTS containers (
    container_id TEXT PRIMARY KEY,
    product TEXT NOT NULL,
    quantity_kg NUMERIC(14, 3) NOT NULL CHECK (quantity_kg > 0),
    origin TEXT NOT NULL,
    destination TEXT NOT NULL,
    origin_latitude DOUBLE PRECISION,
    origin_longitude DOUBLE PRECISION,
    destination_latitude DOUBLE PRECISION,
    destination_longitude DOUBLE PRECISION,
    currency CHAR(3) NOT NULL DEFAULT 'USD',
    status TEXT NOT NULL DEFAULT 'in_transit'
        CHECK (status IN ('in_transit', 'delayed', 'delivered', 'exception')),
    min_temp_c NUMERIC(8, 3) NOT NULL,
    max_temp_c NUMERIC(8, 3) NOT NULL,
    max_humidity_pct NUMERIC(8, 3) NOT NULL CHECK (max_humidity_pct > 0 AND max_humidity_pct <= 100),
    max_vibration_g NUMERIC(8, 4) NOT NULL CHECK (max_vibration_g > 0),
    contract_price_per_kg NUMERIC(14, 4) NOT NULL CHECK (contract_price_per_kg >= 0),
    logistics_cost NUMERIC(14, 2) NOT NULL DEFAULT 0 CHECK (logistics_cost >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (min_temp_c <= max_temp_c),
    CONSTRAINT ck_containers_origin_coordinates CHECK (
        (origin_latitude IS NULL AND origin_longitude IS NULL)
        OR (origin_latitude BETWEEN -90 AND 90 AND origin_longitude BETWEEN -180 AND 180)
    ),
    CONSTRAINT ck_containers_destination_coordinates CHECK (
        (destination_latitude IS NULL AND destination_longitude IS NULL)
        OR (destination_latitude BETWEEN -90 AND 90 AND destination_longitude BETWEEN -180 AND 180)
    )
);

CREATE TABLE IF NOT EXISTS sensor_readings (
    event_id TEXT PRIMARY KEY,
    container_id TEXT NOT NULL REFERENCES containers(container_id),
    product TEXT NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    temperature_c NUMERIC(8, 3) NOT NULL,
    humidity_pct NUMERIC(8, 3) NOT NULL CHECK (humidity_pct BETWEEN 0 AND 100),
    vibration_g NUMERIC(10, 5) NOT NULL CHECK (vibration_g >= 0),
    location TEXT,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    source TEXT NOT NULL DEFAULT 'device' CHECK (source IN ('device', 'simulation', 'manual')),
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_sensor_readings_coordinates CHECK (
        (latitude IS NULL AND longitude IS NULL)
        OR (latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180)
    )
);
CREATE INDEX IF NOT EXISTS ix_sensor_readings_container_time ON sensor_readings(container_id, event_time DESC);
CREATE INDEX IF NOT EXISTS ix_sensor_readings_time ON sensor_readings(event_time DESC);

CREATE TABLE IF NOT EXISTS container_events (
    event_id TEXT PRIMARY KEY,
    container_id TEXT NOT NULL REFERENCES containers(container_id),
    event_type TEXT NOT NULL,
    status TEXT,
    note TEXT,
    event_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS ix_container_events_container_time ON container_events(container_id, event_time DESC);

CREATE TABLE IF NOT EXISTS risk_assessments (
    event_id TEXT PRIMARY KEY REFERENCES sensor_readings(event_id),
    container_id TEXT NOT NULL REFERENCES containers(container_id),
    risk_score NUMERIC(6, 2) NOT NULL CHECK (risk_score BETWEEN 0 AND 100),
    risk_status TEXT NOT NULL CHECK (risk_status IN ('healthy', 'warning', 'critical')),
    temperature_component NUMERIC(6, 2) NOT NULL,
    humidity_component NUMERIC(6, 2) NOT NULL,
    vibration_component NUMERIC(6, 2) NOT NULL,
    reasons TEXT[] NOT NULL DEFAULT '{}',
    model_type TEXT NOT NULL,
    assessed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS ix_risk_assessments_container_time ON risk_assessments(container_id, assessed_at DESC);
CREATE INDEX IF NOT EXISTS ix_risk_assessments_status ON risk_assessments(risk_status, assessed_at DESC);

CREATE TABLE IF NOT EXISTS container_alerts (
    alert_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE REFERENCES sensor_readings(event_id),
    container_id TEXT NOT NULL REFERENCES containers(container_id),
    severity TEXT NOT NULL CHECK (severity IN ('warning', 'critical')),
    risk_score NUMERIC(6, 2) NOT NULL,
    message TEXT NOT NULL,
    reasons TEXT[] NOT NULL DEFAULT '{}',
    state TEXT NOT NULL DEFAULT 'open' CHECK (state IN ('open', 'acknowledged', 'resolved')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    acknowledged_at TIMESTAMPTZ,
    resolved_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS ix_container_alerts_state_time ON container_alerts(state, created_at DESC);

CREATE TABLE IF NOT EXISTS market_prices (
    event_id TEXT PRIMARY KEY,
    product TEXT NOT NULL,
    location TEXT NOT NULL,
    price_per_kg NUMERIC(14, 4) NOT NULL CHECK (price_per_kg >= 0),
    currency CHAR(3) NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    source TEXT NOT NULL DEFAULT 'manual',
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS ix_market_prices_product_location_time ON market_prices(product, location, observed_at DESC);

CREATE TABLE IF NOT EXISTS arbitrage_opportunities (
    opportunity_id TEXT PRIMARY KEY,
    container_id TEXT NOT NULL REFERENCES containers(container_id),
    market_price_event_id TEXT NOT NULL REFERENCES market_prices(event_id),
    sensor_event_id TEXT NOT NULL REFERENCES risk_assessments(event_id),
    risk_score NUMERIC(6, 2) NOT NULL,
    contract_price_per_kg NUMERIC(14, 4) NOT NULL,
    destination_price_per_kg NUMERIC(14, 4) NOT NULL,
    quantity_kg NUMERIC(14, 3) NOT NULL,
    gross_market_spread NUMERIC(16, 2) NOT NULL,
    expected_spoilage_loss NUMERIC(16, 2) NOT NULL,
    logistics_cost NUMERIC(16, 2) NOT NULL,
    net_opportunity NUMERIC(16, 2) NOT NULL,
    currency CHAR(3) NOT NULL,
    calculated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (container_id, market_price_event_id)
);
CREATE INDEX IF NOT EXISTS ix_arbitrage_opportunity_net ON arbitrage_opportunities(net_opportunity DESC, calculated_at DESC);

CREATE OR REPLACE VIEW "MART_CONTAINER_HEALTH" AS
SELECT
    r.event_id,
    r.container_id,
    c.product,
    c.origin,
    c.destination,
    c.status AS container_status,
    r.event_time,
    r.temperature_c,
    r.humidity_pct,
    r.vibration_g,
    c.min_temp_c,
    c.max_temp_c,
    c.max_humidity_pct,
    c.max_vibration_g,
    a.risk_score,
    a.risk_status AS health_status,
    a.temperature_component,
    a.humidity_component,
    a.vibration_component,
    a.reasons,
    a.model_type,
    GREATEST(EXTRACT(EPOCH FROM (NOW() - r.event_time)), 0)::BIGINT AS reading_age_seconds
FROM sensor_readings r
JOIN containers c USING (container_id)
JOIN risk_assessments a USING (event_id, container_id);

CREATE OR REPLACE VIEW "MART_RISK_INTELLIGENCE" AS
SELECT
    h.event_id,
    h.container_id,
    h.product,
    h.origin,
    h.destination,
    h.event_time,
    h.temperature_c,
    h.humidity_pct,
    h.vibration_g,
    h.min_temp_c,
    h.max_temp_c,
    GREATEST(h.min_temp_c - h.temperature_c, h.temperature_c - h.max_temp_c, 0) AS temperature_deviation_c,
    h.max_humidity_pct,
    GREATEST(h.humidity_pct - h.max_humidity_pct, 0) AS humidity_deviation_pct,
    h.max_vibration_g,
    GREATEST(h.vibration_g - h.max_vibration_g, 0) AS vibration_deviation_g,
    h.risk_score,
    h.health_status AS risk_classification,
    h.temperature_component,
    h.humidity_component,
    h.vibration_component,
    h.reasons,
    h.model_type
FROM "MART_CONTAINER_HEALTH" h;

CREATE OR REPLACE VIEW "MART_FINANCIAL_ARBITRAGE" AS
SELECT
    o.opportunity_id,
    o.container_id,
    c.product,
    c.origin,
    c.destination,
    o.market_price_event_id,
    o.sensor_event_id,
    mp.observed_at AS market_price_time,
    o.currency,
    o.quantity_kg,
    o.contract_price_per_kg,
    o.destination_price_per_kg,
    (o.destination_price_per_kg * o.quantity_kg)::NUMERIC(16, 2) AS potential_recovery_value,
    o.gross_market_spread,
    o.risk_score,
    o.expected_spoilage_loss,
    o.logistics_cost,
    o.net_opportunity,
    CASE WHEN o.net_opportunity > 0 THEN 'positive' ELSE 'non_positive' END AS opportunity_status,
    o.calculated_at
FROM arbitrage_opportunities o
JOIN containers c USING (container_id)
JOIN market_prices mp ON mp.event_id = o.market_price_event_id;

CREATE OR REPLACE VIEW "MART_FINANCIAL_ARBITRAGE_LATEST" AS
SELECT DISTINCT ON (container_id, product, destination, currency) *
FROM "MART_FINANCIAL_ARBITRAGE"
ORDER BY container_id, product, destination, currency, calculated_at DESC, opportunity_id;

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
    (SELECT COUNT(*)::BIGINT FROM "MART_FINANCIAL_ARBITRAGE_LATEST") AS priced_opportunities,
    COALESCE((SELECT SUM(net_opportunity) FROM "MART_FINANCIAL_ARBITRAGE_LATEST" WHERE net_opportunity > 0), 0)::NUMERIC(16, 2) AS positive_net_opportunity,
    NOW() AS refreshed_at
FROM "MART_LIVE_MONITORING";
