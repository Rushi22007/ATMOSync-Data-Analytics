CREATE TABLE IF NOT EXISTS kaggle_smart_logistics_sample (
    dataset_source TEXT NOT NULL,
    dataset_version TEXT NOT NULL,
    sample_id TEXT NOT NULL,
    source_asset_id TEXT NOT NULL,
    event_time TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    latitude DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    inventory_level INTEGER NOT NULL CHECK (inventory_level >= 0),
    shipment_status TEXT NOT NULL CHECK (shipment_status IN ('Delayed', 'In Transit', 'Delivered')),
    temperature_c NUMERIC(8, 3) NOT NULL CHECK (temperature_c BETWEEN -80 AND 100),
    humidity_pct NUMERIC(8, 3) NOT NULL CHECK (humidity_pct BETWEEN 0 AND 100),
    traffic_status TEXT NOT NULL CHECK (traffic_status IN ('Clear', 'Heavy', 'Detour')),
    waiting_time_minutes INTEGER NOT NULL CHECK (waiting_time_minutes >= 0),
    transaction_amount_source_units NUMERIC(14, 2) NOT NULL CHECK (transaction_amount_source_units >= 0),
    user_purchase_frequency INTEGER NOT NULL CHECK (user_purchase_frequency >= 0),
    logistics_delay_reason TEXT CHECK (
        logistics_delay_reason IS NULL OR logistics_delay_reason IN ('Weather', 'Traffic', 'Mechanical Failure')
    ),
    asset_utilization_pct NUMERIC(6, 2) NOT NULL CHECK (asset_utilization_pct BETWEEN 0 AND 100),
    demand_forecast INTEGER NOT NULL CHECK (demand_forecast >= 0),
    logistics_delay_flag SMALLINT NOT NULL CHECK (logistics_delay_flag IN (0, 1)),
    imported_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (dataset_source, sample_id)
);

CREATE INDEX IF NOT EXISTS ix_kaggle_logistics_event_time
    ON kaggle_smart_logistics_sample (event_time);
CREATE INDEX IF NOT EXISTS ix_kaggle_logistics_asset_time
    ON kaggle_smart_logistics_sample (source_asset_id, event_time DESC);
CREATE INDEX IF NOT EXISTS ix_kaggle_logistics_delay
    ON kaggle_smart_logistics_sample (logistics_delay_flag, traffic_status);

CREATE OR REPLACE VIEW "MART_KAGGLE_LOGISTICS" AS
SELECT
    sample_id,
    dataset_source,
    dataset_version,
    source_asset_id,
    event_time,
    latitude,
    longitude,
    inventory_level,
    shipment_status,
    temperature_c,
    humidity_pct,
    traffic_status,
    waiting_time_minutes,
    transaction_amount_source_units,
    CASE WHEN logistics_delay_flag = 1
         THEN transaction_amount_source_units ELSE 0 END AS delayed_transaction_amount_source_units,
    user_purchase_frequency,
    logistics_delay_reason,
    COALESCE(logistics_delay_reason, 'Unspecified') AS delay_reason_label,
    asset_utilization_pct,
    demand_forecast,
    logistics_delay_flag,
    CASE WHEN logistics_delay_flag = 1 THEN 'Delay flagged' ELSE 'No delay flag' END AS delay_status,
    logistics_delay_flag * 100.0 AS delay_indicator_pct
FROM kaggle_smart_logistics_sample
WHERE dataset_source = 'ziya07/smart-logistics-supply-chain-dataset';
