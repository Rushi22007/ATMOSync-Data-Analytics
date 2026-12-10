"""Idempotently load the curated 1,000-row Kaggle sample into PostgreSQL."""

from __future__ import annotations

import argparse
import csv
import os
from pathlib import Path
from typing import Any

import psycopg
from psycopg.rows import dict_row


SOURCE = "ziya07/smart-logistics-supply-chain-dataset"
VERSION = "1"
ROOT = Path(__file__).resolve().parent.parent
FIELDS = [
    "sample_id", "source_asset_id", "event_time", "latitude", "longitude",
    "inventory_level", "shipment_status", "temperature_c", "humidity_pct",
    "traffic_status", "waiting_time_minutes", "transaction_amount_source_units",
    "user_purchase_frequency", "logistics_delay_reason", "asset_utilization_pct",
    "demand_forecast", "logistics_delay_flag",
]


def load_rows(path: Path) -> list[dict[str, Any]]:
    with path.open("r", encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.DictReader(stream))
    if len(rows) != 1000:
        raise ValueError(f"Expected exactly 1,000 curated records, found {len(rows)}")
    if any(set(row) != set(FIELDS) for row in rows):
        raise ValueError("Curated CSV schema does not match the loader contract")
    ids = [row["sample_id"] for row in rows]
    if len(set(ids)) != len(ids):
        raise ValueError("Curated CSV contains duplicate sample_id values")
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "data/processed/kaggle_smart_logistics_1000.csv")
    args = parser.parse_args()
    rows = load_rows(args.input)
    db_options = {
        "host": os.getenv("DATABASE_HOST", "backend-postgres"),
        "port": int(os.getenv("DATABASE_PORT", "5432")),
        "dbname": os.getenv("POSTGRES_DB", "atmosync"),
        "user": os.getenv("POSTGRES_USER", "atmosync_app"),
        "password": os.getenv("POSTGRES_PASSWORD", ""),
    }
    if not db_options["password"]:
        raise SystemExit("POSTGRES_PASSWORD is required to load the curated dataset")

    insert_sql = """
        INSERT INTO kaggle_smart_logistics_sample (
            dataset_source, dataset_version, sample_id, source_asset_id, event_time,
            latitude, longitude, inventory_level, shipment_status, temperature_c,
            humidity_pct, traffic_status, waiting_time_minutes,
            transaction_amount_source_units, user_purchase_frequency,
            logistics_delay_reason, asset_utilization_pct, demand_forecast,
            logistics_delay_flag
        ) VALUES (
            %(dataset_source)s, %(dataset_version)s, %(sample_id)s, %(source_asset_id)s,
            %(event_time)s, %(latitude)s, %(longitude)s, %(inventory_level)s,
            %(shipment_status)s, %(temperature_c)s, %(humidity_pct)s, %(traffic_status)s,
            %(waiting_time_minutes)s, %(transaction_amount_source_units)s,
            %(user_purchase_frequency)s, NULLIF(%(logistics_delay_reason)s, ''),
            %(asset_utilization_pct)s, %(demand_forecast)s, %(logistics_delay_flag)s
        )
        ON CONFLICT (dataset_source, sample_id) DO UPDATE SET
            dataset_version = EXCLUDED.dataset_version,
            source_asset_id = EXCLUDED.source_asset_id,
            event_time = EXCLUDED.event_time,
            latitude = EXCLUDED.latitude,
            longitude = EXCLUDED.longitude,
            inventory_level = EXCLUDED.inventory_level,
            shipment_status = EXCLUDED.shipment_status,
            temperature_c = EXCLUDED.temperature_c,
            humidity_pct = EXCLUDED.humidity_pct,
            traffic_status = EXCLUDED.traffic_status,
            waiting_time_minutes = EXCLUDED.waiting_time_minutes,
            transaction_amount_source_units = EXCLUDED.transaction_amount_source_units,
            user_purchase_frequency = EXCLUDED.user_purchase_frequency,
            logistics_delay_reason = EXCLUDED.logistics_delay_reason,
            asset_utilization_pct = EXCLUDED.asset_utilization_pct,
            demand_forecast = EXCLUDED.demand_forecast,
            logistics_delay_flag = EXCLUDED.logistics_delay_flag,
            imported_at = NOW()
    """
    payload = [{**row, "dataset_source": SOURCE, "dataset_version": VERSION} for row in rows]
    ids = [row["sample_id"] for row in rows]

    with psycopg.connect(**db_options, row_factory=dict_row) as connection:
        with connection.transaction():
            with connection.cursor() as cursor:
                cursor.executemany(insert_sql, payload)
            connection.execute(
                """DELETE FROM kaggle_smart_logistics_sample
                   WHERE dataset_source = %s AND NOT (sample_id = ANY(%s))""",
                (SOURCE, ids),
            )
            quality = connection.execute(
                '''SELECT COUNT(*) AS row_count,
                          COUNT(DISTINCT sample_id) AS unique_rows,
                          COUNT(DISTINCT source_asset_id) AS unique_assets,
                          COUNT(*) FILTER (WHERE logistics_delay_reason IS NULL) AS missing_reasons,
                          SUM(logistics_delay_flag)::BIGINT AS delay_flagged_rows,
                          SUM(transaction_amount_source_units)::NUMERIC(16,2) AS transaction_amount_total
                   FROM public."MART_KAGGLE_LOGISTICS"'''
            ).fetchone()
            if quality["row_count"] != 1000 or quality["unique_rows"] != 1000:
                raise RuntimeError(f"Post-load count check failed: {dict(quality)}")

    print({
        "source": SOURCE,
        "loaded_rows": quality["row_count"],
        "unique_rows": quality["unique_rows"],
        "unique_assets": quality["unique_assets"],
        "missing_delay_reasons": quality["missing_reasons"],
        "delay_flagged_rows": quality["delay_flagged_rows"],
        "transaction_amount_source_units": str(quality["transaction_amount_total"]),
    })


if __name__ == "__main__":
    main()
