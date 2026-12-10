"""Validate and standardize the public Kaggle Smart Logistics sample."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parent.parent
SOURCE = "ziya07/smart-logistics-supply-chain-dataset"
VERSION = "1"
KAGGLE_URL = f"https://www.kaggle.com/datasets/{SOURCE}"
EXPECTED_HEADERS = {
    "Timestamp", "Asset_ID", "Latitude", "Longitude", "Inventory_Level",
    "Shipment_Status", "Temperature", "Humidity", "Traffic_Status", "Waiting_Time",
    "User_Transaction_Amount", "User_Purchase_Frequency", "Logistics_Delay_Reason",
    "Asset_Utilization", "Demand_Forecast", "Logistics_Delay",
}
OUTPUT_FIELDS = [
    "sample_id", "source_asset_id", "event_time", "latitude", "longitude",
    "inventory_level", "shipment_status", "temperature_c", "humidity_pct",
    "traffic_status", "waiting_time_minutes", "transaction_amount_source_units",
    "user_purchase_frequency", "logistics_delay_reason", "asset_utilization_pct",
    "demand_forecast", "logistics_delay_flag",
]


def digest(path: Path) -> str:
    value = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            value.update(chunk)
    return value.hexdigest()


def number(row: dict[str, str], column: str, row_number: int) -> Decimal:
    try:
        value = Decimal(row[column].strip())
    except (InvalidOperation, AttributeError):
        raise ValueError(f"Source row {row_number}: {column} is not numeric") from None
    if not value.is_finite():
        raise ValueError(f"Source row {row_number}: {column} is not finite")
    return value


def bounded(value: Decimal, low: Decimal, high: Decimal, column: str, row_number: int) -> Decimal:
    if not low <= value <= high:
        raise ValueError(f"Source row {row_number}: {column}={value} is outside [{low}, {high}]")
    return value


def canonical(value: str, mapping: dict[str, str], column: str, row_number: int) -> str:
    result = mapping.get(value.strip().casefold())
    if result is None:
        raise ValueError(f"Source row {row_number}: unexpected {column} value {value!r}")
    return result


def clean_row(source: dict[str, str], row_number: int) -> dict[str, Any]:
    try:
        event_time = datetime.strptime(source["Timestamp"].strip(), "%Y-%m-%d %H:%M:%S")
    except ValueError:
        raise ValueError(f"Source row {row_number}: Timestamp is not YYYY-MM-DD HH:MM:SS") from None

    latitude = bounded(number(source, "Latitude", row_number), Decimal("-90"), Decimal("90"), "Latitude", row_number)
    longitude = bounded(number(source, "Longitude", row_number), Decimal("-180"), Decimal("180"), "Longitude", row_number)
    humidity = bounded(number(source, "Humidity", row_number), Decimal("0"), Decimal("100"), "Humidity", row_number)
    utilization = bounded(number(source, "Asset_Utilization", row_number), Decimal("0"), Decimal("100"), "Asset_Utilization", row_number)
    delay = number(source, "Logistics_Delay", row_number)
    if delay not in (Decimal("0"), Decimal("1")):
        raise ValueError(f"Source row {row_number}: Logistics_Delay must be 0 or 1")

    reason = source["Logistics_Delay_Reason"].strip()
    if reason.casefold() in {"none", "null", "n/a", ""}:
        reason = ""
    elif reason not in {"Weather", "Traffic", "Mechanical Failure"}:
        raise ValueError(f"Source row {row_number}: unexpected Logistics_Delay_Reason {reason!r}")

    integer_fields = {
        "inventory_level": "Inventory_Level",
        "waiting_time_minutes": "Waiting_Time",
        "user_purchase_frequency": "User_Purchase_Frequency",
        "demand_forecast": "Demand_Forecast",
    }
    integers: dict[str, int] = {}
    for output, column in integer_fields.items():
        value = number(source, column, row_number)
        if value < 0 or value != value.to_integral_value():
            raise ValueError(f"Source row {row_number}: {column} must be a non-negative integer")
        integers[output] = int(value)

    amount = number(source, "User_Transaction_Amount", row_number)
    if amount < 0:
        raise ValueError(f"Source row {row_number}: User_Transaction_Amount cannot be negative")
    temperature = bounded(number(source, "Temperature", row_number), Decimal("-80"), Decimal("100"), "Temperature", row_number)

    return {
        "sample_id": f"KGL-{row_number:06d}",
        "source_asset_id": source["Asset_ID"].strip(),
        "event_time": event_time.strftime("%Y-%m-%d %H:%M:%S"),
        "latitude": str(latitude),
        "longitude": str(longitude),
        **integers,
        "shipment_status": canonical(source["Shipment_Status"], {
            "delayed": "Delayed", "in transit": "In Transit", "delivered": "Delivered",
        }, "Shipment_Status", row_number),
        "temperature_c": str(temperature),
        "humidity_pct": str(humidity),
        "traffic_status": canonical(source["Traffic_Status"], {
            "clear": "Clear", "heavy": "Heavy", "detour": "Detour",
        }, "Traffic_Status", row_number),
        "transaction_amount_source_units": str(amount),
        "logistics_delay_reason": reason,
        "asset_utilization_pct": str(utilization),
        "logistics_delay_flag": int(delay),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "data/raw/smart_logistics_dataset.csv")
    parser.add_argument("--output", type=Path, default=ROOT / "data/processed/kaggle_smart_logistics_1000.csv")
    parser.add_argument("--manifest", type=Path, default=ROOT / "data/processed/kaggle_smart_logistics_manifest.json")
    parser.add_argument("--limit", type=int, default=1000)
    args = parser.parse_args()

    with args.input.open("r", encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        headers = set(reader.fieldnames or [])
        missing = EXPECTED_HEADERS - headers
        if missing:
            raise SystemExit(f"Source CSV is missing required columns: {', '.join(sorted(missing))}")
        raw_rows = list(reader)

    normalized_rows = []
    seen: set[tuple[tuple[str, str], ...]] = set()
    duplicates_removed = 0
    for source_index, source_row in enumerate(raw_rows, start=1):
        signature = tuple(sorted((key, (value or "").strip()) for key, value in source_row.items()))
        if signature in seen:
            duplicates_removed += 1
            continue
        seen.add(signature)
        normalized_rows.append(clean_row(source_row, source_index))
    if len(normalized_rows) != args.limit:
        raise SystemExit(
            f"Expected exactly {args.limit} unique rows after cleaning; found {len(normalized_rows)}. "
            "Choose a documented sampling rule before trimming or padding."
        )

    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=OUTPUT_FIELDS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(normalized_rows)

    timestamps = [datetime.strptime(row["event_time"], "%Y-%m-%d %H:%M:%S") for row in normalized_rows]
    statuses = Counter(row["shipment_status"] for row in normalized_rows)
    flags = Counter(row["logistics_delay_flag"] for row in normalized_rows)
    status_flag_disagreements = sum(
        (row["shipment_status"] == "Delayed") != bool(row["logistics_delay_flag"])
        for row in normalized_rows
    )
    reason_missing_with_delay_flag = sum(
        not row["logistics_delay_reason"] and row["logistics_delay_flag"] == 1
        for row in normalized_rows
    )
    manifest = {
        "dataset": SOURCE,
        "title": "Smart Logistics Supply Chain Dataset",
        "creator": "Ziya (Kaggle creator: ziya07)",
        "version": VERSION,
        "license": "CC0: Public Domain (Kaggle metadata)",
        "source_url": KAGGLE_URL,
        "accessed_utc": datetime.now(timezone.utc).isoformat(),
        "source_file": args.input.name,
        "source_sha256": digest(args.input),
        "clean_file": args.output.name,
        "clean_sha256": digest(args.output),
        "rows": len(normalized_rows),
        "columns": len(OUTPUT_FIELDS),
        "duplicate_source_rows_removed": duplicates_removed,
        "timestamp_range": {"min": min(timestamps).isoformat(sep=" "), "max": max(timestamps).isoformat(sep=" ")},
        "unique_assets": len({row["source_asset_id"] for row in normalized_rows}),
        "shipment_status_counts": dict(statuses),
        "delay_flag_counts": {"no_flag": flags[0], "flagged": flags[1]},
        "status_vs_delay_flag_disagreements": status_flag_disagreements,
        "flagged_rows_without_delay_reason": reason_missing_with_delay_flag,
        "missing_delay_reason_rows": sum(not row["logistics_delay_reason"] for row in normalized_rows),
        "transformations": [
            "Renamed fields to stable snake_case names and parsed timestamp/numeric types.",
            "Trimmed text and standardized the source status and traffic labels.",
            "Converted the literal source value 'None' in Logistics_Delay_Reason to an empty value; did not infer a reason.",
            "Retained the source shipment status and binary delay flag independently where they disagree.",
            "Kept all coordinates within valid latitude/longitude ranges; did not interpret them as routes or live locations.",
            "Retained transaction amounts without a currency label because the source does not specify currency.",
            "Added deterministic sample IDs from the original CSV row order.",
        ],
        "limitations": [
            "Source timestamps do not declare a timezone.",
            "The source has 10 asset IDs and 1,000 timestamped rows; one source row is an observation, not a distinct container.",
            "Temperature/humidity have no product-specific cold-chain limits; no spoilage probability is derived.",
            "No vibration, contract price, market price, origin, or destination fields are present.",
            "Coordinates vary across nearly the full globe for each asset and are not suitable for drawing actual truck routes.",
            "The dataset is a static 2024 sample and is not a live sensor stream.",
        ],
    }
    args.manifest.parent.mkdir(parents=True, exist_ok=True)
    args.manifest.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({
        "output": str(args.output),
        "manifest": str(args.manifest),
        "rows": manifest["rows"],
        "unique_assets": manifest["unique_assets"],
        "status_vs_delay_flag_disagreements": status_flag_disagreements,
        "clean_sha256": manifest["clean_sha256"],
    }, indent=2))


if __name__ == "__main__":
    main()
