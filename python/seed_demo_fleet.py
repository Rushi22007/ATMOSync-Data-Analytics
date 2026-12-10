"""Create an idempotent demo fleet with illustrative routes and fresh readings."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg
from psycopg.rows import dict_row


ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(Path(__file__).resolve().parent))
from risk import assess_reading  # noqa: E402


ROUTES: dict[str, dict[str, Any]] = {
    "Truck_1": {"origin": "Rotterdam, Netherlands", "destination": "Mumbai, India", "start": (51.9244, 4.4777), "end": (19.0760, 72.8777)},
    "Truck_2": {"origin": "Hamburg, Germany", "destination": "Singapore", "start": (53.5511, 9.9937), "end": (1.3521, 103.8198)},
    "Truck_3": {"origin": "New York, USA", "destination": "Rotterdam, Netherlands", "start": (40.7128, -74.0060), "end": (51.9244, 4.4777)},
    "Truck_4": {"origin": "Los Angeles, USA", "destination": "Tokyo, Japan", "start": (34.0522, -118.2437), "end": (35.6762, 139.6503)},
    "Truck_5": {"origin": "Santos, Brazil", "destination": "Lisbon, Portugal", "start": (-23.9608, -46.3336), "end": (38.7223, -9.1393)},
    "Truck_6": {"origin": "Durban, South Africa", "destination": "Mombasa, Kenya", "start": (-29.8587, 31.0218), "end": (-4.0435, 39.6682)},
    "Truck_7": {"origin": "Jebel Ali, UAE", "destination": "Sydney, Australia", "start": (24.9857, 55.0273), "end": (-33.8688, 151.2093)},
    "Truck_8": {"origin": "Shanghai, China", "destination": "Vancouver, Canada", "start": (31.2304, 121.4737), "end": (49.2827, -123.1207)},
    "Truck_9": {"origin": "Sydney, Australia", "destination": "Buenos Aires, Argentina", "start": (-33.8688, 151.2093), "end": (-34.6037, -58.3816)},
    "Truck_10": {"origin": "Barcelona, Spain", "destination": "New York, USA", "start": (41.3874, 2.1686), "end": (40.7128, -74.0060)},
}


def container_id(asset_id: str) -> str:
    return "DEMO-" + re.sub(r"[^A-Z0-9-]+", "-", asset_id.upper()).strip("-")


def interpolate_route(start: tuple[float, float], end: tuple[float, float], fraction: float) -> tuple[float, float]:
    """Interpolate along a great-circle arc for readable illustrative GPS points."""
    import math

    lat1, lon1 = map(math.radians, start)
    lat2, lon2 = map(math.radians, end)
    omega = math.acos(max(-1.0, min(1.0, math.sin(lat1) * math.sin(lat2) + math.cos(lat1) * math.cos(lat2) * math.cos(lon2 - lon1))))
    if omega < 1e-10:
        return start
    scale_a = math.sin((1 - fraction) * omega) / math.sin(omega)
    scale_b = math.sin(fraction * omega) / math.sin(omega)
    x = scale_a * math.cos(lat1) * math.cos(lon1) + scale_b * math.cos(lat2) * math.cos(lon2)
    y = scale_a * math.cos(lat1) * math.sin(lon1) + scale_b * math.cos(lat2) * math.sin(lon2)
    z = scale_a * math.sin(lat1) + scale_b * math.sin(lat2)
    return math.degrees(math.atan2(z, math.sqrt(x * x + y * y))), math.degrees(math.atan2(y, x))


def read_latest_rows(path: Path) -> dict[str, dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.DictReader(stream))
    if len(rows) != 1000:
        raise ValueError(f"Expected 1,000 historical observations, found {len(rows)}")
    latest: dict[str, dict[str, str]] = {}
    for row in rows:
        asset_id = row["source_asset_id"]
        if asset_id not in ROUTES:
            raise ValueError(f"No illustrative route is configured for {asset_id!r}")
        previous = latest.get(asset_id)
        if previous is None or row["event_time"] > previous["event_time"]:
            latest[asset_id] = row
    if set(latest) != set(ROUTES):
        raise ValueError("Historical observations do not contain the ten configured source assets")
    return latest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "data/processed/kaggle_smart_logistics_1000.csv")
    args = parser.parse_args()
    latest = read_latest_rows(args.input)
    db_options = {
        "host": os.getenv("DATABASE_HOST", "backend-postgres"),
        "port": int(os.getenv("DATABASE_PORT", "5432")),
        "dbname": os.getenv("POSTGRES_DB", "atmosync"),
        "user": os.getenv("POSTGRES_USER", "atmosync_app"),
        "password": os.getenv("POSTGRES_PASSWORD", ""),
    }
    if not db_options["password"]:
        raise SystemExit("POSTGRES_PASSWORD is required to seed the demo fleet")

    now = datetime.now(timezone.utc)
    status_map = {"In Transit": "in_transit", "Delayed": "delayed", "Delivered": "delivered"}
    created_readings = 0
    with psycopg.connect(**db_options, row_factory=dict_row) as connection:
        with connection.transaction():
            for index, asset_id in enumerate(sorted(ROUTES, key=lambda value: int(value.split("_")[1]))):
                route = ROUTES[asset_id]
                row = latest[asset_id]
                status = status_map[row["shipment_status"]]
                progress = 100.0 if status == "delivered" else 18.0 + ((index * 11) % 65)
                latitude, longitude = interpolate_route(route["start"], route["end"], progress / 100.0)
                cid = container_id(asset_id)
                temperature = float(row["temperature_c"])
                humidity = float(row["humidity_pct"])
                digest = hashlib.sha256(asset_id.encode("utf-8")).digest()
                vibration = 0.18 + (digest[0] / 255.0) * 0.32
                reading_id = "DEMO-LIVE-" + cid
                connection.execute(
                    """INSERT INTO containers (
                           container_id, product, quantity_kg, origin, destination,
                           origin_latitude, origin_longitude, destination_latitude, destination_longitude,
                           currency, status, min_temp_c, max_temp_c, max_humidity_pct, max_vibration_g,
                           contract_price_per_kg, logistics_cost, route_progress_pct, updated_at
                       ) VALUES (
                           %(container_id)s, 'General Cargo (demo)', 1, %(origin)s, %(destination)s,
                           %(origin_latitude)s, %(origin_longitude)s, %(destination_latitude)s, %(destination_longitude)s,
                           'USD', %(status)s, 18, 26, 70, 0.8, 0, 0, %(route_progress_pct)s, NOW()
                       )
                       ON CONFLICT (container_id) DO UPDATE SET
                           product = EXCLUDED.product, quantity_kg = EXCLUDED.quantity_kg,
                           currency = EXCLUDED.currency, min_temp_c = EXCLUDED.min_temp_c,
                           max_temp_c = EXCLUDED.max_temp_c, max_humidity_pct = EXCLUDED.max_humidity_pct,
                           max_vibration_g = EXCLUDED.max_vibration_g,
                           origin = EXCLUDED.origin, destination = EXCLUDED.destination,
                           origin_latitude = EXCLUDED.origin_latitude, origin_longitude = EXCLUDED.origin_longitude,
                           destination_latitude = EXCLUDED.destination_latitude, destination_longitude = EXCLUDED.destination_longitude,
                           status = EXCLUDED.status, route_progress_pct = EXCLUDED.route_progress_pct,
                           updated_at = NOW()""",
                    {
                        "container_id": cid,
                        "origin": route["origin"],
                        "destination": route["destination"],
                        "origin_latitude": route["start"][0],
                        "origin_longitude": route["start"][1],
                        "destination_latitude": route["end"][0],
                        "destination_longitude": route["end"][1],
                        "status": status,
                        "route_progress_pct": progress,
                    },
                )
                container = connection.execute(
                    "SELECT * FROM containers WHERE container_id = %s", (cid,)
                ).fetchone()
                reading = {
                    "event_id": reading_id,
                    "container_id": cid,
                    "product": container["product"],
                    "timestamp": now,
                    "temperature": temperature,
                    "humidity": humidity,
                    "vibration": vibration,
                    "location": "Illustrative demo route; not device GPS",
                    "latitude": latitude,
                    "longitude": longitude,
                    "source": "simulation",
                }
                connection.execute(
                    """INSERT INTO sensor_readings (
                           event_id, container_id, product, event_time, temperature_c, humidity_pct,
                           vibration_g, location, latitude, longitude, source, received_at
                       ) VALUES (%(event_id)s, %(container_id)s, %(product)s, %(timestamp)s,
                                 %(temperature)s, %(humidity)s, %(vibration)s, %(location)s,
                                 %(latitude)s, %(longitude)s, %(source)s, NOW())
                       ON CONFLICT (event_id) DO UPDATE SET
                           event_time = EXCLUDED.event_time, temperature_c = EXCLUDED.temperature_c,
                           humidity_pct = EXCLUDED.humidity_pct, vibration_g = EXCLUDED.vibration_g,
                           location = EXCLUDED.location, latitude = EXCLUDED.latitude,
                           longitude = EXCLUDED.longitude, source = EXCLUDED.source, received_at = NOW()""",
                    reading,
                )
                assessment = assess_reading(reading, container)
                connection.execute(
                    """INSERT INTO risk_assessments (
                           event_id, container_id, risk_score, risk_status, temperature_component,
                           humidity_component, vibration_component, reasons, model_type, assessed_at
                       ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
                       ON CONFLICT (event_id) DO UPDATE SET
                           risk_score = EXCLUDED.risk_score, risk_status = EXCLUDED.risk_status,
                           temperature_component = EXCLUDED.temperature_component,
                           humidity_component = EXCLUDED.humidity_component,
                           vibration_component = EXCLUDED.vibration_component,
                           reasons = EXCLUDED.reasons, model_type = EXCLUDED.model_type,
                           assessed_at = NOW()""",
                    (
                        reading_id, cid, assessment["risk_score"], assessment["risk_status"],
                        assessment["temperature_component"], assessment["humidity_component"],
                        assessment["vibration_component"], assessment["reasons"], "demo_threshold_heuristic",
                    ),
                )
                if assessment["risk_status"] in {"warning", "critical"}:
                    alert_id = reading_id + ":risk"
                    connection.execute(
                        """INSERT INTO container_alerts (
                               alert_id, event_id, container_id, severity, risk_score, message, reasons, state
                           ) VALUES (%s, %s, %s, %s, %s, %s, %s, 'open')
                           ON CONFLICT (alert_id) DO UPDATE SET
                               severity = EXCLUDED.severity, risk_score = EXCLUDED.risk_score,
                               message = EXCLUDED.message, reasons = EXCLUDED.reasons,
                               state = 'open', resolved_at = NULL""",
                        (
                            alert_id, reading_id, cid, assessment["risk_status"], assessment["risk_score"],
                            "Demo sensor reading exceeds its configured example range.", assessment["reasons"],
                        ),
                    )
                else:
                    connection.execute(
                        """UPDATE container_alerts
                           SET state = 'resolved', resolved_at = COALESCE(resolved_at, NOW())
                           WHERE alert_id = %s AND state <> 'resolved'""",
                        (reading_id + ":risk",),
                    )
                created_readings += 1

    print(json.dumps({
        "demo_containers": len(ROUTES),
        "current_simulated_readings": created_readings,
        "routes": "illustrative city-to-city lanes; not carrier-provided routes",
        "sensor_values": "latest values from the historical dataset; vibration is simulated",
    }, indent=2))


if __name__ == "__main__":
    main()
