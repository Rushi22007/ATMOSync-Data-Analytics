from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from uuid import uuid4


BASE_URL = os.getenv("ATMOSYNC_API_URL", "http://localhost:8000").rstrip("/")
API_KEY = os.getenv("ATMOSYNC_API_KEY", "")
if not API_KEY:
    raise SystemExit("Set ATMOSYNC_API_KEY before running the explicit demo simulator.")


def post(path: str, payload: dict) -> tuple[int, dict]:
    request = urllib.request.Request(
        BASE_URL + path,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json", "Authorization": "Bearer " + API_KEY},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return response.status, json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as error:
        body = error.read().decode("utf-8", errors="replace")
        if error.code == 409 and path == "/api/v1/containers":
            return error.code, {"detail": "demo container already registered"}
        raise SystemExit(f"API returned {error.code}: {body}") from error
    except urllib.error.URLError as error:
        raise SystemExit(f"Cannot reach AtmoSync API at {BASE_URL}: {error.reason}") from error


container_id = "SIM-CONT-001"
post("/api/v1/containers", {
    "container_id": container_id,
    "product": "Avocado",
    "quantity_kg": 1000,
    "origin": "Rotterdam, Netherlands",
    "destination": "Mumbai, India",
    "origin_latitude": 51.9244,
    "origin_longitude": 4.4777,
    "destination_latitude": 19.0760,
    "destination_longitude": 72.8777,
    "currency": "USD",
    "min_temp_c": 4,
    "max_temp_c": 8,
    "max_humidity_pct": 90,
    "max_vibration_g": 0.8,
    "contract_price_per_kg": 1.5,
    "logistics_cost": 100,
})

now = datetime.now(timezone.utc)
post("/api/v1/market-prices", {
    "event_id": "SIM-MARKET-" + uuid4().hex,
    "product": "Avocado",
    "location": "Demo destination",
    "price_per_kg": 2.1,
    "currency": "USD",
    "observed_at": now.isoformat(),
    "source": "simulation",
})

samples = [
    (5.8, 85.2, 0.34, 49.0, 14.0),
    (10.5, 93.0, 0.55, 38.0, 31.0),
    (15.0, 98.0, 1.2, 27.0, 54.0),
]
for index, (temperature, humidity, vibration, latitude, longitude) in enumerate(samples):
    status_code, result = post("/api/v1/sensors/readings", {
        "event_id": "SIM-" + uuid4().hex,
        "container_id": container_id,
        "product": "Avocado",
        "timestamp": (now + timedelta(seconds=index)).isoformat(),
        "temperature": temperature,
        "humidity": humidity,
        "vibration": vibration,
        "location": "Live simulated GPS",
        "latitude": latitude,
        "longitude": longitude,
        "source": "simulation",
    })
    print(f"Reading {index + 1}: HTTP {status_code} · {result.get('status', 'queued')}")
    time.sleep(0.3)

print("Demo events were submitted. Check /api/v1/risk/containers, /api/v1/alerts, and /api/v1/finance/opportunities.")
