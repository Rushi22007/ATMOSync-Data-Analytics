"""Publish clearly labeled, illustrative sensor readings for local demo containers."""

from __future__ import annotations

import json
import logging
import math
import os
import time
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4


BASE_URL = os.getenv("ATMOSYNC_API_URL", "http://api:8000").rstrip("/")
API_KEY = os.getenv("ATMOSYNC_API_KEY", "")
INTERVAL_SECONDS = int(os.getenv("DEMO_SIMULATOR_INTERVAL_SECONDS", "600"))
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper())
logger = logging.getLogger("atmosync.demo-simulator")
BASELINES: dict[str, tuple[float, float, float]] = {}


def call_api(path: str, payload: dict | None = None) -> object:
    body = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {
        "Accept": "application/json",
        "Authorization": f"Bearer {API_KEY}",
    }
    if body is not None:
        headers.update({
            "Content-Type": "application/json",
        })
    request = Request(BASE_URL + path, data=body, headers=headers, method="POST" if body else "GET")
    with urlopen(request, timeout=15) as response:
        return json.loads(response.read().decode("utf-8"))


def bounded(value: float, lower: float, upper: float) -> float:
    return round(min(upper, max(lower, value)), 3)


def publish_cycle() -> int:
    containers = call_api("/api/v1/containers?limit=1000")
    if not isinstance(containers, list):
        raise RuntimeError("The container API returned an unexpected response")

    published = 0
    now = datetime.now(timezone.utc)
    cycle = int(now.timestamp() // INTERVAL_SECONDS)
    for container in containers:
        container_id = str(container.get("container_id", ""))
        if not container_id.startswith(("DEMO-", "SIM-")) or container.get("latest_reading_source") != "simulation":
            continue
        if container.get("current_latitude") is None or container.get("current_longitude") is None:
            continue

        if container_id not in BASELINES:
            BASELINES[container_id] = (
                float(container.get("temperature_c") or 22),
                float(container.get("humidity_pct") or 55),
                float(container.get("vibration_g") or 0.2),
            )
        temperature, humidity, vibration = BASELINES[container_id]
        phase = (sum(container_id.encode("utf-8")) % 31) / 5 + cycle / 3
        payload = {
            "event_id": f"DEMO-{container_id}-{cycle}-{uuid4().hex[:8]}",
            "container_id": container_id,
            "timestamp": now.isoformat(),
            "temperature": bounded(temperature + math.sin(phase) * 0.18, -80, 100),
            "humidity": bounded(humidity + math.sin(phase * 0.7) * 0.7, 0, 100),
            "vibration": bounded(vibration + math.sin(phase * 1.3) * 0.015, 0, 100),
            "location": "Illustrative demo route; simulated sensor position",
            "latitude": float(container["current_latitude"]),
            "longitude": float(container["current_longitude"]),
            "source": "simulation",
        }
        try:
            call_api("/api/v1/sensors/readings", payload)
            published += 1
        except (HTTPError, URLError, TimeoutError) as error:
            logger.exception("Could not publish the demo reading for %s: %s", container_id, error)
    return published


def main() -> None:
    if not API_KEY:
        raise SystemExit("Set ATMOSYNC_API_KEY to run the local demo simulator")
    if not 30 <= INTERVAL_SECONDS < 1800:
        raise SystemExit("DEMO_SIMULATOR_INTERVAL_SECONDS must be between 30 and 1,799 seconds")

    logger.info("Starting illustrative sensor updates every %s seconds", INTERVAL_SECONDS)
    while True:
        started = time.monotonic()
        try:
            count = publish_cycle()
            logger.info("Published %s illustrative container readings", count)
            if count == 0:
                logger.warning("No seeded demo containers with simulated GPS were found")
        except (HTTPError, URLError, TimeoutError, RuntimeError, ValueError) as error:
            logger.exception("Demo sensor update cycle failed: %s", error)
        time.sleep(max(5, INTERVAL_SECONDS - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
