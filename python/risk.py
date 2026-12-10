from __future__ import annotations

from typing import Any


def _excess_score(excess: float, scale: float) -> float:
    if excess <= 0:
        return 0.0
    return min(100.0, 20.0 + 80.0 * excess / max(scale, 1.0))


def assess_reading(reading: dict[str, Any], container: dict[str, Any]) -> dict[str, Any]:
    """Explainable threshold score; not a trained spoilage model."""
    temp = float(reading.get("temperature", reading.get("temperature_c")))
    humidity = float(reading.get("humidity", reading.get("humidity_pct")))
    vibration = float(reading.get("vibration", reading.get("vibration_g")))
    min_temp = float(container["min_temp_c"])
    max_temp = float(container["max_temp_c"])
    max_humidity = float(container["max_humidity_pct"])
    max_vibration = float(container["max_vibration_g"])

    temperature_excess = max(min_temp - temp, temp - max_temp, 0.0)
    temp_score = _excess_score(temperature_excess, max_temp - min_temp)
    humidity_score = _excess_score(humidity - max_humidity, max_humidity)
    vibration_score = _excess_score(vibration - max_vibration, max_vibration)
    score = round(0.65 * temp_score + 0.20 * humidity_score + 0.15 * vibration_score, 2)
    band = "critical" if score >= 70 else "warning" if score >= 35 else "healthy"
    reasons = []
    if temperature_excess > 0:
        reasons.append("temperature_outside_configured_band")
    if humidity > max_humidity:
        reasons.append("humidity_above_configured_limit")
    if vibration > max_vibration:
        reasons.append("vibration_above_configured_limit")

    return {
        "risk_score": score,
        "risk_status": band,
        "model_type": "configured_threshold_heuristic",
        "temperature_component": round(temp_score, 2),
        "humidity_component": round(humidity_score, 2),
        "vibration_component": round(vibration_score, 2),
        "reasons": reasons,
    }
