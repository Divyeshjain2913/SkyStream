"""Pure transformation functions converting Open-Meteo JSON to typed staging rows."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from src.config import get_logger

logger = get_logger(__name__)


def parse_utc_timestamp(raw_ts: str) -> datetime:
    """Parse an Open-Meteo ISO-8601 hourly timestamp string as UTC datetime."""
    dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def classify_aqi_pm25(pm2_5: float) -> str:
    """Classify hourly PM2.5 (µg/m³) into a standard US EPA AQI category label."""
    if pm2_5 <= 12.0:
        return "Good"
    if pm2_5 <= 35.4:
        return "Moderate"
    if pm2_5 <= 55.4:
        return "Unhealthy for Sensitive Groups"
    if pm2_5 <= 150.4:
        return "Unhealthy"
    if pm2_5 <= 250.4:
        return "Very Unhealthy"
    return "Hazardous"


def _safe_float(value: Any) -> float | None:
    """Convert numeric-like input to rounded float, returning None for nulls."""
    if value is None:
        return None
    return round(float(value), 2)


def transform_weather_payload(
    city: str,
    country_code: str,
    logical_date: str,
    payload: dict[str, Any],
) -> list[dict[str, Any]]:
    """Flatten and deduplicate an Open-Meteo Forecast JSON payload into staging rows."""
    hourly = payload.get("hourly")
    if not isinstance(hourly, dict):
        raise ValueError(f"Weather payload for {city} ({logical_date}) missing 'hourly' object")

    times = hourly.get("time") or []
    temperatures = hourly.get("temperature_2m") or []
    humidities = hourly.get("relative_humidity_2m") or []
    precipitations = hourly.get("precipitation") or []
    wind_speeds = hourly.get("wind_speed_10m") or []

    deduped: dict[tuple[str, datetime], dict[str, Any]] = {}
    for idx, ts in enumerate(times):
        temp = _safe_float(temperatures[idx] if idx < len(temperatures) else None)
        humidity = _safe_float(humidities[idx] if idx < len(humidities) else None)
        if temp is None or humidity is None:
            logger.debug(
                "Skipping incomplete weather row | city=%s | time=%s",
                city,
                ts,
            )
            continue

        precip = _safe_float(precipitations[idx] if idx < len(precipitations) else 0.0)
        wind = _safe_float(wind_speeds[idx] if idx < len(wind_speeds) else None)
        recorded_at = parse_utc_timestamp(ts)

        deduped[(city, recorded_at)] = {
            "city": city,
            "country_code": country_code,
            "recorded_at": recorded_at,
            "observation_date": recorded_at.date().isoformat(),
            "temperature_c": temp,
            "relative_humidity": humidity,
            "precipitation_mm": precip if precip is not None else 0.0,
            "wind_speed_kmh": wind,
            "logical_date": logical_date,
        }

    return list(deduped.values())


def transform_air_quality_payload(
    city: str,
    country_code: str,
    logical_date: str,
    payload: dict[str, Any],
) -> list[dict[str, Any]]:
    """Flatten and deduplicate an Open-Meteo Air Quality JSON payload into staging rows."""
    hourly = payload.get("hourly")
    if not isinstance(hourly, dict):
        raise ValueError(f"Air quality payload for {city} ({logical_date}) missing 'hourly' object")

    times = hourly.get("time") or []
    pm25_list = hourly.get("pm2_5") or []
    pm10_list = hourly.get("pm10") or []
    eu_aqi_list = hourly.get("european_aqi") or []

    deduped: dict[tuple[str, datetime], dict[str, Any]] = {}
    for idx, ts in enumerate(times):
        pm2_5 = _safe_float(pm25_list[idx] if idx < len(pm25_list) else None)
        if pm2_5 is None:
            logger.debug(
                "Skipping incomplete air quality row | city=%s | time=%s",
                city,
                ts,
            )
            continue

        pm10 = _safe_float(pm10_list[idx] if idx < len(pm10_list) else None)
        eu_aqi = _safe_float(eu_aqi_list[idx] if idx < len(eu_aqi_list) else None)
        recorded_at = parse_utc_timestamp(ts)

        deduped[(city, recorded_at)] = {
            "city": city,
            "country_code": country_code,
            "recorded_at": recorded_at,
            "observation_date": recorded_at.date().isoformat(),
            "pm2_5": pm2_5,
            "pm10": pm10,
            "european_aqi": eu_aqi,
            "aqi_category": classify_aqi_pm25(pm2_5),
            "logical_date": logical_date,
        }

    return list(deduped.values())
