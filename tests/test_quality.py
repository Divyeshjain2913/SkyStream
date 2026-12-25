"""Unit tests for SkyStream data quality validation rules."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from src.quality import validate_air_quality_records, validate_weather_records


def _valid_weather_row(city: str = "Pune", hour: int = 0) -> dict[str, Any]:
    return {
        "city": city,
        "country_code": "IN",
        "recorded_at": datetime(2025, 5, 1, hour, 0, tzinfo=UTC),
        "observation_date": "2025-05-01",
        "temperature_c": 26.5,
        "relative_humidity": 62.0,
        "precipitation_mm": 0.0,
        "wind_speed_kmh": 10.2,
        "logical_date": "2025-05-01",
    }


def _valid_aqi_row(city: str = "Pune", hour: int = 0) -> dict[str, Any]:
    return {
        "city": city,
        "country_code": "IN",
        "recorded_at": datetime(2025, 5, 1, hour, 0, tzinfo=UTC),
        "observation_date": "2025-05-01",
        "pm2_5": 19.4,
        "pm10": 38.2,
        "european_aqi": 42.0,
        "aqi_category": "Moderate",
        "logical_date": "2025-05-01",
    }


def test_weather_validation_passes_for_clean_rows() -> None:
    rows = [_valid_weather_row("Pune", 0), _valid_weather_row("Mumbai", 0)]
    assert validate_weather_records(rows, expected_cities=("Pune", "Mumbai")) == []


def test_weather_validation_flags_missing_city_and_duplicates() -> None:
    rows = [_valid_weather_row("Pune", 0), _valid_weather_row("Pune", 0)]
    errors = validate_weather_records(rows, expected_cities=("Pune", "Delhi"))
    assert any("duplicate" in e.lower() for e in errors)
    assert any("Delhi" in e for e in errors)


def test_weather_validation_flags_out_of_range_and_nulls() -> None:
    bad_temp = {**_valid_weather_row("Pune", 0), "temperature_c": 75.0}
    bad_hum = {**_valid_weather_row("Pune", 1), "relative_humidity": 120.0}
    null_city = {**_valid_weather_row("Pune", 2), "temperature_c": None}

    errors = validate_weather_records([bad_temp, bad_hum, null_city])
    assert any("temperature_c=75.0" in e for e in errors)
    assert any("relative_humidity=120.0" in e for e in errors)
    assert any("NULL in required field 'temperature_c'" in e for e in errors)


def test_air_quality_validation_passes_for_clean_rows() -> None:
    rows = [_valid_aqi_row("Pune", 0), _valid_aqi_row("Surat", 0)]
    assert validate_air_quality_records(rows, expected_cities=("Pune", "Surat")) == []


def test_air_quality_validation_flags_negative_pm25_and_empty() -> None:
    assert validate_air_quality_records([]) == ["staging.hourly_air_quality contains 0 rows"]

    bad_pm25 = {**_valid_aqi_row("Delhi", 0), "pm2_5": -5.0}
    errors = validate_air_quality_records([bad_pm25], expected_cities=("Delhi",))
    assert any("pm2_5=-5.0" in e for e in errors)
