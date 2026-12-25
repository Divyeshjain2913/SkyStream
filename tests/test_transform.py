"""Unit tests for JSON-to-staging transformation logic."""

from __future__ import annotations

from datetime import UTC
from typing import Any

import pytest

from src.transform import (
    classify_aqi_pm25,
    transform_air_quality_payload,
    transform_weather_payload,
)


@pytest.mark.parametrize(
    ("pm25", "expected"),
    [
        (0.0, "Good"),
        (12.0, "Good"),
        (25.4, "Moderate"),
        (45.0, "Unhealthy for Sensitive Groups"),
        (120.5, "Unhealthy"),
        (200.0, "Very Unhealthy"),
        (310.0, "Hazardous"),
    ],
)
def test_classify_aqi_pm25(pm25: float, expected: str) -> None:
    assert classify_aqi_pm25(pm25) == expected


def test_transform_weather_payload_flattens_and_types(
    sample_weather_payload: dict[str, Any],
) -> None:
    rows = transform_weather_payload(
        city="Pune",
        country_code="IN",
        logical_date="2025-05-01",
        payload=sample_weather_payload,
    )
    assert len(rows) == 4
    first = rows[0]
    assert first["city"] == "Pune"
    assert first["recorded_at"].tzinfo == UTC
    assert first["observation_date"] == "2025-05-01"
    assert first["temperature_c"] == 24.2
    assert first["relative_humidity"] == 68.0
    assert first["precipitation_mm"] == 0.0
    assert first["wind_speed_kmh"] == 8.4


def test_transform_weather_deduplicates_and_skips_null_required() -> None:
    payload = {
        "hourly": {
            "time": ["2025-05-01T00:00", "2025-05-01T00:00", "2025-05-01T01:00"],
            "temperature_2m": [20.0, 21.5, None],
            "relative_humidity_2m": [50, 55, 60],
            "precipitation": [0.0, 1.2, 0.0],
            "wind_speed_10m": [5.0, 6.0, 4.0],
        }
    }
    rows = transform_weather_payload("London", "GB", "2025-05-01", payload)
    assert len(rows) == 1
    assert rows[0]["temperature_c"] == 21.5
    assert rows[0]["precipitation_mm"] == 1.2


def test_transform_air_quality_payload(sample_aqi_payload: dict[str, Any]) -> None:
    rows = transform_air_quality_payload(
        city="Pune",
        country_code="IN",
        logical_date="2025-05-01",
        payload=sample_aqi_payload,
    )
    assert len(rows) == 4
    assert rows[0]["aqi_category"] == "Good"
    assert rows[1]["aqi_category"] == "Moderate"
    assert rows[2]["aqi_category"] == "Unhealthy for Sensitive Groups"
    assert rows[3]["aqi_category"] == "Unhealthy"


def test_transform_raises_on_missing_hourly_key() -> None:
    with pytest.raises(ValueError, match="missing 'hourly'"):
        transform_weather_payload("Pune", "IN", "2025-05-01", {})
    with pytest.raises(ValueError, match="missing 'hourly'"):
        transform_air_quality_payload("Pune", "IN", "2025-05-01", {})
