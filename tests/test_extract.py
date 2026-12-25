"""Unit tests for the Open-Meteo API client and batch staging helpers."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import requests

from src.config import City, Settings
from src.extract import (
    OpenMeteoClient,
    extract_all_cities,
    read_staged_batch,
    write_staged_batch,
)


def _mock_response(status_code: int, payload: dict[str, Any]) -> MagicMock:
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = payload
    resp.raise_for_status.return_value = None
    if status_code >= 400:
        resp.raise_for_status.side_effect = requests.HTTPError(f"HTTP {status_code}")
    return resp


def test_fetch_weather_succeeds_with_fixture(
    test_settings: Settings,
    sample_city: City,
    sample_weather_payload: dict[str, Any],
) -> None:
    session = MagicMock()
    session.get.return_value = _mock_response(200, sample_weather_payload)

    client = OpenMeteoClient(settings=test_settings, session=session)
    data = client.fetch_weather(sample_city, "2025-05-01")

    assert data["hourly"]["temperature_2m"] == [24.2, 23.8, 25.1, 27.6]
    assert session.get.call_count == 1
    _, kwargs = session.get.call_args
    assert kwargs["params"]["latitude"] == sample_city.latitude
    assert kwargs["params"]["start_date"] == "2025-05-01"
    assert kwargs["timeout"] == test_settings.timeout_seconds


@patch("src.extract.time.sleep", return_value=None)
def test_retries_on_transient_503_then_succeeds(
    mock_sleep: MagicMock,
    test_settings: Settings,
    sample_city: City,
    sample_aqi_payload: dict[str, Any],
) -> None:
    session = MagicMock()
    session.get.side_effect = [
        _mock_response(503, {}),
        _mock_response(429, {}),
        _mock_response(200, sample_aqi_payload),
    ]

    client = OpenMeteoClient(settings=test_settings, session=session)
    data = client.fetch_air_quality(sample_city, "2025-05-01")

    assert data["hourly"]["pm2_5"] == [11.4, 18.7, 42.3, 68.9]
    assert session.get.call_count == 3
    assert mock_sleep.call_count == 2


@patch("src.extract.time.sleep", return_value=None)
def test_raises_after_exhausting_retries(
    mock_sleep: MagicMock,
    test_settings: Settings,
    sample_city: City,
) -> None:
    session = MagicMock()
    session.get.side_effect = requests.ConnectionError("network unreachable")

    client = OpenMeteoClient(settings=test_settings, session=session)
    with pytest.raises(RuntimeError, match="Failed to fetch"):
        client.fetch_weather(sample_city, "2025-05-01")

    assert session.get.call_count == test_settings.max_retries
    assert mock_sleep.call_count == test_settings.max_retries - 1


def test_extract_all_cities_and_stage_roundtrip(
    tmp_path: Path,
    sample_city: City,
    sample_weather_payload: dict[str, Any],
    sample_aqi_payload: dict[str, Any],
) -> None:
    fake_client = MagicMock()
    fake_client.fetch_weather.return_value = sample_weather_payload
    fake_client.fetch_air_quality.return_value = sample_aqi_payload

    batch = extract_all_cities(
        logical_date="2025-05-01",
        cities=(sample_city,),
        client=fake_client,
    )
    assert len(batch["weather"]) == 1
    assert len(batch["air_quality"]) == 1

    staged_file = write_staged_batch("2025-05-01", batch, stage_dir=tmp_path)
    assert staged_file.exists()

    reloaded = read_staged_batch(staged_file)
    assert reloaded["weather"][0]["city"] == "Pune"
    assert reloaded["air_quality"][0]["payload"]["hourly"]["pm10"][0] == 22.1
