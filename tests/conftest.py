"""Shared pytest fixtures for SkyStream tests."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from src.config import City, Settings

FIXTURES_DIR = Path(__file__).parent / "fixtures"


@pytest.fixture
def sample_weather_payload() -> dict[str, Any]:
    """Return realistic sample Open-Meteo Forecast API JSON response."""
    return json.loads((FIXTURES_DIR / "weather_pune.json").read_text(encoding="utf-8"))


@pytest.fixture
def sample_aqi_payload() -> dict[str, Any]:
    """Return realistic sample Open-Meteo Air Quality API JSON response."""
    return json.loads((FIXTURES_DIR / "air_quality_pune.json").read_text(encoding="utf-8"))


@pytest.fixture
def sample_city() -> City:
    """Return a single test city."""
    return City(name="Pune", country_code="IN", latitude=18.5204, longitude=73.8567)


@pytest.fixture
def test_settings(tmp_path: Path) -> Settings:
    """Return isolated settings using a temporary staging directory."""
    return Settings(
        warehouse_host="localhost",
        warehouse_port=5433,
        warehouse_user="test_user",
        warehouse_password="test_password",
        warehouse_db="test_db",
        forecast_url="https://api.open-meteo.com/v1/forecast",
        air_quality_url="https://air-quality-api.open-meteo.com/v1/air-quality",
        timeout_seconds=5,
        max_retries=3,
        backoff_factor=1.0,
        stage_dir=tmp_path / "stage",
    )
