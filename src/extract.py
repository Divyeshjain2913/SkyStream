"""Open-Meteo REST API client with timeouts, retries, and exponential backoff."""

from __future__ import annotations

import json
import time
from datetime import date
from pathlib import Path
from typing import Any

import requests

from src.config import MONITORED_CITIES, City, Settings, get_logger, get_settings

logger = get_logger(__name__)

RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


class OpenMeteoClient:
    """HTTP client for Open-Meteo Forecast and Air Quality REST endpoints."""

    def __init__(
        self,
        settings: Settings | None = None,
        session: requests.Session | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.session = session or requests.Session()
        self.session.headers.setdefault("User-Agent", "SkyStream-DE-Pipeline/1.0")

    def _get_json(self, url: str, params: dict[str, Any]) -> dict[str, Any]:
        """Execute GET with exponential backoff retry on transient failures."""
        last_error: Exception | None = None
        attempts = max(1, self.settings.max_retries)

        for attempt in range(1, attempts + 1):
            try:
                response = self.session.get(
                    url,
                    params=params,
                    timeout=self.settings.timeout_seconds,
                )
                if response.status_code in RETRYABLE_STATUS_CODES:
                    raise requests.HTTPError(
                        f"Retryable HTTP {response.status_code} from {url}",
                        response=response,
                    )
                response.raise_for_status()
                data = response.json()
                if not isinstance(data, dict):
                    raise ValueError(f"Expected JSON object from {url}, got {type(data).__name__}")
                return data
            except (requests.RequestException, ValueError) as exc:
                last_error = exc
                if attempt == attempts:
                    logger.error(
                        "API request failed after %d attempts | url=%s | error=%s",
                        attempts,
                        url,
                        exc,
                    )
                    break
                sleep_seconds = self.settings.backoff_factor ** (attempt - 1)
                logger.warning(
                    "Transient API error (attempt %d/%d) | url=%s | retry_in=%.2fs | error=%s",
                    attempt,
                    attempts,
                    url,
                    sleep_seconds,
                    exc,
                )
                time.sleep(sleep_seconds)

        assert last_error is not None
        raise RuntimeError(f"Failed to fetch {url} after {attempts} attempts") from last_error

    def fetch_weather(self, city: City, target_date: str | date) -> dict[str, Any]:
        """Fetch hourly weather data for a city and date (YYYY-MM-DD)."""
        date_str = target_date.isoformat() if isinstance(target_date, date) else target_date
        params = {
            "latitude": city.latitude,
            "longitude": city.longitude,
            "hourly": "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m",
            "timezone": "UTC",
            "start_date": date_str,
            "end_date": date_str,
        }
        logger.info("Fetching weather | city=%s | date=%s", city.name, date_str)
        return self._get_json(self.settings.forecast_url, params=params)

    def fetch_air_quality(self, city: City, target_date: str | date) -> dict[str, Any]:
        """Fetch hourly air quality data for a city and date (YYYY-MM-DD)."""
        date_str = target_date.isoformat() if isinstance(target_date, date) else target_date
        params = {
            "latitude": city.latitude,
            "longitude": city.longitude,
            "hourly": "pm2_5,pm10,european_aqi",
            "timezone": "UTC",
            "start_date": date_str,
            "end_date": date_str,
        }
        logger.info("Fetching air quality | city=%s | date=%s", city.name, date_str)
        return self._get_json(self.settings.air_quality_url, params=params)


def extract_all_cities(
    logical_date: str,
    cities: tuple[City, ...] = MONITORED_CITIES,
    client: OpenMeteoClient | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Fetch both weather and air quality payloads for every configured city."""
    api_client = client or OpenMeteoClient()
    weather_records: list[dict[str, Any]] = []
    air_quality_records: list[dict[str, Any]] = []

    for city in cities:
        weather_payload = api_client.fetch_weather(city, logical_date)
        aqi_payload = api_client.fetch_air_quality(city, logical_date)

        base_meta = {
            "city": city.name,
            "country_code": city.country_code,
            "latitude": city.latitude,
            "longitude": city.longitude,
            "logical_date": logical_date,
        }
        weather_records.append({**base_meta, "payload": weather_payload})
        air_quality_records.append({**base_meta, "payload": aqi_payload})

    logger.info(
        "Extraction complete | logical_date=%s | weather_cities=%d | aqi_cities=%d",
        logical_date,
        len(weather_records),
        len(air_quality_records),
    )
    return {
        "weather": weather_records,
        "air_quality": air_quality_records,
    }


def write_staged_batch(
    logical_date: str,
    batch: dict[str, list[dict[str, Any]]],
    stage_dir: Path | None = None,
) -> Path:
    """Persist extracted payloads to disk so large JSON stays out of Airflow XCom."""
    target_dir = stage_dir or get_settings().stage_dir
    target_dir.mkdir(parents=True, exist_ok=True)
    output_path = target_dir / f"skystream_raw_{logical_date}.json"
    output_path.write_text(json.dumps(batch), encoding="utf-8")
    logger.info("Staged raw batch | path=%s | bytes=%d", output_path, output_path.stat().st_size)
    return output_path


def read_staged_batch(path: str | Path) -> dict[str, list[dict[str, Any]]]:
    """Load a previously staged raw batch JSON file from disk."""
    content = Path(path).read_text(encoding="utf-8")
    return json.loads(content)
