"""Environment-driven configuration, city registry, and structured logging."""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SQL_DIR = PROJECT_ROOT / "sql"


@dataclass(frozen=True)
class City:
    """Geographic definition for a monitored city."""

    name: str
    country_code: str
    latitude: float
    longitude: float


MONITORED_CITIES: tuple[City, ...] = (
    City(name="Pune", country_code="IN", latitude=18.5204, longitude=73.8567),
    City(name="Surat", country_code="IN", latitude=21.1702, longitude=72.8311),
    City(name="Mumbai", country_code="IN", latitude=19.0760, longitude=72.8777),
    City(name="Delhi", country_code="IN", latitude=28.6139, longitude=77.2090),
    City(name="Bengaluru", country_code="IN", latitude=12.9716, longitude=77.5946),
    City(name="London", country_code="GB", latitude=51.5072, longitude=-0.1276),
    City(name="Tokyo", country_code="JP", latitude=35.6762, longitude=139.6503),
    City(name="New York", country_code="US", latitude=40.7128, longitude=-74.0060),
)


@dataclass(frozen=True)
class Settings:
    """Runtime settings loaded exclusively from environment variables."""

    warehouse_host: str
    warehouse_port: int
    warehouse_user: str
    warehouse_password: str
    warehouse_db: str
    forecast_url: str
    air_quality_url: str
    timeout_seconds: int
    max_retries: int
    backoff_factor: float
    stage_dir: Path

    @property
    def warehouse_dsn(self) -> str:
        """Build a libpq connection DSN for PostgreSQL."""
        return (
            f"host={self.warehouse_host} "
            f"port={self.warehouse_port} "
            f"dbname={self.warehouse_db} "
            f"user={self.warehouse_user} "
            f"password={self.warehouse_password}"
        )


def get_settings() -> Settings:
    """Load and return Settings from environment variables."""
    return Settings(
        warehouse_host=os.getenv("WAREHOUSE_DB_HOST", "localhost"),
        warehouse_port=int(os.getenv("WAREHOUSE_DB_PORT", "5433")),
        warehouse_user=os.getenv("WAREHOUSE_DB_USER", ""),
        warehouse_password=os.getenv("WAREHOUSE_DB_PASSWORD", ""),
        warehouse_db=os.getenv("WAREHOUSE_DB_NAME", "skystream_dw"),
        forecast_url=os.getenv(
            "OPEN_METEO_FORECAST_URL",
            "https://api.open-meteo.com/v1/forecast",
        ),
        air_quality_url=os.getenv(
            "OPEN_METEO_AIR_QUALITY_URL",
            "https://air-quality-api.open-meteo.com/v1/air-quality",
        ),
        timeout_seconds=int(os.getenv("OPEN_METEO_TIMEOUT_SECONDS", "20")),
        max_retries=int(os.getenv("OPEN_METEO_MAX_RETRIES", "3")),
        backoff_factor=float(os.getenv("OPEN_METEO_BACKOFF_FACTOR", "1.5")),
        stage_dir=Path(os.getenv("SKYSTREAM_STAGE_DIR", str(PROJECT_ROOT / "tmp" / "skystream"))),
    )


def get_logger(name: str) -> logging.Logger:
    """Return a consistently formatted structured logger."""
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        formatter = logging.Formatter(
            fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%SZ",
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    logger.setLevel(os.getenv("LOG_LEVEL", "INFO").upper())
    return logger
