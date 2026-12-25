"""PostgreSQL loading utilities implementing idempotent Bronze, Silver, and Gold writes."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import psycopg2
from psycopg2.extensions import connection as PgConnection
from psycopg2.extras import Json, execute_values

from src.config import Settings, get_logger, get_settings

logger = get_logger(__name__)


def get_connection(settings: Settings | None = None) -> PgConnection:
    """Open a new psycopg2 connection to the SkyStream warehouse."""
    cfg = settings or get_settings()
    return psycopg2.connect(cfg.warehouse_dsn)


def upsert_raw_payloads(
    conn: PgConnection,
    table_name: str,
    records: list[dict[str, Any]],
) -> int:
    """Idempotently upsert raw API JSONB payloads keyed by (city, logical_date)."""
    if table_name not in {"raw.weather_raw", "raw.air_quality_raw"}:
        raise ValueError(f"Unsupported raw target table: {table_name}")
    if not records:
        return 0

    sql = f"""
        INSERT INTO {table_name} (
            city, country_code, latitude, longitude, logical_date, payload, ingested_at
        )
        VALUES %s
        ON CONFLICT (city, logical_date) DO UPDATE SET
            country_code = EXCLUDED.country_code,
            latitude     = EXCLUDED.latitude,
            longitude    = EXCLUDED.longitude,
            payload      = EXCLUDED.payload,
            ingested_at  = NOW()
    """
    values = [
        (
            r["city"],
            r["country_code"],
            r["latitude"],
            r["longitude"],
            r["logical_date"],
            Json(r["payload"]),
        )
        for r in records
    ]
    with conn.cursor() as cur:
        execute_values(cur, sql, values, template="(%s, %s, %s, %s, %s, %s, NOW())")
    conn.commit()
    logger.info("Upserted raw rows | table=%s | count=%d", table_name, len(values))
    return len(values)


def fetch_raw_payloads_for_date(
    conn: PgConnection,
    table_name: str,
    logical_date: str,
) -> list[dict[str, Any]]:
    """Read raw JSONB payloads from PostgreSQL for a given logical_date."""
    if table_name not in {"raw.weather_raw", "raw.air_quality_raw"}:
        raise ValueError(f"Unsupported raw source table: {table_name}")

    sql = f"""
        SELECT city, country_code, logical_date::TEXT, payload
        FROM {table_name}
        WHERE logical_date = %s
        ORDER BY city
    """
    with conn.cursor() as cur:
        cur.execute(sql, (logical_date,))
        rows = cur.fetchall()

    return [
        {
            "city": row[0],
            "country_code": row[1],
            "logical_date": row[2],
            "payload": row[3],
        }
        for row in rows
    ]


def upsert_staging_weather(conn: PgConnection, rows: list[dict[str, Any]]) -> int:
    """Idempotently upsert hourly weather rows keyed by (city, recorded_at)."""
    if not rows:
        return 0

    sql = """
        INSERT INTO staging.hourly_weather (
            city,
            country_code,
            recorded_at,
            observation_date,
            temperature_c,
            relative_humidity,
            precipitation_mm,
            wind_speed_kmh,
            logical_date,
            loaded_at
        )
        VALUES %s
        ON CONFLICT (city, recorded_at) DO UPDATE SET
            country_code      = EXCLUDED.country_code,
            observation_date  = EXCLUDED.observation_date,
            temperature_c     = EXCLUDED.temperature_c,
            relative_humidity = EXCLUDED.relative_humidity,
            precipitation_mm  = EXCLUDED.precipitation_mm,
            wind_speed_kmh    = EXCLUDED.wind_speed_kmh,
            logical_date      = EXCLUDED.logical_date,
            loaded_at         = NOW()
    """
    values = [
        (
            r["city"],
            r["country_code"],
            r["recorded_at"],
            r["observation_date"],
            r["temperature_c"],
            r["relative_humidity"],
            r["precipitation_mm"],
            r["wind_speed_kmh"],
            r["logical_date"],
        )
        for r in rows
    ]
    with conn.cursor() as cur:
        execute_values(
            cur,
            sql,
            values,
            template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())",
        )
    conn.commit()
    logger.info("Upserted staging.hourly_weather | count=%d", len(values))
    return len(values)


def upsert_staging_air_quality(conn: PgConnection, rows: list[dict[str, Any]]) -> int:
    """Idempotently upsert hourly air quality rows keyed by (city, recorded_at)."""
    if not rows:
        return 0

    sql = """
        INSERT INTO staging.hourly_air_quality (
            city,
            country_code,
            recorded_at,
            observation_date,
            pm2_5,
            pm10,
            european_aqi,
            aqi_category,
            logical_date,
            loaded_at
        )
        VALUES %s
        ON CONFLICT (city, recorded_at) DO UPDATE SET
            country_code     = EXCLUDED.country_code,
            observation_date = EXCLUDED.observation_date,
            pm2_5            = EXCLUDED.pm2_5,
            pm10             = EXCLUDED.pm10,
            european_aqi     = EXCLUDED.european_aqi,
            aqi_category     = EXCLUDED.aqi_category,
            logical_date     = EXCLUDED.logical_date,
            loaded_at        = NOW()
    """
    values = [
        (
            r["city"],
            r["country_code"],
            r["recorded_at"],
            r["observation_date"],
            r["pm2_5"],
            r["pm10"],
            r["european_aqi"],
            r["aqi_category"],
            r["logical_date"],
        )
        for r in rows
    ]
    with conn.cursor() as cur:
        execute_values(
            cur,
            sql,
            values,
            template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())",
        )
    conn.commit()
    logger.info("Upserted staging.hourly_air_quality | count=%d", len(values))
    return len(values)


def run_sql_file(conn: PgConnection, sql_path: Path) -> None:
    """Execute a SQL script file inside a single committed transaction."""
    sql_text = sql_path.read_text(encoding="utf-8")
    with conn.cursor() as cur:
        cur.execute(sql_text)
    conn.commit()
    logger.info("Executed SQL file | path=%s", sql_path)
