"""Data quality gates for both in-memory staging batches and PostgreSQL tables."""

from __future__ import annotations

from collections import Counter
from typing import Any

from psycopg2.extensions import connection as PgConnection

from src.config import MONITORED_CITIES, get_logger

logger = get_logger(__name__)

TEMP_MIN_C = -60.0
TEMP_MAX_C = 60.0
HUMIDITY_MIN_PCT = 0.0
HUMIDITY_MAX_PCT = 100.0


class DataQualityError(ValueError):
    """Raised when one or more data quality checks fail."""


def validate_weather_records(
    rows: list[dict[str, Any]],
    expected_cities: tuple[str, ...] | None = None,
) -> list[str]:
    """Validate weather staging rows and return a list of failure messages."""
    errors: list[str] = []
    if not rows:
        return ["staging.hourly_weather contains 0 rows"]

    city_counts: Counter[str] = Counter()
    keys_seen: Counter[tuple[str, Any]] = Counter()

    required_fields = (
        "city",
        "country_code",
        "recorded_at",
        "observation_date",
        "temperature_c",
        "relative_humidity",
        "logical_date",
    )

    for idx, row in enumerate(rows):
        for field in required_fields:
            if row.get(field) is None:
                errors.append(f"weather row {idx}: NULL in required field '{field}'")

        city = row.get("city")
        if city:
            city_counts[city] += 1
            keys_seen[(city, row.get("recorded_at"))] += 1

        temp = row.get("temperature_c")
        if temp is not None and not (TEMP_MIN_C <= float(temp) <= TEMP_MAX_C):
            errors.append(
                f"weather row {idx} ({city}): temperature_c={temp} outside [{TEMP_MIN_C}, {TEMP_MAX_C}]"
            )

        humidity = row.get("relative_humidity")
        if humidity is not None and not (HUMIDITY_MIN_PCT <= float(humidity) <= HUMIDITY_MAX_PCT):
            errors.append(
                f"weather row {idx} ({city}): relative_humidity={humidity} outside "
                f"[{HUMIDITY_MIN_PCT}, {HUMIDITY_MAX_PCT}]"
            )

    duplicates = [k for k, count in keys_seen.items() if count > 1]
    if duplicates:
        errors.append(f"weather duplicate (city, recorded_at) keys found: {len(duplicates)}")

    if expected_cities:
        for city in expected_cities:
            if city_counts[city] == 0:
                errors.append(f"weather row count is 0 for configured city '{city}'")

    return errors


def validate_air_quality_records(
    rows: list[dict[str, Any]],
    expected_cities: tuple[str, ...] | None = None,
) -> list[str]:
    """Validate air quality staging rows and return a list of failure messages."""
    errors: list[str] = []
    if not rows:
        return ["staging.hourly_air_quality contains 0 rows"]

    city_counts: Counter[str] = Counter()
    keys_seen: Counter[tuple[str, Any]] = Counter()

    required_fields = (
        "city",
        "country_code",
        "recorded_at",
        "observation_date",
        "pm2_5",
        "aqi_category",
        "logical_date",
    )

    for idx, row in enumerate(rows):
        for field in required_fields:
            if row.get(field) is None:
                errors.append(f"air_quality row {idx}: NULL in required field '{field}'")

        city = row.get("city")
        if city:
            city_counts[city] += 1
            keys_seen[(city, row.get("recorded_at"))] += 1

        pm25 = row.get("pm2_5")
        if pm25 is not None and float(pm25) < 0:
            errors.append(f"air_quality row {idx} ({city}): pm2_5={pm25} must be >= 0")

    duplicates = [k for k, count in keys_seen.items() if count > 1]
    if duplicates:
        errors.append(f"air_quality duplicate (city, recorded_at) keys found: {len(duplicates)}")

    if expected_cities:
        for city in expected_cities:
            if city_counts[city] == 0:
                errors.append(f"air_quality row count is 0 for configured city '{city}'")

    return errors


def run_warehouse_quality_checks(
    conn: PgConnection,
    logical_date: str,
    expected_cities: tuple[str, ...] | None = None,
) -> dict[str, Any]:
    """Execute SQL-level data quality gate checks against staging tables."""
    cities = expected_cities or tuple(c.name for c in MONITORED_CITIES)
    failures: list[str] = []

    with conn.cursor() as cur:
        # 1. Row count per city check
        for table in ("staging.hourly_weather", "staging.hourly_air_quality"):
            cur.execute(
                f"""
                SELECT city, COUNT(*)
                FROM {table}
                WHERE logical_date = %s
                GROUP BY city
                """,
                (logical_date,),
            )
            counts = dict(cur.fetchall())
            for city in cities:
                if counts.get(city, 0) == 0:
                    failures.append(f"{table} has 0 rows for city='{city}' on {logical_date}")

        # 2. Duplicate natural key check
        for table in ("staging.hourly_weather", "staging.hourly_air_quality"):
            cur.execute(
                f"""
                SELECT COUNT(*) FROM (
                    SELECT city, recorded_at
                    FROM {table}
                    GROUP BY city, recorded_at
                    HAVING COUNT(*) > 1
                ) dup
                """
            )
            dup_count = cur.fetchone()[0]
            if dup_count > 0:
                failures.append(f"{table} has {dup_count} duplicate (city, recorded_at) keys")

        # 3. Domain range checks (weather)
        cur.execute(
            """
            SELECT COUNT(*)
            FROM staging.hourly_weather
            WHERE logical_date = %s
              AND (temperature_c < %s OR temperature_c > %s)
            """,
            (logical_date, TEMP_MIN_C, TEMP_MAX_C),
        )
        bad_temp = cur.fetchone()[0]
        if bad_temp > 0:
            failures.append(
                f"staging.hourly_weather has {bad_temp} out-of-range temperature_c rows "
                f"(expected [{TEMP_MIN_C}, {TEMP_MAX_C}])"
            )

        cur.execute(
            """
            SELECT COUNT(*)
            FROM staging.hourly_weather
            WHERE logical_date = %s
              AND (relative_humidity < %s OR relative_humidity > %s)
            """,
            (logical_date, HUMIDITY_MIN_PCT, HUMIDITY_MAX_PCT),
        )
        bad_hum = cur.fetchone()[0]
        if bad_hum > 0:
            failures.append(
                f"staging.hourly_weather has {bad_hum} out-of-range relative_humidity rows "
                f"(expected [{HUMIDITY_MIN_PCT}, {HUMIDITY_MAX_PCT}])"
            )

        # 4. Domain range check (air quality)
        cur.execute(
            """
            SELECT COUNT(*)
            FROM staging.hourly_air_quality
            WHERE logical_date = %s
              AND pm2_5 < 0
            """,
            (logical_date,),
        )
        bad_pm25 = cur.fetchone()[0]
        if bad_pm25 > 0:
            failures.append(f"staging.hourly_air_quality has {bad_pm25} negative pm2_5 rows")

        # 5. NULL checks on required columns
        cur.execute(
            """
            SELECT COUNT(*)
            FROM staging.hourly_weather
            WHERE logical_date = %s
              AND (
                  city IS NULL OR country_code IS NULL OR recorded_at IS NULL
                  OR observation_date IS NULL OR temperature_c IS NULL
                  OR relative_humidity IS NULL
              )
            """,
            (logical_date,),
        )
        null_weather = cur.fetchone()[0]
        if null_weather > 0:
            failures.append(f"staging.hourly_weather has {null_weather} rows with required NULLs")

        cur.execute(
            """
            SELECT COUNT(*)
            FROM staging.hourly_air_quality
            WHERE logical_date = %s
              AND (
                  city IS NULL OR country_code IS NULL OR recorded_at IS NULL
                  OR observation_date IS NULL OR pm2_5 IS NULL OR aqi_category IS NULL
              )
            """,
            (logical_date,),
        )
        null_aqi = cur.fetchone()[0]
        if null_aqi > 0:
            failures.append(f"staging.hourly_air_quality has {null_aqi} rows with required NULLs")

        # 6. Freshness check: confirm records were loaded for logical_date
        for table in ("staging.hourly_weather", "staging.hourly_air_quality"):
            cur.execute(
                f"SELECT MAX(loaded_at) FROM {table} WHERE logical_date = %s",
                (logical_date,),
            )
            latest_loaded = cur.fetchone()[0]
            if latest_loaded is None:
                failures.append(f"{table} freshness check failed: no loaded_at for {logical_date}")

    if failures:
        summary = "; ".join(failures)
        logger.error("Data quality gate FAILED | logical_date=%s | errors=%s", logical_date, summary)
        raise DataQualityError(f"Data quality gate failed for {logical_date}: {summary}")

    logger.info(
        "Data quality gate PASSED | logical_date=%s | cities_verified=%d",
        logical_date,
        len(cities),
    )
    return {"logical_date": logical_date, "status": "passed", "cities_verified": len(cities)}
