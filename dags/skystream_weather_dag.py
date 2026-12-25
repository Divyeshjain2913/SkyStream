"""SkyStream Airflow DAG: Orchestrated Weather & Air Quality Pipeline.

Task flow:
    extract_weather_and_aqi
      >> load_raw_json
      >> transform_and_upsert_staging
      >> run_data_quality_checks
      >> build_analytical_marts
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

from src.config import MONITORED_CITIES, SQL_DIR, get_logger
from src.extract import extract_all_cities, read_staged_batch, write_staged_batch
from src.load import (
    fetch_raw_payloads_for_date,
    get_connection,
    run_sql_file,
    upsert_raw_payloads,
    upsert_staging_air_quality,
    upsert_staging_weather,
)
from src.quality import run_warehouse_quality_checks
from src.transform import transform_air_quality_payload, transform_weather_payload

logger = get_logger(__name__)


def log_task_failure(context: dict[str, Any]) -> None:
    """Structured failure callback logging task metadata and exception details."""
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else "unknown_dag"
    task_id = ti.task_id if ti else "unknown_task"
    logical_date = context.get("ds", "unknown_date")
    exc = context.get("exception")
    logger.error(
        "TASK FAILURE | dag=%s | task=%s | logical_date=%s | try=%s | error=%s",
        dag_id,
        task_id,
        logical_date,
        ti.try_number if ti else "?",
        exc,
    )


def task_extract_weather_and_aqi(**context: Any) -> dict[str, Any]:
    """Fetch weather & AQI payloads and persist to a staged file (no large XComs)."""
    logical_date: str = context["ds"]
    batch = extract_all_cities(logical_date=logical_date, cities=MONITORED_CITIES)
    staged_path = write_staged_batch(logical_date=logical_date, batch=batch)
    return {
        "batch_path": str(staged_path),
        "logical_date": logical_date,
        "weather_cities": len(batch["weather"]),
        "aqi_cities": len(batch["air_quality"]),
    }


def task_load_raw_json(**context: Any) -> dict[str, int]:
    """Load staged JSONB payloads idempotently into raw.weather_raw and raw.air_quality_raw."""
    ti = context["ti"]
    metadata: dict[str, Any] = ti.xcom_pull(task_ids="extract_weather_and_aqi")
    batch = read_staged_batch(metadata["batch_path"])

    conn = get_connection()
    try:
        weather_count = upsert_raw_payloads(conn, "raw.weather_raw", batch["weather"])
        aqi_count = upsert_raw_payloads(conn, "raw.air_quality_raw", batch["air_quality"])
    finally:
        conn.close()

    return {"raw_weather_rows": weather_count, "raw_aqi_rows": aqi_count}


def task_transform_and_upsert_staging(**context: Any) -> dict[str, int]:
    """Read raw JSONB payloads by logical_date, clean/deduplicate, and upsert into staging."""
    logical_date: str = context["ds"]
    conn = get_connection()
    try:
        raw_weather = fetch_raw_payloads_for_date(conn, "raw.weather_raw", logical_date)
        raw_aqi = fetch_raw_payloads_for_date(conn, "raw.air_quality_raw", logical_date)

        weather_rows = [
            row
            for rec in raw_weather
            for row in transform_weather_payload(
                city=rec["city"],
                country_code=rec["country_code"],
                logical_date=rec["logical_date"],
                payload=rec["payload"],
            )
        ]
        aqi_rows = [
            row
            for rec in raw_aqi
            for row in transform_air_quality_payload(
                city=rec["city"],
                country_code=rec["country_code"],
                logical_date=rec["logical_date"],
                payload=rec["payload"],
            )
        ]

        weather_upserted = upsert_staging_weather(conn, weather_rows)
        aqi_upserted = upsert_staging_air_quality(conn, aqi_rows)
    finally:
        conn.close()

    return {
        "staging_weather_rows": weather_upserted,
        "staging_aqi_rows": aqi_upserted,
    }


def task_run_data_quality_checks(**context: Any) -> dict[str, Any]:
    """Enforce data quality gates on staging tables; fail fast on any violation."""
    logical_date: str = context["ds"]
    expected_cities = tuple(city.name for city in MONITORED_CITIES)
    conn = get_connection()
    try:
        return run_warehouse_quality_checks(
            conn=conn,
            logical_date=logical_date,
            expected_cities=expected_cities,
        )
    finally:
        conn.close()


def task_build_analytical_marts(**context: Any) -> None:
    """Rebuild Gold analytical marts with daily aggregates and rolling 7-day trends."""
    marts_sql = SQL_DIR / "build_marts.sql"
    conn = get_connection()
    try:
        run_sql_file(conn, marts_sql)
    finally:
        conn.close()


default_args: dict[str, Any] = {
    "owner": "skystream",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
    "on_failure_callback": log_task_failure,
}

with DAG(
    dag_id="skystream_weather_pipeline",
    description="Orchestrated Open-Meteo weather & air quality Bronze/Silver/Gold pipeline",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["skystream", "weather", "air-quality", "open-meteo", "etl"],
) as dag:
    extract_weather_and_aqi = PythonOperator(
        task_id="extract_weather_and_aqi",
        python_callable=task_extract_weather_and_aqi,
    )

    load_raw_json = PythonOperator(
        task_id="load_raw_json",
        python_callable=task_load_raw_json,
    )

    transform_and_upsert_staging = PythonOperator(
        task_id="transform_and_upsert_staging",
        python_callable=task_transform_and_upsert_staging,
    )

    run_data_quality_checks = PythonOperator(
        task_id="run_data_quality_checks",
        python_callable=task_run_data_quality_checks,
    )

    build_analytical_marts = PythonOperator(
        task_id="build_analytical_marts",
        python_callable=task_build_analytical_marts,
    )

    (
        extract_weather_and_aqi
        >> load_raw_json
        >> transform_and_upsert_staging
        >> run_data_quality_checks
        >> build_analytical_marts
    )
