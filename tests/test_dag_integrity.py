"""DAG integrity tests verifying syntax, expected tasks, and Airflow DagBag when available."""

from __future__ import annotations

import ast
import importlib.util
from pathlib import Path

DAG_FILE = Path(__file__).resolve().parent.parent / "dags" / "skystream_weather_dag.py"

EXPECTED_TASKS = [
    "extract_weather_and_aqi",
    "load_raw_json",
    "transform_and_upsert_staging",
    "run_data_quality_checks",
    "build_analytical_marts",
]


def test_dag_file_parses_and_defines_expected_tasks() -> None:
    source = DAG_FILE.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(DAG_FILE))

    task_ids: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            for kw in node.keywords:
                if kw.arg == "task_id" and isinstance(kw.value, ast.Constant):
                    task_ids.add(str(kw.value.value))

    assert set(EXPECTED_TASKS).issubset(task_ids)


def test_dag_loads_cleanly_in_airflow_if_installed() -> None:
    if importlib.util.find_spec("airflow") is None:
        # Lightweight CI environment without full Airflow runtime installed.
        # Full DagBag validation still runs inside the built Docker image.
        return

    from airflow.models import DagBag

    dag_bag = DagBag(dag_folder=str(DAG_FILE.parent), include_examples=False)
    assert dag_bag.import_errors == {}, f"DAG import errors: {dag_bag.import_errors}"
    assert "skystream_weather_pipeline" in dag_bag.dags

    dag = dag_bag.dags["skystream_weather_pipeline"]
    assert set(EXPECTED_TASKS).issubset(dag.task_ids)
    assert dag.catchup is False

    # Verify linear dependency chain (acyclic & matches specification)
    for upstream_id, downstream_id in zip(EXPECTED_TASKS, EXPECTED_TASKS[1:], strict=False):
        assert downstream_id in dag.get_task(upstream_id).downstream_task_ids
