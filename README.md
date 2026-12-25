# SkyStream

**Orchestrated Real-Time Weather & Air Quality Data Pipeline** built with **Apache Airflow**, **Open-Meteo REST API**, **PostgreSQL** (`raw` / `staging` / `marts` medallion architecture), **Docker Compose**, **Pytest**, **Ruff**, and **GitHub Actions CI/CD**.

Zero paid services. Zero API keys. Zero hardcoded passwords. Every task is idempotent.

---

## Architecture

```mermaid
flowchart LR
    API["Open-Meteo REST APIs\n(Forecast + Air Quality)"]
    EXT["extract_weather_and_aqi\n(Retries + Exponential Backoff)"]
    RAW["PostgreSQL: raw\n(JSONB Payloads)"]
    STG["PostgreSQL: staging\n(Cleaned & Deduped UPSERT)"]
    DQ["Data Quality Gate\n(Nulls, Dupes, Ranges, Freshness)"]
    MART["PostgreSQL: marts\n(Daily Summaries + 7d Rolling Trends)"]
    ANA["Analytics SQL\n(CTEs & Window Functions)"]

    subgraph DC["Docker Compose (Airflow 2.10 + Postgres 16)"]
        EXT --> RAW --> STG --> DQ --> MART --> ANA
    end

    API --> EXT
    CI["GitHub Actions CI/CD\n(Ruff + Pytest + Docker Build)"] -.-> DC
```

### Monitored Cities (8)
Pune, Surat, Mumbai, Delhi, Bengaluru *(India)* · London *(UK)* · Tokyo *(Japan)* · New York *(USA)*

### DAG Task Flow (`skystream_weather_pipeline`)
```text
extract_weather_and_aqi
  >> load_raw_json
  >> transform_and_upsert_staging
  >> run_data_quality_checks
  >> build_analytical_marts
```
- **No large XComs:** `extract_weather_and_aqi` writes payloads to a staged volume file and passes only file metadata through XCom; `transform_and_upsert_staging` reads directly from `raw.*` by `logical_date`.
- **Idempotency:**
  - `raw.*`: `UNIQUE (city, logical_date)` with `ON CONFLICT DO UPDATE`
  - `staging.*`: `PRIMARY KEY (city, recorded_at)` with `ON CONFLICT DO UPDATE`
  - `marts.*`: `PRIMARY KEY (city, observation_date)` with `ON CONFLICT DO UPDATE`
- **Data Quality Gate (`src/quality.py`)** fails the task if:
  - row count is `0` for any configured city
  - duplicate `(city, recorded_at)` keys exist
  - temperature is outside `[-60, 60]` °C, humidity outside `[0, 100]` %, or `pm2_5 < 0`
  - required columns contain `NULL`s
  - freshness check (`loaded_at`) fails for the run date

---

## Project Structure

```text
SkyStream/
├── .github/workflows/ci.yml       # Lint (ruff) + pytest + DAG integrity + Docker build
├── dags/
│   └── skystream_weather_dag.py   # Daily Airflow DAG with retries & DQ gate
├── src/
│   ├── __init__.py
│   ├── config.py                  # Env-driven settings, city coordinates, logging
│   ├── extract.py                 # Open-Meteo client (timeouts, retries, backoff)
│   ├── transform.py               # Parse, validate, deduplicate JSON -> staging rows
│   ├── load.py                    # Raw JSONB insert + idempotent Postgres UPSERT
│   └── quality.py                 # Python & SQL data quality gate checks
├── sql/
│   ├── init_schema.sql            # Creates raw, staging, marts schemas/tables/indexes
│   ├── build_marts.sql            # Daily aggregations & rolling 7-day window metrics
│   └── analytics_queries.sql      # 10 analytical queries (CTEs, window functions)
├── tests/
│   ├── conftest.py
│   ├── fixtures/                  # Sample Open-Meteo JSON responses (offline CI)
│   ├── test_extract.py
│   ├── test_transform.py
│   ├── test_quality.py
│   └── test_dag_integrity.py
├── .env.example
├── .gitignore
├── Dockerfile
├── docker-compose.yml
├── pyproject.toml
├── requirements.txt
└── README.md
```

---

## Windows PowerShell Quick Start

### 1. Prerequisites
- **Docker Desktop** running with the **WSL 2** backend (`docker --version` and `docker compose version`).

### 2. Create `.env` from template
```powershell
Copy-Item .env.example .env
```
Open `.env` and replace the placeholder secrets (`AIRFLOW__CORE__FERNET_KEY`, `AIRFLOW__WEBSERVER__SECRET_KEY`, and database passwords).

### 3. Build & Start All Services
```powershell
docker compose up -d --build
docker compose ps
```
Wait until `skystream-airflow-webserver` and `skystream-airflow-scheduler` show `healthy`.

### 4. Open Airflow UI & Trigger a Run
- URL: `http://localhost:8080`
- Login: `_AIRFLOW_WWW_USER_USERNAME` / `_AIRFLOW_WWW_USER_PASSWORD` from your `.env`
- Toggle `skystream_weather_pipeline` **ON**, then click **Trigger DAG**.

### 5. Run a Historical Backfill
```powershell
docker compose exec airflow-scheduler airflow dags backfill `
  --start-date 2025-05-01 `
  --end-date 2025-05-07 `
  skystream_weather_pipeline
```

### 6. Inspect PostgreSQL Warehouse Tables
```powershell
docker compose exec warehouse-postgres psql -U skystream -d skystream_dw -c "\dt raw.* staging.* marts.*"
```
Run the analytical showcase queries:
```powershell
Get-Content sql\analytics_queries.sql | docker compose exec -T warehouse-postgres psql -U skystream -d skystream_dw
```
To connect from DBeaver / pgAdmin: `localhost:5433`, database `skystream_dw`, credentials from `.env`.

### 7. Run Tests & Linting Locally
```powershell
pip install -r requirements.txt
ruff check .
pytest -v
```

### 8. Stop the Stack
```powershell
docker compose down          # keep database volumes
docker compose down -v       # reset everything (deletes stored data)
```

---

## Screenshots *(Add after your first local run)*

| Artifact | Screenshot |
| --- | --- |
| Airflow DAG Graph (`skystream_weather_pipeline`) | `<!-- docs/screenshots/airflow_dag.png -->` |
| Successful GitHub Actions CI Run | `<!-- docs/screenshots/github_actions_ci.png -->` |
| Sample Analytical SQL Output (`marts`) | `<!-- docs/screenshots/sql_marts_output.png -->` |

---

## Resume Bullets *(Fill in verified metrics after running locally)*

- Engineered **SkyStream**, an orchestrated weather & air quality data pipeline ingesting **[X]** cities from dual Open-Meteo REST endpoints into PostgreSQL (`raw` JSONB / `staging` / `marts`) via Apache Airflow 2.10 (`LocalExecutor`) and Docker Compose.
- Implemented idempotent `ON CONFLICT` upserts, retry/exponential backoff API handling, file-backed staging to keep XComs lightweight, and an automated data quality gate enforcing **[X]** validation checks (city completeness, deduplication, range bounds, NULLs, freshness).
- Built automated daily marts with rolling 7-day temperature, rainfall, and PM2.5 trends alongside 10 analytical SQL queries using CTEs and window functions; verified with **[X]** Pytest unit/DAG tests, Ruff linting, and GitHub Actions CI/CD.
