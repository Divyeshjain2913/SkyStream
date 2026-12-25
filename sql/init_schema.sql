-- =============================================================================
-- SkyStream Data Warehouse Schema Initialization (PostgreSQL 16)
-- Layers: raw (Bronze) -> staging (Silver) -> marts (Gold)
-- Safe to re-run (idempotent DDL).
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;

-- -----------------------------------------------------------------------------
-- BRONZE LAYER: raw
-- Stores untouched Open-Meteo REST API JSON payloads for full auditability
-- and deterministic reprocessing.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw.weather_raw (
    id              BIGSERIAL PRIMARY KEY,
    city            TEXT        NOT NULL,
    country_code    TEXT        NOT NULL,
    latitude        DOUBLE PRECISION NOT NULL,
    longitude       DOUBLE PRECISION NOT NULL,
    logical_date    DATE        NOT NULL,
    payload         JSONB       NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_raw_weather_city_date UNIQUE (city, logical_date)
);

CREATE INDEX IF NOT EXISTS idx_raw_weather_logical_date
    ON raw.weather_raw (logical_date);

CREATE TABLE IF NOT EXISTS raw.air_quality_raw (
    id              BIGSERIAL PRIMARY KEY,
    city            TEXT        NOT NULL,
    country_code    TEXT        NOT NULL,
    latitude        DOUBLE PRECISION NOT NULL,
    longitude       DOUBLE PRECISION NOT NULL,
    logical_date    DATE        NOT NULL,
    payload         JSONB       NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_raw_aqi_city_date UNIQUE (city, logical_date)
);

CREATE INDEX IF NOT EXISTS idx_raw_aqi_logical_date
    ON raw.air_quality_raw (logical_date);

-- -----------------------------------------------------------------------------
-- SILVER LAYER: staging
-- Cleaned, flattened, typed, and deduplicated hourly records.
-- Enforces idempotency via UNIQUE (city, recorded_at) UPSERTs.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.hourly_weather (
    city                TEXT        NOT NULL,
    country_code        TEXT        NOT NULL,
    recorded_at         TIMESTAMPTZ NOT NULL,
    observation_date    DATE        NOT NULL,
    temperature_c       NUMERIC(5, 2) NOT NULL CHECK (temperature_c BETWEEN -60 AND 60),
    relative_humidity   NUMERIC(5, 2) NOT NULL CHECK (relative_humidity BETWEEN 0 AND 100),
    precipitation_mm    NUMERIC(7, 2) NOT NULL DEFAULT 0 CHECK (precipitation_mm >= 0),
    wind_speed_kmh      NUMERIC(6, 2) CHECK (wind_speed_kmh IS NULL OR wind_speed_kmh >= 0),
    logical_date        DATE        NOT NULL,
    loaded_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (city, recorded_at)
);

CREATE INDEX IF NOT EXISTS idx_staging_weather_obs_date
    ON staging.hourly_weather (observation_date);

CREATE INDEX IF NOT EXISTS idx_staging_weather_logical_date
    ON staging.hourly_weather (logical_date);

CREATE TABLE IF NOT EXISTS staging.hourly_air_quality (
    city                TEXT        NOT NULL,
    country_code        TEXT        NOT NULL,
    recorded_at         TIMESTAMPTZ NOT NULL,
    observation_date    DATE        NOT NULL,
    pm2_5               NUMERIC(7, 2) NOT NULL CHECK (pm2_5 >= 0),
    pm10                NUMERIC(7, 2) CHECK (pm10 IS NULL OR pm10 >= 0),
    european_aqi        NUMERIC(6, 2) CHECK (european_aqi IS NULL OR european_aqi >= 0),
    aqi_category        TEXT        NOT NULL,
    logical_date        DATE        NOT NULL,
    loaded_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (city, recorded_at)
);

CREATE INDEX IF NOT EXISTS idx_staging_aqi_obs_date
    ON staging.hourly_air_quality (observation_date);

CREATE INDEX IF NOT EXISTS idx_staging_aqi_logical_date
    ON staging.hourly_air_quality (logical_date);

-- -----------------------------------------------------------------------------
-- GOLD LAYER: marts
-- Daily analytics-ready city summaries with rolling 7-day trends.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS marts.mart_daily_weather (
    city                    TEXT        NOT NULL,
    country_code            TEXT        NOT NULL,
    observation_date        DATE        NOT NULL,
    temp_min_c              NUMERIC(5, 2) NOT NULL,
    temp_max_c              NUMERIC(5, 2) NOT NULL,
    temp_avg_c              NUMERIC(5, 2) NOT NULL,
    humidity_avg_pct        NUMERIC(5, 2) NOT NULL,
    total_rainfall_mm       NUMERIC(8, 2) NOT NULL,
    wind_speed_avg_kmh      NUMERIC(6, 2),
    hourly_records_count    INTEGER     NOT NULL,
    rolling_7d_temp_avg_c   NUMERIC(5, 2),
    rolling_7d_rainfall_mm  NUMERIC(8, 2),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (city, observation_date)
);

CREATE INDEX IF NOT EXISTS idx_mart_weather_date
    ON marts.mart_daily_weather (observation_date);

CREATE TABLE IF NOT EXISTS marts.mart_city_air_quality (
    city                    TEXT        NOT NULL,
    country_code            TEXT        NOT NULL,
    observation_date        DATE        NOT NULL,
    pm2_5_avg               NUMERIC(7, 2) NOT NULL,
    pm2_5_max               NUMERIC(7, 2) NOT NULL,
    pm10_avg                NUMERIC(7, 2),
    pm10_max                NUMERIC(7, 2),
    european_aqi_avg        NUMERIC(6, 2),
    aqi_category            TEXT        NOT NULL,
    hourly_records_count    INTEGER     NOT NULL,
    rolling_7d_pm2_5_avg    NUMERIC(7, 2),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (city, observation_date)
);

CREATE INDEX IF NOT EXISTS idx_mart_aqi_date
    ON marts.mart_city_air_quality (observation_date);
