-- =============================================================================
-- SkyStream Gold Mart Transformations
-- Idempotently rebuilds daily city weather and air quality summary tables
-- including rolling 7-day window metrics.
-- =============================================================================

-- 1. Daily Weather Summary + Rolling 7-Day Trends
WITH daily_weather AS (
    SELECT
        city,
        country_code,
        observation_date,
        ROUND(MIN(temperature_c)::NUMERIC, 2)      AS temp_min_c,
        ROUND(MAX(temperature_c)::NUMERIC, 2)      AS temp_max_c,
        ROUND(AVG(temperature_c)::NUMERIC, 2)      AS temp_avg_c,
        ROUND(AVG(relative_humidity)::NUMERIC, 2)  AS humidity_avg_pct,
        ROUND(SUM(precipitation_mm)::NUMERIC, 2)   AS total_rainfall_mm,
        ROUND(AVG(wind_speed_kmh)::NUMERIC, 2)     AS wind_speed_avg_kmh,
        COUNT(*)::INTEGER                          AS hourly_records_count
    FROM staging.hourly_weather
    GROUP BY city, country_code, observation_date
),
with_rolling AS (
    SELECT
        city,
        country_code,
        observation_date,
        temp_min_c,
        temp_max_c,
        temp_avg_c,
        humidity_avg_pct,
        total_rainfall_mm,
        wind_speed_avg_kmh,
        hourly_records_count,
        ROUND(
            AVG(temp_avg_c) OVER (
                PARTITION BY city
                ORDER BY observation_date
                ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
            )::NUMERIC,
            2
        ) AS rolling_7d_temp_avg_c,
        ROUND(
            SUM(total_rainfall_mm) OVER (
                PARTITION BY city
                ORDER BY observation_date
                ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
            )::NUMERIC,
            2
        ) AS rolling_7d_rainfall_mm
    FROM daily_weather
)
INSERT INTO marts.mart_daily_weather (
    city,
    country_code,
    observation_date,
    temp_min_c,
    temp_max_c,
    temp_avg_c,
    humidity_avg_pct,
    total_rainfall_mm,
    wind_speed_avg_kmh,
    hourly_records_count,
    rolling_7d_temp_avg_c,
    rolling_7d_rainfall_mm,
    updated_at
)
SELECT
    city,
    country_code,
    observation_date,
    temp_min_c,
    temp_max_c,
    temp_avg_c,
    humidity_avg_pct,
    total_rainfall_mm,
    wind_speed_avg_kmh,
    hourly_records_count,
    rolling_7d_temp_avg_c,
    rolling_7d_rainfall_mm,
    NOW()
FROM with_rolling
ON CONFLICT (city, observation_date) DO UPDATE SET
    country_code           = EXCLUDED.country_code,
    temp_min_c             = EXCLUDED.temp_min_c,
    temp_max_c             = EXCLUDED.temp_max_c,
    temp_avg_c             = EXCLUDED.temp_avg_c,
    humidity_avg_pct       = EXCLUDED.humidity_avg_pct,
    total_rainfall_mm      = EXCLUDED.total_rainfall_mm,
    wind_speed_avg_kmh     = EXCLUDED.wind_speed_avg_kmh,
    hourly_records_count   = EXCLUDED.hourly_records_count,
    rolling_7d_temp_avg_c  = EXCLUDED.rolling_7d_temp_avg_c,
    rolling_7d_rainfall_mm = EXCLUDED.rolling_7d_rainfall_mm,
    updated_at             = NOW();

-- 2. Daily Air Quality Summary + AQI Category + Rolling 7-Day PM2.5 Trend
WITH daily_aqi AS (
    SELECT
        city,
        country_code,
        observation_date,
        ROUND(AVG(pm2_5)::NUMERIC, 2)        AS pm2_5_avg,
        ROUND(MAX(pm2_5)::NUMERIC, 2)        AS pm2_5_max,
        ROUND(AVG(pm10)::NUMERIC, 2)         AS pm10_avg,
        ROUND(MAX(pm10)::NUMERIC, 2)         AS pm10_max,
        ROUND(AVG(european_aqi)::NUMERIC, 2) AS european_aqi_avg,
        COUNT(*)::INTEGER                    AS hourly_records_count
    FROM staging.hourly_air_quality
    GROUP BY city, country_code, observation_date
),
categorized AS (
    SELECT
        city,
        country_code,
        observation_date,
        pm2_5_avg,
        pm2_5_max,
        pm10_avg,
        pm10_max,
        european_aqi_avg,
        CASE
            WHEN pm2_5_avg <= 12.0  THEN 'Good'
            WHEN pm2_5_avg <= 35.4  THEN 'Moderate'
            WHEN pm2_5_avg <= 55.4  THEN 'Unhealthy for Sensitive Groups'
            WHEN pm2_5_avg <= 150.4 THEN 'Unhealthy'
            WHEN pm2_5_avg <= 250.4 THEN 'Very Unhealthy'
            ELSE 'Hazardous'
        END AS aqi_category,
        hourly_records_count,
        ROUND(
            AVG(pm2_5_avg) OVER (
                PARTITION BY city
                ORDER BY observation_date
                ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
            )::NUMERIC,
            2
        ) AS rolling_7d_pm2_5_avg
    FROM daily_aqi
)
INSERT INTO marts.mart_city_air_quality (
    city,
    country_code,
    observation_date,
    pm2_5_avg,
    pm2_5_max,
    pm10_avg,
    pm10_max,
    european_aqi_avg,
    aqi_category,
    hourly_records_count,
    rolling_7d_pm2_5_avg,
    updated_at
)
SELECT
    city,
    country_code,
    observation_date,
    pm2_5_avg,
    pm2_5_max,
    pm10_avg,
    pm10_max,
    european_aqi_avg,
    aqi_category,
    hourly_records_count,
    rolling_7d_pm2_5_avg,
    NOW()
FROM categorized
ON CONFLICT (city, observation_date) DO UPDATE SET
    country_code         = EXCLUDED.country_code,
    pm2_5_avg            = EXCLUDED.pm2_5_avg,
    pm2_5_max            = EXCLUDED.pm2_5_max,
    pm10_avg             = EXCLUDED.pm10_avg,
    pm10_max             = EXCLUDED.pm10_max,
    european_aqi_avg     = EXCLUDED.european_aqi_avg,
    aqi_category         = EXCLUDED.aqi_category,
    hourly_records_count = EXCLUDED.hourly_records_count,
    rolling_7d_pm2_5_avg = EXCLUDED.rolling_7d_pm2_5_avg,
    updated_at           = NOW();
