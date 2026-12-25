-- =============================================================================
-- SkyStream Analytical SQL Queries (Portfolio Showcase)
-- Demonstrates CTEs, window functions, rankings, joins, and anomaly detection.
-- =============================================================================

-- Q1: Latest Daily City Weather & Air Quality Snapshot
WITH latest_date AS (
    SELECT MAX(observation_date) AS max_date
    FROM marts.mart_daily_weather
)
SELECT
    w.city,
    w.country_code,
    w.observation_date,
    w.temp_min_c,
    w.temp_avg_c,
    w.temp_max_c,
    w.humidity_avg_pct,
    w.total_rainfall_mm,
    a.pm2_5_avg,
    a.pm10_avg,
    a.aqi_category
FROM marts.mart_daily_weather w
JOIN latest_date ld ON w.observation_date = ld.max_date
LEFT JOIN marts.mart_city_air_quality a
    ON w.city = a.city
   AND w.observation_date = a.observation_date
ORDER BY a.pm2_5_avg DESC NULLS LAST;

-- Q2: Most Polluted Cities Ranked by 7-Day Rolling PM2.5 Average
WITH ranked AS (
    SELECT
        city,
        country_code,
        observation_date,
        pm2_5_avg,
        rolling_7d_pm2_5_avg,
        aqi_category,
        ROW_NUMBER() OVER (PARTITION BY city ORDER BY observation_date DESC) AS rn
    FROM marts.mart_city_air_quality
)
SELECT
    DENSE_RANK() OVER (ORDER BY rolling_7d_pm2_5_avg DESC) AS pollution_rank,
    city,
    country_code,
    observation_date,
    pm2_5_avg,
    rolling_7d_pm2_5_avg,
    aqi_category
FROM ranked
WHERE rn = 1
ORDER BY pollution_rank;

-- Q3: Day-over-Day Temperature Swing (Using LAG Window Function)
SELECT
    city,
    observation_date,
    temp_avg_c,
    LAG(temp_avg_c) OVER (PARTITION BY city ORDER BY observation_date) AS prev_day_temp_avg_c,
    ROUND(
        (temp_avg_c - LAG(temp_avg_c) OVER (PARTITION BY city ORDER BY observation_date))::NUMERIC,
        2
    ) AS dod_temp_delta_c
FROM marts.mart_daily_weather
ORDER BY city, observation_date DESC;

-- Q4: Indian vs Global Cities Air Quality Comparison
SELECT
    CASE WHEN country_code = 'IN' THEN 'India' ELSE 'Global' END AS region_group,
    COUNT(DISTINCT city) AS cities_count,
    ROUND(AVG(pm2_5_avg)::NUMERIC, 2) AS avg_pm2_5,
    ROUND(MAX(pm2_5_max)::NUMERIC, 2) AS peak_hourly_pm2_5,
    ROUND(AVG(pm10_avg)::NUMERIC, 2)  AS avg_pm10
FROM marts.mart_city_air_quality
GROUP BY 1
ORDER BY avg_pm2_5 DESC;

-- Q5: Days Exceeding WHO 24-Hour PM2.5 Guideline (15 µg/m³)
SELECT
    city,
    country_code,
    COUNT(*) AS total_days,
    COUNT(*) FILTER (WHERE pm2_5_avg > 15.0) AS days_above_who_limit,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE pm2_5_avg > 15.0) / NULLIF(COUNT(*), 0),
        1
    ) AS pct_exceedance
FROM marts.mart_city_air_quality
GROUP BY city, country_code
ORDER BY pct_exceedance DESC, city;

-- Q6: Wettest Cities by Cumulative Rainfall & Rolling 7-Day Rainfall
SELECT
    city,
    country_code,
    ROUND(SUM(total_rainfall_mm)::NUMERIC, 2)     AS cumulative_rainfall_mm,
    ROUND(MAX(rolling_7d_rainfall_mm)::NUMERIC, 2) AS peak_7d_rainfall_mm,
    COUNT(*) FILTER (WHERE total_rainfall_mm > 0)  AS rainy_days
FROM marts.mart_daily_weather
GROUP BY city, country_code
ORDER BY cumulative_rainfall_mm DESC;

-- Q7: Peak Pollution Hours of Day (Diurnal PM2.5 Pattern)
SELECT
    EXTRACT(HOUR FROM recorded_at AT TIME ZONE 'UTC')::INTEGER AS utc_hour,
    ROUND(AVG(pm2_5)::NUMERIC, 2) AS avg_pm2_5,
    ROUND(AVG(pm10)::NUMERIC, 2)  AS avg_pm10,
    COUNT(*) AS observations
FROM staging.hourly_air_quality
GROUP BY 1
ORDER BY avg_pm2_5 DESC;

-- Q8: Daily Diurnal Temperature Range (Heat Variability)
SELECT
    city,
    observation_date,
    temp_min_c,
    temp_max_c,
    ROUND((temp_max_c - temp_min_c)::NUMERIC, 2) AS diurnal_range_c,
    humidity_avg_pct
FROM marts.mart_daily_weather
ORDER BY diurnal_range_c DESC
LIMIT 15;

-- Q9: Correlation Check — Rainfall vs Next-Day/Same-Day PM2.5 by City
SELECT
    w.city,
    CASE WHEN w.total_rainfall_mm >= 1.0 THEN 'Rainy Day (>=1mm)' ELSE 'Dry Day (<1mm)' END AS day_type,
    COUNT(*) AS days_count,
    ROUND(AVG(a.pm2_5_avg)::NUMERIC, 2) AS avg_pm2_5,
    ROUND(AVG(w.humidity_avg_pct)::NUMERIC, 2) AS avg_humidity_pct
FROM marts.mart_daily_weather w
JOIN marts.mart_city_air_quality a
    ON w.city = a.city
   AND w.observation_date = a.observation_date
GROUP BY w.city, day_type
ORDER BY w.city, day_type;

-- Q10: Pipeline Freshness & Completeness Audit (Operational Monitoring)
SELECT
    'raw.weather_raw' AS table_name,
    COUNT(*) AS row_count,
    COUNT(DISTINCT city) AS distinct_cities,
    MAX(logical_date) AS latest_logical_date,
    MAX(ingested_at) AS last_loaded_at
FROM raw.weather_raw
UNION ALL
SELECT
    'raw.air_quality_raw',
    COUNT(*),
    COUNT(DISTINCT city),
    MAX(logical_date),
    MAX(ingested_at)
FROM raw.air_quality_raw
UNION ALL
SELECT
    'staging.hourly_weather',
    COUNT(*),
    COUNT(DISTINCT city),
    MAX(logical_date),
    MAX(loaded_at)
FROM staging.hourly_weather
UNION ALL
SELECT
    'staging.hourly_air_quality',
    COUNT(*),
    COUNT(DISTINCT city),
    MAX(logical_date),
    MAX(loaded_at)
FROM staging.hourly_air_quality;
