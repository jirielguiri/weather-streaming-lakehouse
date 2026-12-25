# Databricks notebook source
# ==============================================================================
# Phase 3A: Gold Kimball Star Schema — Idempotent MERGE INTO ETL
# Reads:  weather_dw.silver.dim_station_scd2, weather_dw.silver.hourly_weather_telemetry
# Writes: weather_dw.gold.dim_date, dim_hour, dim_compass_direction,
#         dim_station, fact_hourly_weather_forecast
# ==============================================================================

CATALOG = "weather_dw"
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql("USE SCHEMA gold")

# COMMAND ----------

# ------------------------------------------------------------------------------
# 1. Populate Static Dimension: gold.dim_date (2025-01-01 to 2028-12-31)
# ------------------------------------------------------------------------------
spark.sql("""
MERGE INTO weather_dw.gold.dim_date AS tgt
USING (
    SELECT
        CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key,
        d AS full_date,
        year(d) AS year,
        quarter(d) AS quarter,
        month(d) AS month,
        date_format(d, 'MMMM') AS month_name,
        day(d) AS day_of_month,
        dayofweek(d) AS day_of_week,
        CASE WHEN dayofweek(d) IN (1, 7) THEN TRUE ELSE FALSE END AS is_weekend
    FROM (
        SELECT explode(sequence(DATE '2025-01-01', DATE '2028-12-31', INTERVAL 1 DAY)) AS d
    )
) AS src
ON tgt.date_key = src.date_key
WHEN NOT MATCHED THEN INSERT *
""")
print("[OK] gold.dim_date merged.")

# COMMAND ----------

# ------------------------------------------------------------------------------
# 2. Populate Static Dimension: gold.dim_hour (0..23)
# ------------------------------------------------------------------------------
spark.sql("""
MERGE INTO weather_dw.gold.dim_hour AS tgt
USING (
    SELECT
        h AS hour_key,
        lpad(CAST(h AS STRING), 2, '0') || ':00' AS hour_label,
        CASE
            WHEN h BETWEEN 0 AND 5   THEN 'Night'
            WHEN h BETWEEN 6 AND 11  THEN 'Morning'
            WHEN h BETWEEN 12 AND 17 THEN 'Afternoon'
            ELSE 'Evening'
        END AS daypart
    FROM (SELECT explode(sequence(0, 23)) AS h)
) AS src
ON tgt.hour_key = src.hour_key
WHEN NOT MATCHED THEN INSERT *
""")
print("[OK] gold.dim_hour merged.")

# COMMAND ----------

# ------------------------------------------------------------------------------
# 3. Populate Static Dimension: gold.dim_compass_direction (16-Point Compass)
# ------------------------------------------------------------------------------
spark.sql("""
MERGE INTO weather_dw.gold.dim_compass_direction AS tgt
USING (
    SELECT * FROM VALUES
        (0,  'N',   'North',           0.0,   FALSE),
        (1,  'NNE', 'North-Northeast', 22.5,  FALSE),
        (2,  'NE',  'Northeast',       45.0,  FALSE),
        (3,  'ENE', 'East-Northeast',  67.5,  FALSE),
        (4,  'E',   'East',            90.0,  FALSE),
        (5,  'ESE', 'East-Southeast',  112.5, FALSE),
        (6,  'SE',  'Southeast',       135.0, FALSE),
        (7,  'SSE', 'South-Southeast', 157.5, FALSE),
        (8,  'S',   'South',           180.0, TRUE),
        (9,  'SSW', 'South-Southwest', 202.5, TRUE),
        (10, 'SW',  'Southwest',       225.0, TRUE),
        (11, 'WSW', 'West-Southwest',  247.5, TRUE),
        (12, 'W',   'West',            270.0, TRUE),
        (13, 'WNW', 'West-Northwest',  292.5, FALSE),
        (14, 'NW',  'Northwest',       315.0, FALSE),
        (15, 'NNW', 'North-Northwest', 337.5, FALSE)
    AS t(compass_sk, compass_code, compass_name, center_degrees, is_sw_sector)
) AS src
ON tgt.compass_sk = src.compass_sk
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
print("[OK] gold.dim_compass_direction merged.")

# COMMAND ----------

# ------------------------------------------------------------------------------
# 4. Upsert SCD Type 2 Dimension: gold.dim_station (from Silver AUTO CDC)
# ------------------------------------------------------------------------------
spark.sql("""
MERGE INTO weather_dw.gold.dim_station AS tgt
USING (
    SELECT
        xxhash64(station_id, __START_AT) AS station_sk,
        station_id,
        station_name,
        region,
        latitude,
        longitude,
        elevation,
        timezone,
        __START_AT AS effective_from,
        __END_AT AS effective_to,
        CASE WHEN __END_AT IS NULL THEN TRUE ELSE FALSE END AS is_current
    FROM weather_dw.silver.dim_station_scd2
) AS src
ON tgt.station_sk = src.station_sk
WHEN MATCHED AND (
    tgt.effective_to <=> src.effective_to IS FALSE
    OR tgt.is_current <> src.is_current
) THEN UPDATE SET
    tgt.effective_to = src.effective_to,
    tgt.is_current = src.is_current
WHEN NOT MATCHED THEN INSERT *
""")
print("[OK] gold.dim_station merged.")

# COMMAND ----------

# ------------------------------------------------------------------------------
# 5. Upsert Fact Table: gold.fact_hourly_weather_forecast
#    - Deduplicates to the latest fetched_at per (station_id, forecast_time)
#    - Point-in-time SCD2 join to dim_station (with earliest-version CTE fallback)
#    - Explicit BROADCAST hints on small dimensions
#    - Only updates when payload_sha256 or measurements actually change (clean CDF)
# ------------------------------------------------------------------------------
spark.sql("""
WITH latest_silver AS (
    SELECT *
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY station_id, forecast_time
                ORDER BY fetched_at DESC, _ingested_at DESC
            ) AS rn
        FROM weather_dw.silver.hourly_weather_telemetry
    )
    WHERE rn = 1
),
earliest_station_versions AS (
    SELECT
        station_id,
        MIN(effective_from) AS min_effective_from
    FROM weather_dw.gold.dim_station
    GROUP BY station_id
),
staged_fact AS (
    SELECT /*+ BROADCAST(ds), BROADCAST(esv), BROADCAST(dc) */
        xxhash64(ls.station_id, ls.forecast_time) AS forecast_sk,
        ds.station_sk,
        ls.station_id,
        CAST(date_format(ls.forecast_time, 'yyyyMMdd') AS INT) AS forecast_date_key,
        hour(ls.forecast_time) AS hour_key,
        dc.compass_sk AS compass_10m_sk,
        ls.forecast_time,
        ls.fetched_at AS latest_fetched_at,
        ls.payload_sha256,
        ls.temperature_2m,
        ls.wind_speed_10m,
        ls.wind_direction_10m,
        ls.wind_speed_80m,
        ls.wind_direction_80m,
        ls.speed_shear_kmh,
        ls.vector_wind_shear_kmh,
        ls.is_sw_wind_10m,
        current_timestamp() AS _updated_at
    FROM latest_silver ls
    INNER JOIN earliest_station_versions esv
        ON ls.station_id = esv.station_id
    INNER JOIN weather_dw.gold.dim_station ds
        ON ls.station_id = ds.station_id
        AND (
            (ls.fetched_at >= ds.effective_from AND (ls.fetched_at < ds.effective_to OR ds.effective_to IS NULL))
            OR (ls.fetched_at < esv.min_effective_from AND ds.effective_from = esv.min_effective_from)
        )
    INNER JOIN weather_dw.gold.dim_compass_direction dc
        ON ls.compass_10m_idx = dc.compass_sk
)
MERGE INTO weather_dw.gold.fact_hourly_weather_forecast AS tgt
USING staged_fact AS src
ON tgt.forecast_sk = src.forecast_sk
WHEN MATCHED AND (
    tgt.payload_sha256 <> src.payload_sha256
    OR tgt.temperature_2m <> src.temperature_2m
    OR tgt.wind_speed_10m <> src.wind_speed_10m
    OR tgt.wind_direction_10m <> src.wind_direction_10m
    OR tgt.wind_speed_80m <> src.wind_speed_80m
    OR tgt.wind_direction_80m <> src.wind_direction_80m
) THEN UPDATE SET
    tgt.station_sk            = src.station_sk,
    tgt.compass_10m_sk        = src.compass_10m_sk,
    tgt.latest_fetched_at     = src.latest_fetched_at,
    tgt.payload_sha256        = src.payload_sha256,
    tgt.temperature_2m        = src.temperature_2m,
    tgt.wind_speed_10m        = src.wind_speed_10m,
    tgt.wind_direction_10m    = src.wind_direction_10m,
    tgt.wind_speed_80m        = src.wind_speed_80m,
    tgt.wind_direction_80m    = src.wind_direction_80m,
    tgt.speed_shear_kmh       = src.speed_shear_kmh,
    tgt.vector_wind_shear_kmh = src.vector_wind_shear_kmh,
    tgt.is_sw_wind_10m        = src.is_sw_wind_10m,
    tgt._updated_at           = src._updated_at
WHEN NOT MATCHED THEN INSERT *
""")
print("[OK] gold.fact_hourly_weather_forecast merged.")

# COMMAND ----------

# ------------------------------------------------------------------------------
# 6. Quick Row-Count Verification
# ------------------------------------------------------------------------------
for tbl in [
    "dim_date",
    "dim_hour",
    "dim_compass_direction",
    "dim_station",
    "fact_hourly_weather_forecast",
]:
    cnt = spark.table(f"weather_dw.gold.{tbl}").count()
    print(f"weather_dw.gold.{tbl}: {cnt} rows")