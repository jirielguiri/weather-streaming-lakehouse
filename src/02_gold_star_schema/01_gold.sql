-- Databricks notebook source
SET TIME ZONE 'UTC';

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS weather_dw.gold.dim_station (
  station_key BIGINT NOT NULL, station_id STRING NOT NULL,
  station_name STRING, region STRING, latitude DOUBLE, longitude DOUBLE,
  elevation DOUBLE, timezone STRING, valid_from TIMESTAMP NOT NULL,
  valid_to TIMESTAMP, is_current BOOLEAN
) USING DELTA;

-- COMMAND ----------

MERGE INTO weather_dw.gold.dim_station t
USING (
  SELECT xxhash64(station_id, __START_AT) AS station_key,
         station_id, station_name, region, latitude, longitude, elevation, timezone,
         __START_AT AS valid_from, __END_AT AS valid_to, __END_AT IS NULL AS is_current
  FROM weather_dw.silver.dim_station_scd2
) s ON t.station_id = s.station_id AND t.valid_from = s.valid_from
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS weather_dw.gold.dim_date (
  date_key INT NOT NULL, calendar_date DATE, calendar_year INT, quarter_num INT,
  month_num INT, day_of_month INT, iso_weekday INT, is_weekend BOOLEAN
) USING DELTA;

-- COMMAND ----------

MERGE INTO weather_dw.gold.dim_date t
USING (
  SELECT CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key, d AS calendar_date,
         year(d) AS calendar_year, quarter(d) AS quarter_num, month(d) AS month_num,
         day(d) AS day_of_month, weekday(d)+1 AS iso_weekday, weekday(d)>=5 AS is_weekend
  FROM (
    SELECT explode(sequence(min(to_date(forecast_time)), max(to_date(forecast_time)),
                            INTERVAL 1 DAY)) AS d
    FROM weather_dw.silver.hourly_weather_telemetry
  )
) s ON t.date_key = s.date_key
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS weather_dw.gold.dim_hour (
  hour_key INT NOT NULL, hour_label STRING
) USING DELTA;

-- COMMAND ----------

MERGE INTO weather_dw.gold.dim_hour t
USING (
  SELECT int(id) AS hour_key, format_string('%02d:00', id) AS hour_label FROM range(24)
) s ON t.hour_key = s.hour_key
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS weather_dw.gold.dim_compass_direction (
  compass_key INT NOT NULL, direction STRING, center_degrees DOUBLE
) USING DELTA;

-- COMMAND ----------

MERGE INTO weather_dw.gold.dim_compass_direction t
USING (
  SELECT pos AS compass_key, col AS direction, double(pos * 22.5) AS center_degrees
  FROM posexplode(array('N','NNE','NE','ENE','E','ESE','SE','SSE',
                        'S','SSW','SW','WSW','W','WNW','NW','NNW'))
) s ON t.compass_key = s.compass_key
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- COMMAND ----------

-- Latest accepted forecast per station and local forecast hour.
-- Keep Silver's wall-clock labels. Station history uses the UTC fetch instant.
CREATE OR REPLACE TEMP VIEW latest_weather AS
SELECT * FROM weather_dw.silver.hourly_weather_telemetry
QUALIFY row_number() OVER (
  PARTITION BY station_id, forecast_time
  ORDER BY fetched_at DESC, payload_sha256 DESC, _source_file DESC
) = 1;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS weather_dw.gold.fact_hourly_weather_forecast (
  station_id STRING NOT NULL, forecast_time TIMESTAMP NOT NULL,
  station_key BIGINT NOT NULL, date_key INT NOT NULL, hour_key INT NOT NULL,
  compass_key INT NOT NULL, fetched_at TIMESTAMP NOT NULL, payload_sha256 STRING NOT NULL,
  temperature_2m DOUBLE, wind_speed_10m DOUBLE, wind_direction_10m DOUBLE,
  wind_speed_80m DOUBLE, wind_direction_80m DOUBLE, speed_shear_kmh DOUBLE,
  vector_wind_shear_kmh DOUBLE, is_sw_wind_10m BOOLEAN, source_file STRING
) USING DELTA
CLUSTER BY (station_id, forecast_time)
TBLPROPERTIES ('delta.enableDeletionVectors' = 'true',
               'delta.enableChangeDataFeed' = 'true');

-- COMMAND ----------

MERGE INTO weather_dw.gold.fact_hourly_weather_forecast t
USING (
  SELECT f.station_id, f.forecast_time, d.station_key,
         int(date_format(f.forecast_time, 'yyyyMMdd')) AS date_key,
         hour(f.forecast_time) AS hour_key, f.compass_10m_idx AS compass_key,
         f.fetched_at, f.payload_sha256, f.temperature_2m, f.wind_speed_10m,
         f.wind_direction_10m, f.wind_speed_80m, f.wind_direction_80m,
         f.speed_shear_kmh, f.vector_wind_shear_kmh, f.is_sw_wind_10m,
         f._source_file AS source_file
  FROM latest_weather f
  -- An unmatched version fails the station_key constraint instead of losing a fact.
  LEFT JOIN weather_dw.gold.dim_station d ON f.station_id = d.station_id
    AND f.fetched_at >= d.valid_from AND (d.valid_to IS NULL OR f.fetched_at < d.valid_to)
) s ON t.station_id = s.station_id AND t.forecast_time = s.forecast_time
WHEN MATCHED AND (
  s.fetched_at > t.fetched_at OR
  (s.fetched_at = t.fetched_at AND s.payload_sha256 > t.payload_sha256) OR
  (s.fetched_at = t.fetched_at AND s.payload_sha256 = t.payload_sha256
   AND s.station_key <> t.station_key)
) THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
