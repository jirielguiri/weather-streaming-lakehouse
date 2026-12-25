-- =============================================================================
-- Phase 4A-3: End-to-End Validation, Security & Observability Audit Queries
-- =============================================================================

USE CATALOG weather_dw;

-- 1. Star Schema Output (Replaces Original Python Script Loop + Adds Vector Shear)
SELECT
    ds.station_name,
    ds.region,
    f.forecast_time,
    f.temperature_2m,
    f.wind_speed_10m,
    f.wind_direction_10m,
    f.wind_speed_80m,
    f.wind_direction_80m,
    dc.compass_name AS direction_10m,
    CASE WHEN f.is_sw_wind_10m THEN 'Yes' ELSE 'No' END AS sw_wind_10m,
    f.speed_shear_kmh,
    f.vector_wind_shear_kmh
FROM weather_dw.gold.fact_hourly_weather_forecast f
INNER JOIN weather_dw.gold.dim_station ds ON f.station_sk = ds.station_sk
INNER JOIN weather_dw.gold.dim_compass_direction dc ON f.compass_10m_sk = dc.compass_sk
ORDER BY ds.station_name, f.forecast_time
LIMIT 24;

-- 2. Verify Unity Catalog Row Filter & Column Masks on gold.dim_station
--    Expected for non-admin user: ONLY CENTRAL_BOHEMIA rows, lat/lon rounded to 1 decimal
SELECT
    station_id,
    station_name,
    region,
    latitude,
    longitude,
    is_current
FROM weather_dw.gold.dim_station;

-- 3. Verify Stateful 3-Hour Sliding Wind Windows
SELECT
    station_id,
    window_start,
    window_end,
    obs_count,
    avg_wind_speed_10m,
    max_wind_speed_10m,
    max_vector_shear_kmh,
    sw_wind_hours,
    wind_advisory_flag
FROM weather_dw.gold.agg_rolling_wind_windows
ORDER BY station_id, window_start
LIMIT 20;

-- 4. Verify Delta Change Data Feed (CDF) Forecast Revisions
SELECT
    station_id,
    forecast_time,
    change_type,
    commit_version,
    prev_wind_speed_10m,
    new_wind_speed_10m,
    wind_speed_delta_kmh,
    temp_delta_c
FROM weather_dw.gold.fact_forecast_revisions
ORDER BY commit_version DESC, station_id, forecast_time
LIMIT 20;

-- 5. Verify Silver Quarantine Table & Gold Table Physical Properties (Liquid Clustering / DVs)
SELECT dq_violation_reason, COUNT(*) AS quarantined_rows
FROM weather_dw.silver.quarantine_weather_events
GROUP BY dq_violation_reason;

DESCRIBE DETAIL weather_dw.gold.fact_hourly_weather_forecast;

-- 6. Lakeflow SDP Event Log Observability (DQ Expectation Pass/Drop Metrics)
SELECT
    timestamp,
    details:flow_progress:metrics:num_output_rows AS output_rows,
    details:flow_progress:data_quality:dropped_records AS dropped_rows,
    details:flow_progress:data_quality:expectations AS expectation_metrics
FROM event_log('dda8240a-0d41-4486-8fb8-28fb084817fa')
WHERE event_type = 'flow_progress'
  AND details:flow_progress:data_quality IS NOT NULL
ORDER BY timestamp DESC
LIMIT 10;