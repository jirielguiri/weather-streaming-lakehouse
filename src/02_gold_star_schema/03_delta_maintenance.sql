-- =============================================================================
-- Phase 4A-2: Delta Lake Maintenance & Statistics
-- Teradata Parallel: OPTIMIZE (Liquid Clustering) ~ Primary Index reorganization;
--                    ANALYZE TABLE ~ COLLECT STATISTICS
-- =============================================================================

USE CATALOG weather_dw;
USE SCHEMA gold;

-- 1. Incremental Liquid Clustering compaction
OPTIMIZE weather_dw.gold.dim_station;
OPTIMIZE weather_dw.gold.fact_hourly_weather_forecast;
OPTIMIZE weather_dw.gold.agg_rolling_wind_windows;
OPTIMIZE weather_dw.gold.fact_forecast_revisions;

-- 2. Refresh Cost-Based Optimizer (CBO) column statistics
ANALYZE TABLE weather_dw.gold.dim_station COMPUTE STATISTICS FOR ALL COLUMNS;
ANALYZE TABLE weather_dw.gold.fact_hourly_weather_forecast COMPUTE STATISTICS FOR ALL COLUMNS;

-- 3. Remove unreferenced Parquet files older than 7 days (preserves time travel & CDF)
VACUUM weather_dw.gold.dim_station RETAIN 168 HOURS;
VACUUM weather_dw.gold.fact_hourly_weather_forecast RETAIN 168 HOURS;
VACUUM weather_dw.gold.agg_rolling_wind_windows RETAIN 168 HOURS;
VACUUM weather_dw.gold.fact_forecast_revisions RETAIN 168 HOURS;