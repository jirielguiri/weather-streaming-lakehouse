-- Unity Catalog & Managed Volume Landing Zone Setup
CREATE CATALOG IF NOT EXISTS weather_dw
COMMENT 'Streaming Weather Forecast Lakehouse (Medallion + Kimball Star Schema)';

USE CATALOG weather_dw;

CREATE SCHEMA IF NOT EXISTS bronze
COMMENT 'Raw Open-Meteo NDJSON payloads ingested incrementally via Auto Loader';

CREATE SCHEMA IF NOT EXISTS silver
COMMENT 'Flattened hourly telemetry, DQ expectations, quarantine, watermark dedup, & station SCD2';

CREATE SCHEMA IF NOT EXISTS gold
COMMENT 'Kimball Star Schema, stateful 3h rolling wind windows, & CDF forecast drift audit';

CREATE VOLUME IF NOT EXISTS weather_dw.bronze.landing
COMMENT 'Managed Volume landing zone for hourly Open-Meteo forecasts, hash state, & checkpoints';
