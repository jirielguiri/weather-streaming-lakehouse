-- =============================================================================
-- Phase 3A: Gold Kimball Star Schema DDL
-- Target: weather_dw.gold
-- Features: Liquid Clustering (CLUSTER BY), Deletion Vectors, Change Data Feed
-- =============================================================================

USE CATALOG weather_dw;
USE SCHEMA gold;

-- 1. Dimension: Date
CREATE TABLE IF NOT EXISTS weather_dw.gold.dim_date (
    date_key INT NOT NULL COMMENT 'Surrogate key in YYYYMMDD format',
    full_date DATE NOT NULL,
    year INT,
    quarter INT,
    month INT,
    month_name STRING,
    day_of_month INT,
    day_of_week INT,
    is_weekend BOOLEAN,
    CONSTRAINT pk_dim_date PRIMARY KEY (date_key)
)
USING DELTA
COMMENT 'Calendar dimension for hourly weather forecast analytics';

-- 2. Dimension: Hour of Day (0..23)
CREATE TABLE IF NOT EXISTS weather_dw.gold.dim_hour (
    hour_key INT NOT NULL COMMENT 'Hour of day (0-23)',
    hour_label STRING NOT NULL COMMENT 'Formatted HH:00 label',
    daypart STRING NOT NULL COMMENT 'Night, Morning, Afternoon, Evening',
    CONSTRAINT pk_dim_hour PRIMARY KEY (hour_key)
)
USING DELTA
COMMENT '24-hour time-of-day dimension for forecast slicing';

-- 3. Dimension: 16-Point Compass Direction (Replaces hardcoded Python mapping)
CREATE TABLE IF NOT EXISTS weather_dw.gold.dim_compass_direction (
    compass_sk INT NOT NULL COMMENT '0..15 bucket index matching round(deg / 22.5) % 16',
    compass_code STRING NOT NULL COMMENT 'Short code: N, NNE, NE, ..., NNW',
    compass_name STRING NOT NULL COMMENT 'Full name: North, North-Northeast, ...',
    center_degrees DOUBLE NOT NULL,
    is_sw_sector BOOLEAN NOT NULL COMMENT 'True for South (180) through West (270) sector',
    CONSTRAINT pk_dim_compass_direction PRIMARY KEY (compass_sk)
)
USING DELTA
COMMENT '16-point compass lookup dimension replacing hardcoded Python direction logic';

-- 4. Dimension: Weather Station (SCD Type 2 projected from Silver AUTO CDC)
CREATE TABLE IF NOT EXISTS weather_dw.gold.dim_station (
    station_sk BIGINT NOT NULL COMMENT 'Deterministic SK: xxhash64(station_id, effective_from)',
    station_id STRING NOT NULL COMMENT 'Station Natural Key (e.g., CZ_JESENICE)',
    station_name STRING NOT NULL,
    region STRING NOT NULL COMMENT 'Used for Unity Catalog Row-Level Security (Phase 4)',
    latitude DOUBLE COMMENT 'Protected via Unity Catalog Column Mask (Phase 4)',
    longitude DOUBLE COMMENT 'Protected via Unity Catalog Column Mask (Phase 4)',
    elevation DOUBLE,
    timezone STRING,
    effective_from TIMESTAMP NOT NULL,
    effective_to TIMESTAMP,
    is_current BOOLEAN NOT NULL,
    CONSTRAINT pk_dim_station PRIMARY KEY (station_sk)
)
USING DELTA
CLUSTER BY (station_id, region)
TBLPROPERTIES (
    'delta.enableDeletionVectors' = 'true',
    'delta.enableChangeDataFeed' = 'true'
)
COMMENT 'SCD Type 2 Weather Station Dimension with Liquid Clustering and CDF';

-- 5. Fact: Hourly Weather Forecast (Latest Forecast per Station & Forecast Hour)
CREATE TABLE IF NOT EXISTS weather_dw.gold.fact_hourly_weather_forecast (
    forecast_sk BIGINT NOT NULL COMMENT 'Deterministic SK: xxhash64(station_id, forecast_time)',
    station_sk BIGINT NOT NULL COMMENT 'Point-in-time FK to dim_station (SCD2)',
    station_id STRING NOT NULL COMMENT 'Degenerate Natural Key for fast diagnostics',
    forecast_date_key INT NOT NULL COMMENT 'FK to dim_date (YYYYMMDD)',
    hour_key INT NOT NULL COMMENT 'FK to dim_hour (0..23)',
    compass_10m_sk INT NOT NULL COMMENT 'FK to dim_compass_direction',
    forecast_time TIMESTAMP NOT NULL,
    latest_fetched_at TIMESTAMP NOT NULL,
    payload_sha256 STRING NOT NULL,
    temperature_2m DOUBLE,
    wind_speed_10m DOUBLE,
    wind_direction_10m DOUBLE,
    wind_speed_80m DOUBLE,
    wind_direction_80m DOUBLE,
    speed_shear_kmh DOUBLE,
    vector_wind_shear_kmh DOUBLE COMMENT 'Computed via vectorized Apache Arrow Pandas UDF in Silver',
    is_sw_wind_10m BOOLEAN,
    _updated_at TIMESTAMP,
    CONSTRAINT pk_fact_hourly_weather_forecast PRIMARY KEY (forecast_sk)
)
USING DELTA
CLUSTER BY (forecast_date_key, station_sk)
TBLPROPERTIES (
    'delta.enableDeletionVectors' = 'true',
    'delta.enableChangeDataFeed' = 'true'
)
COMMENT 'Latest hourly weather forecast fact; updates emit Delta CDF events for revision tracking';