# ==============================================================================
# Phase 2: Bronze Auto Loader -> Silver Lakeflow Declarative Pipeline (@dp)
# Target Catalog: weather_dw | Default Target Schema: silver
# Multi-Schema Routing: bronze.raw_weather_forecasts -> silver.*
# ==============================================================================

import numpy as np
import pandas as pd
from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_FORECASTS_PATH = "/Volumes/weather_dw/bronze/landing/forecasts"


# ------------------------------------------------------------------------------
# Vectorized Apache Arrow Pandas UDF (Certification Showcase)
# Computes 2D vector wind-shear magnitude (km/h) between 10m and 80m altitudes.
# Native Catalyst expressions handle simple rules; Pandas UDF handles NumPy math.
# ------------------------------------------------------------------------------
@F.pandas_udf("double")
def vector_wind_shear_kmh(
    speed_10m: pd.Series,
    dir_10m: pd.Series,
    speed_80m: pd.Series,
    dir_80m: pd.Series,
) -> pd.Series:
    rad_10 = np.deg2rad(dir_10m.astype(float))
    rad_80 = np.deg2rad(dir_80m.astype(float))
    u10, v10 = -speed_10m * np.sin(rad_10), -speed_10m * np.cos(rad_10)
    u80, v80 = -speed_80m * np.sin(rad_80), -speed_80m * np.cos(rad_80)
    return pd.Series(np.round(np.hypot(u80 - u10, v80 - v10), 2))


# ==============================================================================
# 1. BRONZE LAYER — Incremental Auto Loader Ingestion (weather_dw.bronze)
# ==============================================================================
@dp.table(
    name="bronze.raw_weather_forecasts",
    comment="Raw single-line Open-Meteo NDJSON payloads ingested via Auto Loader",
    table_properties={"quality": "bronze"},
)
def bronze_raw_weather_forecasts():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("rescuedDataColumn", "_rescued_data")
        .option("pathGlobFilter", "*.json")
        .load(LANDING_FORECASTS_PATH)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


# ==============================================================================
# 2. SILVER STAGING VIEW — Distributed arrays_zip + explode (Replaces Python Loop)
# ==============================================================================
@dp.temporary_view(
    name="silver_exploded_forecasts_v",
    comment="Flattens nested Open-Meteo hourly arrays into typed hourly observations",
)
def silver_exploded_forecasts_v():
    raw_df = spark.readStream.table("bronze.raw_weather_forecasts")

    zipped_df = raw_df.withColumn(
        "obs",
        F.explode(
            F.arrays_zip(
                F.col("hourly.time").alias("forecast_time_str"),
                F.col("hourly.temperature_2m").alias("temperature_2m"),
                F.col("hourly.wind_speed_10m").alias("wind_speed_10m"),
                F.col("hourly.wind_direction_10m").alias("wind_direction_10m"),
                F.col("hourly.wind_speed_80m").alias("wind_speed_80m"),
                F.col("hourly.wind_direction_80m").alias("wind_direction_80m"),
            )
        ),
    )

    return zipped_df.select(
        F.col("station_id").cast("string").alias("station_id"),
        F.col("station_name").cast("string").alias("station_name"),
        F.col("region").cast("string").alias("region"),
        F.to_timestamp("fetched_at").alias("fetched_at"),
        F.col("payload_sha256").cast("string").alias("payload_sha256"),
        F.to_timestamp(F.col("obs.forecast_time_str"), "yyyy-MM-dd'T'HH:mm").alias("forecast_time"),
        F.col("obs.temperature_2m").cast("double").alias("temperature_2m"),
        F.col("obs.wind_speed_10m").cast("double").alias("wind_speed_10m"),
        F.col("obs.wind_direction_10m").cast("double").alias("wind_direction_10m"),
        F.col("obs.wind_speed_80m").cast("double").alias("wind_speed_80m"),
        F.col("obs.wind_direction_80m").cast("double").alias("wind_direction_80m"),
        F.col("_rescued_data"),
        F.col("_source_file"),
        F.col("_ingested_at"),
    )


# ==============================================================================
# 3. SILVER TELEMETRY — DQ Expectations, Watermark Dedup, & Vectorized Pandas UDF
# ==============================================================================
DQ_RULES = {
    "valid_station_and_time": "station_id IS NOT NULL AND forecast_time IS NOT NULL",
    "valid_wind_direction_10m": "wind_direction_10m BETWEEN 0 AND 360",
    "valid_wind_direction_80m": "wind_direction_80m BETWEEN 0 AND 360",
    "valid_wind_speed_10m": "wind_speed_10m >= 0 AND wind_speed_10m <= 300",
    "valid_wind_speed_80m": "wind_speed_80m >= 0 AND wind_speed_80m <= 300",
    "valid_temperature_2m": "temperature_2m BETWEEN -60 AND 60",
    "no_rescued_data": "_rescued_data IS NULL",
}


@dp.table(
    name="hourly_weather_telemetry",
    comment="Validated, watermark-deduplicated hourly weather forecasts with wind shear metrics",
    table_properties={"quality": "silver"},
)
@dp.expect_all_or_drop(DQ_RULES)
def silver_hourly_weather_telemetry():
    return (
        spark.readStream.table("silver_exploded_forecasts_v")
        # Intentionally over-engineered for interview walkthrough:
        # Bounds RocksDB state memory; forecast_time must be in dedup keys for state eviction.
        # Including payload_sha256 drops exact duplicate deliveries while keeping true revisions.
        .withWatermark("forecast_time", "48 hours")  # Each poll revises a full local day.
        .dropDuplicates(["station_id", "forecast_time", "payload_sha256"])
        # Native Spark SQL derivations (preferred over Python UDFs for simple logic)
        .withColumn("speed_shear_kmh", F.round(F.col("wind_speed_80m") - F.col("wind_speed_10m"), 2))
        .withColumn(
            "is_sw_wind_10m",
            (F.col("wind_direction_10m") >= 180.0) & (F.col("wind_direction_10m") <= 270.0),
        )
        # 16-point compass bucket index (0..15) for joining Gold dim_compass_direction
        .withColumn(
            "compass_10m_idx",
            (F.round(F.col("wind_direction_10m") / F.lit(22.5)).cast("int") % F.lit(16)),
        )
        # Vectorized Pandas UDF showcase for 2D vector wind shear
        .withColumn(
            "vector_wind_shear_kmh",
            vector_wind_shear_kmh(
                F.col("wind_speed_10m"),
                F.col("wind_direction_10m"),
                F.col("wind_speed_80m"),
                F.col("wind_direction_80m"),
            ),
        )
    )


# ==============================================================================
# 4. SILVER QUARANTINE — Audit Stream for Dropped / Malformed Observations
# ==============================================================================
@dp.table(
    name="quarantine_weather_events",
    comment="Quarantined hourly observations failing Silver DQ rules or carrying _rescued_data",
    table_properties={"quality": "silver_quarantine"},
)
def silver_quarantine_weather_events():
    invalid_condition = (
        F.col("station_id").isNull()
        | F.col("forecast_time").isNull()
        | ~F.col("wind_direction_10m").between(0, 360)
        | ~F.col("wind_direction_80m").between(0, 360)
        | ~F.col("wind_speed_10m").between(0, 300)
        | ~F.col("wind_speed_80m").between(0, 300)
        | ~F.col("temperature_2m").between(-60, 60)
        | F.col("_rescued_data").isNotNull()
    )

    reason_expr = (
        F.when(F.col("_rescued_data").isNotNull(), F.lit("RESCUED_DATA_PRESENT"))
        .when(~F.col("wind_direction_10m").between(0, 360), F.lit("INVALID_WIND_DIRECTION_10M"))
        .when(~F.col("wind_speed_10m").between(0, 300), F.lit("INVALID_WIND_SPEED_10M"))
        .when(~F.col("temperature_2m").between(-60, 60), F.lit("INVALID_TEMPERATURE_2M"))
        .otherwise(F.lit("OTHER_DQ_VIOLATION"))
    )

    return (
        spark.readStream.table("silver_exploded_forecasts_v")
        .filter(invalid_condition)
        .select(
            F.col("station_id"),
            F.col("forecast_time"),
            F.col("fetched_at"),
            reason_expr.alias("dq_violation_reason"),
            F.to_json(
                F.struct(
                    "temperature_2m",
                    "wind_speed_10m",
                    "wind_direction_10m",
                    "wind_speed_80m",
                    "wind_direction_80m",
                    "_rescued_data",
                )
            ).alias("raw_payload"),
            F.col("_source_file"),
            F.current_timestamp().alias("_quarantined_at"),
        )
    )


# ==============================================================================
# 5. SILVER STATION DIMENSION — SCD Type 2 via Lakeflow AUTO CDC
# ==============================================================================
@dp.temporary_view(
    name="silver_stations_staging_v",
    comment="Station metadata feed extracted from Bronze envelopes for SCD Type 2 tracking",
)
def silver_stations_staging_v():
    return (
        spark.readStream.table("bronze.raw_weather_forecasts")
        .filter(F.col("station_id").isNotNull() & F.col("_rescued_data").isNull())
        .select(
            F.col("station_id").cast("string").alias("station_id"),
            F.col("station_name").cast("string").alias("station_name"),
            F.col("region").cast("string").alias("region"),
            F.col("latitude").cast("double").alias("latitude"),
            F.col("longitude").cast("double").alias("longitude"),
            F.col("elevation").cast("double").alias("elevation"),
            F.col("timezone").cast("string").alias("timezone"),
            F.to_timestamp("fetched_at").alias("fetched_at"),
        )
    )


dp.create_streaming_table(
    name="dim_station_scd2",
    comment="SCD Type 2 weather station metadata managed via Lakeflow AUTO CDC",
    table_properties={"quality": "silver"},
)

dp.create_auto_cdc_flow(
    target="dim_station_scd2",
    source="silver_stations_staging_v",
    keys=["station_id"],
    sequence_by=F.col("fetched_at"),
    stored_as_scd_type=2,
    track_history_column_list=[
        "station_name",
        "region",
        "latitude",
        "longitude",
        "elevation",
        "timezone",
    ],
)