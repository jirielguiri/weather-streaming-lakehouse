# Databricks notebook source
# ==============================================================================
# Phase 3B-1: Stateful 3-Hour Sliding Wind Window Stream
# Pattern: withWatermark + sliding window() + trigger(availableNow=True) + foreachBatch MERGE
# Reads:   weather_dw.silver.hourly_weather_telemetry (Streaming Table)
# Writes:  weather_dw.gold.agg_rolling_wind_windows
# ==============================================================================

from pyspark.sql import DataFrame, functions as F

SOURCE_TABLE = "weather_dw.silver.hourly_weather_telemetry"
TARGET_TABLE = "weather_dw.gold.agg_rolling_wind_windows"
CHECKPOINT_PATH = "/Volumes/weather_dw/bronze/landing/_checkpoints/rolling_wind_windows"

# COMMAND ----------

# ------------------------------------------------------------------------------
# 1. Ensure Target Gold Aggregation Table Exists
# ------------------------------------------------------------------------------
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
    window_sk BIGINT NOT NULL COMMENT 'Deterministic SK: xxhash64(station_id, window_start, window_end)',
    station_id STRING NOT NULL,
    station_name STRING,
    region STRING,
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    obs_count BIGINT,
    avg_temp_2m DOUBLE,
    avg_wind_speed_10m DOUBLE,
    max_wind_speed_10m DOUBLE,
    max_vector_shear_kmh DOUBLE,
    sw_wind_hours BIGINT COMMENT 'Number of hours in the 3h window with S-W wind (180..270 deg)',
    wind_advisory_flag BOOLEAN COMMENT 'True if max 10m wind >= 25 km/h or >= 2 S-W wind hours',
    _updated_at TIMESTAMP,
    CONSTRAINT pk_agg_rolling_wind_windows PRIMARY KEY (window_sk)
)
USING DELTA
CLUSTER BY (station_id, window_start)
TBLPROPERTIES (
    'delta.enableDeletionVectors' = 'true'
)
COMMENT 'Stateful 3-hour sliding window wind & shear aggregates per station'
""")

# COMMAND ----------

# ------------------------------------------------------------------------------
# 2. Idempotent foreachBatch Upsert into Gold
# ------------------------------------------------------------------------------
def upsert_wind_windows(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.isEmpty():
        print(f"[Batch {batch_id}] No new window updates.")
        return

    batch_spark = batch_df.sparkSession
    staged_df = batch_df.select(
        F.xxhash64("station_id", "window_start", "window_end").alias("window_sk"),
        "station_id",
        "station_name",
        "region",
        "window_start",
        "window_end",
        "obs_count",
        "avg_temp_2m",
        "avg_wind_speed_10m",
        "max_wind_speed_10m",
        "max_vector_shear_kmh",
        "sw_wind_hours",
        "wind_advisory_flag",
        F.current_timestamp().alias("_updated_at"),
    )

    staged_df.createOrReplaceTempView("staged_wind_windows_v")

    batch_spark.sql(f"""
        MERGE INTO {TARGET_TABLE} AS tgt
        USING staged_wind_windows_v AS src
        ON tgt.window_sk = src.window_sk
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    print(f"[Batch {batch_id}] Merged {staged_df.count()} rolling 3h window rows into {TARGET_TABLE}.")


# COMMAND ----------

# ------------------------------------------------------------------------------
# 3. Execute Stateful Structured Stream (availableNow=True for Batch Cost Efficiency)
# ------------------------------------------------------------------------------
telemetry_stream = spark.readStream.table(SOURCE_TABLE)

rolling_windows_df = (
    telemetry_stream
    # Intentionally over-engineered for interview walkthrough:
    # Bounds RocksDB state-store memory for late-arriving telemetry events.
    .withWatermark("forecast_time", "2 hours")
    .groupBy(
        F.col("station_id"),
        F.col("station_name"),
        F.col("region"),
        F.window(F.col("forecast_time"), "3 hours", "1 hour").alias("w"),
    )
    .agg(
        F.count("*").alias("obs_count"),
        F.round(F.avg("temperature_2m"), 2).alias("avg_temp_2m"),
        F.round(F.avg("wind_speed_10m"), 2).alias("avg_wind_speed_10m"),
        F.round(F.max("wind_speed_10m"), 2).alias("max_wind_speed_10m"),
        F.round(F.max("vector_wind_shear_kmh"), 2).alias("max_vector_shear_kmh"),
        F.sum(F.when(F.col("is_sw_wind_10m"), F.lit(1)).otherwise(F.lit(0))).alias("sw_wind_hours"),
    )
    .select(
        "station_id",
        "station_name",
        "region",
        F.col("w.start").alias("window_start"),
        F.col("w.end").alias("window_end"),
        "obs_count",
        "avg_temp_2m",
        "avg_wind_speed_10m",
        "max_wind_speed_10m",
        "max_vector_shear_kmh",
        "sw_wind_hours",
        ((F.col("max_wind_speed_10m") >= 25.0) | (F.col("sw_wind_hours") >= 2)).alias("wind_advisory_flag"),
    )
)

query = (
    rolling_windows_df.writeStream
    .outputMode("update")
    .foreachBatch(upsert_wind_windows)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(availableNow=True)
    .start()
)
query.awaitTermination()

print(f"\nTotal rows in {TARGET_TABLE}: {spark.table(TARGET_TABLE).count()}")
