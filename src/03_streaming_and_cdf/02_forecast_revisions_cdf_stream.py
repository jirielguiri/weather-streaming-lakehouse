# Databricks notebook source
# ==============================================================================
# Phase 3B-2: Delta Change Data Feed (CDF) Forecast-Drift Audit Stream
# Pattern: readChangeFeed=true + preimage/postimage delta + trigger(availableNow=True)
# Reads:   weather_dw.gold.fact_hourly_weather_forecast (CDF enabled)
# Writes:  weather_dw.gold.fact_forecast_revisions
# ==============================================================================

from pyspark.sql import DataFrame, functions as F

SOURCE_TABLE = "weather_dw.gold.fact_hourly_weather_forecast"
TARGET_TABLE = "weather_dw.gold.fact_forecast_revisions"
CHECKPOINT_PATH = "/Volumes/weather_dw/bronze/landing/_checkpoints/forecast_revisions_cdf"

# COMMAND ----------

# ------------------------------------------------------------------------------
# 1. Ensure Target Gold CDF Audit Table Exists
# ------------------------------------------------------------------------------
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
    revision_sk BIGINT NOT NULL COMMENT 'Deterministic SK: xxhash64(forecast_sk, commit_version, change_type)',
    forecast_sk BIGINT NOT NULL,
    station_id STRING NOT NULL,
    forecast_time TIMESTAMP NOT NULL,
    change_type STRING NOT NULL COMMENT 'insert, update_postimage, or delete',
    commit_version BIGINT NOT NULL,
    commit_timestamp TIMESTAMP NOT NULL,
    latest_fetched_at TIMESTAMP,
    prev_temperature_2m DOUBLE,
    new_temperature_2m DOUBLE,
    temp_delta_c DOUBLE COMMENT 'new_temperature_2m - prev_temperature_2m on revisions',
    prev_wind_speed_10m DOUBLE,
    new_wind_speed_10m DOUBLE,
    wind_speed_delta_kmh DOUBLE COMMENT 'new_wind_speed_10m - prev_wind_speed_10m on revisions',
    new_wind_direction_10m DOUBLE,
    new_vector_wind_shear_kmh DOUBLE,
    _processed_at TIMESTAMP,
    CONSTRAINT pk_fact_forecast_revisions PRIMARY KEY (revision_sk)
)
USING DELTA
CLUSTER BY (station_id, forecast_time)
TBLPROPERTIES (
    'delta.enableDeletionVectors' = 'true'
)
COMMENT 'Audit log of weather forecast inserts and hourly model revisions captured via Delta CDF'
""")

# COMMAND ----------

# ------------------------------------------------------------------------------
# 2. Pair update_preimage & update_postimage Inside foreachBatch for Drift Deltas
# ------------------------------------------------------------------------------
def upsert_forecast_revisions(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.isEmpty():
        print(f"[Batch {batch_id}] No new CDF events.")
        return

    batch_spark = batch_df.sparkSession

    events_df = batch_df.filter(F.col("_change_type") != "update_preimage").alias("e")
    pre_df = (
        batch_df.filter(F.col("_change_type") == "update_preimage")
        .select(
            F.col("forecast_sk"),
            F.col("_commit_version"),
            F.col("temperature_2m").alias("prev_temperature_2m"),
            F.col("wind_speed_10m").alias("prev_wind_speed_10m"),
        )
        .alias("p")
    )

    staged_df = (
        events_df.join(
            pre_df,
            (F.col("e.forecast_sk") == F.col("p.forecast_sk"))
            & (F.col("e._commit_version") == F.col("p._commit_version")),
            how="left",
        )
        .select(
            F.xxhash64("e.forecast_sk", "e._commit_version", "e._change_type").alias("revision_sk"),
            F.col("e.forecast_sk"),
            F.col("e.station_id"),
            F.col("e.forecast_time"),
            F.col("e._change_type").alias("change_type"),
            F.col("e._commit_version").alias("commit_version"),
            F.col("e._commit_timestamp").alias("commit_timestamp"),
            F.col("e.latest_fetched_at"),
            F.col("p.prev_temperature_2m"),
            F.col("e.temperature_2m").alias("new_temperature_2m"),
            F.round(F.col("e.temperature_2m") - F.col("p.prev_temperature_2m"), 2).alias("temp_delta_c"),
            F.col("p.prev_wind_speed_10m"),
            F.col("e.wind_speed_10m").alias("new_wind_speed_10m"),
            F.round(F.col("e.wind_speed_10m") - F.col("p.prev_wind_speed_10m"), 2).alias("wind_speed_delta_kmh"),
            F.col("e.wind_direction_10m").alias("new_wind_direction_10m"),
            F.col("e.vector_wind_shear_kmh").alias("new_vector_wind_shear_kmh"),
            F.current_timestamp().alias("_processed_at"),
        )
    )

    staged_df.createOrReplaceTempView("staged_cdf_revisions_v")

    batch_spark.sql(f"""
        MERGE INTO {TARGET_TABLE} AS tgt
        USING staged_cdf_revisions_v AS src
        ON tgt.revision_sk = src.revision_sk
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    print(f"[Batch {batch_id}] Merged {staged_df.count()} CDF revision events into {TARGET_TABLE}.")


# COMMAND ----------

# ------------------------------------------------------------------------------
# 3. Stream Delta Change Data Feed Incrementally (availableNow=True)
# ------------------------------------------------------------------------------
cdf_stream = (
    spark.readStream.format("delta")
    .option("readChangeFeed", "true")
    .table(SOURCE_TABLE)
)

query = (
    cdf_stream.writeStream
    .foreachBatch(upsert_forecast_revisions)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(availableNow=True)
    .start()
)
query.awaitTermination()

print(f"\nTotal rows in {TARGET_TABLE}: {spark.table(TARGET_TABLE).count()}")