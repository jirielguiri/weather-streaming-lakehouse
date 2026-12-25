# Databricks notebook source
# Run after 01_gold.sql. Schedule a single writer per checkpoint.
from delta.tables import DeltaTable
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")
FACT = "weather_dw.gold.fact_hourly_weather_forecast"
CHECKPOINTS = "/Volumes/weather_dw/bronze/landing/_checkpoints/gold"

# Start at creation on first run to include revisions before the first consumer run.
# Subsequent runs resume from each query's own checkpoint.
changes = (
    spark.readStream.option("readChangeFeed", "true")
    .option("startingVersion", 0)
    .table(FACT)
    .where("_change_type IN ('insert', 'update_postimage')")
)

# COMMAND ----------

# Keep the initial image as the baseline. Each later image is one published
# station-hour version, including changes to lineage or dimension keys.
spark.sql("""
CREATE TABLE IF NOT EXISTS weather_dw.gold.fact_forecast_revisions
USING DELTA AS
SELECT *, CAST(NULL AS BIGINT) AS commit_version,
       CAST(NULL AS TIMESTAMP) AS committed_at, CAST(NULL AS STRING) AS change_type
FROM weather_dw.gold.fact_hourly_weather_forecast WHERE false
""")


def merge_versions(batch, batch_id):
    versions = (
        batch.withColumnRenamed("_commit_version", "commit_version")
        .withColumnRenamed("_commit_timestamp", "committed_at")
        .withColumnRenamed("_change_type", "change_type")
    )
    target = DeltaTable.forName(batch.sparkSession, "weather_dw.gold.fact_forecast_revisions")
    (
        target.alias("t")
        .merge(versions.alias("s"), """
            t.station_id = s.station_id AND t.forecast_time = s.forecast_time
            AND t.commit_version = s.commit_version
        """)
        .whenNotMatchedInsertAll()
        .execute()
    )


(
    changes.writeStream.foreachBatch(merge_versions)
    .option("checkpointLocation", f"{CHECKPOINTS}/forecast_revisions_v1")
    .trigger(availableNow=True)
    .start()
    .awaitTermination()
)

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS weather_dw.gold.agg_rolling_wind_windows (
    station_id STRING, window_start TIMESTAMP, window_end TIMESTAMP,
    hours_present BIGINT, avg_wind_10m_kmh DOUBLE, max_wind_10m_kmh DOUBLE,
    avg_wind_80m_kmh DOUBLE, avg_vector_shear_kmh DOUBLE
) USING DELTA
""")

# One poll covers a full local day. Allow two days for overlapping deliveries.
# Update mode also emits partial windows at the edges of the forecast horizon.
affected = (
    changes.withWatermark("forecast_time", "48 hours")
    .groupBy("station_id", F.window("forecast_time", "3 hours", "1 hour"))
    .count()
    .select("station_id", F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"))
)


def merge_windows(batch, batch_id):
    # The streaming count identifies changed windows. Average current facts
    # so that repeated forecasts of the same hour do not overweight it.
    session = batch.sparkSession
    facts = session.table("weather_dw.gold.fact_hourly_weather_forecast")
    metrics = (
        batch.join(facts, "station_id")
        .where("forecast_time >= window_start AND forecast_time < window_end")
        .groupBy("station_id", "window_start", "window_end")
        .agg(
            F.count("*").alias("hours_present"),
            F.avg("wind_speed_10m").alias("avg_wind_10m_kmh"),
            F.max("wind_speed_10m").alias("max_wind_10m_kmh"),
            F.avg("wind_speed_80m").alias("avg_wind_80m_kmh"),
            F.avg("vector_wind_shear_kmh").alias("avg_vector_shear_kmh"),
        )
    )
    target = DeltaTable.forName(session, "weather_dw.gold.agg_rolling_wind_windows")
    (
        target.alias("t")
        .merge(metrics.alias("s"), """
            t.station_id = s.station_id AND t.window_start = s.window_start
            AND t.window_end = s.window_end
        """)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


(
    affected.writeStream.outputMode("update")
    .foreachBatch(merge_windows)
    .option("checkpointLocation", f"{CHECKPOINTS}/rolling_wind_v1")
    .trigger(availableNow=True)
    .start()
    .awaitTermination()
)
