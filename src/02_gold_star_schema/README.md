# Phase 3 run order

After syncing the Git folder, use one run at a time in Databricks Free Edition.

1. Check that the weather_bronze_to_silver_sdp pipeline uses the synced
   src/01_sdp_bronze_silver/bronze_to_silver_sdp.py. Run the pipeline after ingestion.
2. Run all cells of 01_gold.sql on serverless compute. This creates the four
   dimensions and merges the latest accepted station-hour into the current fact.
3. Run all cells of ../03_streaming_and_cdf/02_streaming_and_cdf.py on serverless
   notebook compute. Both AvailableNow queries finish after processing their backlog.
   Keep the two checkpoint directories across runs.

## Reading the results

The date and hour keys preserve the Europe/Berlin wall-clock labels in Silver.
Use UTC sessions for parsing these labels consistently with the default pipeline.
The source has no offset on each hour, so repeated autumn hours cannot be distinguished.
The station surrogate key uses the SCD2 version at fetch time, including the start
and excluding the end. Missing station versions fail the fact write.

The revisions table captures the initial Gold insert and subsequent update images.
Compare consecutive commit versions for a station and forecast_time to see what
changed. The payload hash covers the whole day. A new version can leave individual
hourly measurements unchanged. Multiple Silver arrivals before one Gold run collapse
to the latest. Run Gold after each ingestion to publish each accepted poll.

Wind windows advance hourly and include their start but exclude their end.
Filter hours_present = 3 for complete windows. The stream recomputes affected
windows against current facts. This assumes the fact writer only inserts and updates.

## Recovery limits

The highest forecast hour in a daily payload can be 23 hours ahead of the first.
The 48-hour watermark allows same-day revisions and an extra day of overlap.
Increasing it cannot restore previously discarded rows. Historical corrections
outside the watermark may need batch recomputation of affected windows.
The first CDF read expects version 0 of the newly created fact to remain available.
Start both consumers promptly and preserve their checkpoints. If history expires,
rebuild a current baseline and recover missing versions from archived data if available.
