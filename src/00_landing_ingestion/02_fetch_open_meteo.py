# Databricks notebook source
# ==============================================================================
# Task 1: Hourly Open-Meteo Forecast Extractor -> Unity Catalog Managed Volume
# Pattern: SHA-256 change detection + NDJSON landing + Workflow taskValues handoff
# ==============================================================================

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
import requests

# ------------------------------------------------------------------------------
# 1. Runtime Parameters (Databricks Widgets — overridable by Job parameters)
# ------------------------------------------------------------------------------
dbutils.widgets.dropdown("force_download", "false", ["true", "false"], "Force Download (Ignore Hash)")
dbutils.widgets.dropdown("inject_anomalies", "false", ["true", "false"], "Inject DQ Test Anomalies")

FORCE_DOWNLOAD = dbutils.widgets.get("force_download").lower() == "true"
INJECT_ANOMALIES = dbutils.widgets.get("inject_anomalies").lower() == "true"

VOLUME_ROOT = Path("/Volumes/weather_dw/bronze/landing")
FORECASTS_DIR = VOLUME_ROOT / "forecasts"
STATE_FILE = VOLUME_ROOT / "_state" / "last_hashes.json"

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
HOURLY_VARS = (
    "temperature_2m,"
    "wind_direction_10m,wind_direction_80m,"
    "wind_speed_10m,wind_speed_80m"
)

STATIONS = [
    {
        "station_id": "CZ_JESENICE",
        "station_name": "Jesenice u Prahy",
        "region": "CENTRAL_BOHEMIA",
        "latitude": 49.9748,
        "longitude": 14.5250,
    },
    {
        "station_id": "CZ_BRNO",
        "station_name": "Brno",
        "region": "SOUTH_MORAVIA",
        "latitude": 49.1951,
        "longitude": 16.6068,
    },
    {
        "station_id": "CZ_OSTRAVA",
        "station_name": "Ostrava",
        "region": "MORAVIA_SILESIA",
        "latitude": 49.8209,
        "longitude": 18.2625,
    },
]

# COMMAND ----------

# ------------------------------------------------------------------------------
# 2. Helper Functions: Fetch, Hash, & Load/Save State in UC Volume
# ------------------------------------------------------------------------------
def load_last_hashes(state_path: Path) -> dict:
    if state_path.exists():
        return json.loads(state_path.read_text(encoding="utf-8"))
    return {}


def save_last_hashes(state_path: Path, hashes: dict) -> None:
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(json.dumps(hashes, indent=2), encoding="utf-8")


def fetch_station_forecast(station: dict) -> dict:
    params = {
        "latitude": station["latitude"],
        "longitude": station["longitude"],
        "hourly": HOURLY_VARS,
        "timezone": "Europe/Berlin",
        "forecast_days": 1,
    }
    resp = requests.get(OPEN_METEO_URL, params=params, timeout=20)
    resp.raise_for_status()
    return resp.json()


def hash_hourly_payload(payload: dict) -> str:
    canonical = json.dumps(payload.get("hourly", {}), sort_keys=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


# COMMAND ----------

# ------------------------------------------------------------------------------
# 3. Poll Stations, Detect Revisions, & Land Single-Line NDJSON Files
# ------------------------------------------------------------------------------
# Ensure all four standard landing subdirectories exist
for subdir in ["forecasts", "stations", "_state", "_checkpoints"]:
    (VOLUME_ROOT / subdir).mkdir(parents=True, exist_ok=True)

last_hashes = load_last_hashes(STATE_FILE)

now_utc = datetime.now(timezone.utc)
ingest_date = now_utc.strftime("%Y-%m-%d")
ts_compact = now_utc.strftime("%Y%m%dT%H%M%SZ")
fetched_at_iso = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")

target_dir = FORECASTS_DIR / f"ingest_date={ingest_date}"
target_dir.mkdir(parents=True, exist_ok=True)

files_landed = 0

for idx, station in enumerate(STATIONS):
    sid = station["station_id"]
    raw_data = fetch_station_forecast(station)

    # Optional interview-demo switch: inject bad wind angle & negative wind speed
    if INJECT_ANOMALIES and idx == 0:
        raw_data["hourly"]["wind_direction_10m"][0] = 410.0  # Violates 0..360 DQ check
        raw_data["hourly"]["wind_speed_10m"][1] = -12.5      # Violates >= 0 DQ check

    current_hash = hash_hourly_payload(raw_data)
    previous_hash = last_hashes.get(sid)

    if not FORCE_DOWNLOAD and current_hash == previous_hash:
        print(f"[SKIP]   {sid}: Forecast unchanged (sha256={current_hash[:12]}...)")
        continue

    envelope = {
        "station_id": sid,
        "station_name": station["station_name"],
        "region": station["region"],
        "fetched_at": fetched_at_iso,
        "payload_sha256": current_hash,
        "change_detected": current_hash != previous_hash,
        "latitude": raw_data.get("latitude"),
        "longitude": raw_data.get("longitude"),
        "elevation": raw_data.get("elevation"),
        "timezone": raw_data.get("timezone"),
        "hourly_units": raw_data.get("hourly_units"),
        "hourly": raw_data.get("hourly"),
    }

    out_file = target_dir / f"forecast_{sid}_{ts_compact}.json"
    # Single-line NDJSON keeps Auto Loader splittable without multiLine=true
    out_file.write_text(json.dumps(envelope, ensure_ascii=False) + "\n", encoding="utf-8")

    last_hashes[sid] = current_hash
    files_landed += 1
    print(f"[LANDED] {sid} -> {out_file} (sha256={current_hash[:12]}...)")

if files_landed > 0:
    save_last_hashes(STATE_FILE, last_hashes)

print(f"\nHourly poll finished at {fetched_at_iso}. Files landed: {files_landed}")

# Publish runtime metrics to Databricks Workflow for downstream condition_task
dbutils.jobs.taskValues.set(key="files_landed", value=int(files_landed))
dbutils.jobs.taskValues.set(key="fetched_at_utc", value=fetched_at_iso)
