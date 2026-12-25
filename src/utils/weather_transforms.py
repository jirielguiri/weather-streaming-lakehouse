"""Pure-Python meteorological & ingestion helpers for unit testing and reuse."""

from __future__ import annotations

import hashlib
import json
import math
from typing import Any

COMPASS_16 = (
    "N", "NNE", "NE", "ENE",
    "E", "ESE", "SE", "SSE",
    "S", "SSW", "SW", "WSW",
    "W", "WNW", "NW", "NNW",
)


def compute_hourly_sha256(hourly_payload: dict[str, Any]) -> str:
    """Deterministic SHA-256 hash over an Open-Meteo `hourly` payload."""
    canonical = json.dumps(hourly_payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def compass_bucket_index(degrees: float) -> int:
    """Map wind direction in degrees [0, 360] to 16-point compass index (0..15)."""
    if not (0.0 <= degrees <= 360.0):
        raise ValueError(f"Wind direction out of range [0, 360]: {degrees}")
    return int(math.floor((degrees + 11.25) / 22.5)) % 16


def degrees_to_compass_code(degrees: float) -> str:
    """Return 16-point compass code (e.g., 'N', 'SW') for a wind angle."""
    return COMPASS_16[compass_bucket_index(degrees)]


def is_sw_wind(degrees: float) -> bool:
    """True if wind direction falls in the South-to-West sector [180, 270]."""
    return 180.0 <= degrees <= 270.0


def calc_vector_wind_shear_kmh(
    speed_10m: float,
    dir_10m: float,
    speed_80m: float,
    dir_80m: float,
) -> float:
    """2D vector wind-shear magnitude (km/h) between 10m and 80m altitudes."""
    rad_10 = math.radians(dir_10m)
    rad_80 = math.radians(dir_80m)
    u10, v10 = -speed_10m * math.sin(rad_10), -speed_10m * math.cos(rad_10)
    u80, v80 = -speed_80m * math.sin(rad_80), -speed_80m * math.cos(rad_80)
    return round(math.hypot(u80 - u10, v80 - v10), 2)


def is_valid_telemetry_row(row: dict[str, Any]) -> bool:
    """Mirror of Silver Lakeflow DQ expectations for fast local validation."""
    if not row.get("station_id") or not row.get("forecast_time"):
        return False
    if row.get("_rescued_data") is not None:
        return False
    try:
        temp = float(row["temperature_2m"])
        ws10 = float(row["wind_speed_10m"])
        wd10 = float(row["wind_direction_10m"])
        ws80 = float(row["wind_speed_80m"])
        wd80 = float(row["wind_direction_80m"])
    except (KeyError, TypeError, ValueError):
        return False

    return (
        -60.0 <= temp <= 60.0
        and 0.0 <= ws10 <= 300.0
        and 0.0 <= ws80 <= 300.0
        and 0.0 <= wd10 <= 360.0
        and 0.0 <= wd80 <= 360.0
    )