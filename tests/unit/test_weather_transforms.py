"""Unit tests for weather_transforms (run locally with `pytest`)."""

import pytest

from src.utils.weather_transforms import (
    calc_vector_wind_shear_kmh,
    compass_bucket_index,
    compute_hourly_sha256,
    degrees_to_compass_code,
    is_sw_wind,
    is_valid_telemetry_row,
)


def test_sha256_is_key_order_independent():
    p1 = {"time": ["2026-12-25T00:00"], "wind_speed_10m": [12.3]}
    p2 = {"wind_speed_10m": [12.3], "time": ["2026-12-25T00:00"]}
    p3 = {"wind_speed_10m": [12.4], "time": ["2026-12-25T00:00"]}
    assert compute_hourly_sha256(p1) == compute_hourly_sha256(p2)
    assert compute_hourly_sha256(p1) != compute_hourly_sha256(p3)


@pytest.mark.parametrize(
    "deg,expected_idx,expected_code",
    [
        (0.0, 0, "N"),
        (360.0, 0, "N"),
        (90.0, 4, "E"),
        (180.0, 8, "S"),
        (225.0, 10, "SW"),
        (270.0, 12, "W"),
        (348.75, 0, "N"),
    ],
)
def test_compass_mapping(deg, expected_idx, expected_code):
    assert compass_bucket_index(deg) == expected_idx
    assert degrees_to_compass_code(deg) == expected_code


def test_compass_rejects_out_of_range():
    with pytest.raises(ValueError):
        compass_bucket_index(410.0)
    with pytest.raises(ValueError):
        compass_bucket_index(-5.0)


@pytest.mark.parametrize("deg,expected", [(179.9, False), (180.0, True), (225.0, True), (270.0, True), (270.1, False)])
def test_sw_wind_boundaries(deg, expected):
    assert is_sw_wind(deg) is expected


def test_vector_wind_shear_same_direction_equals_speed_diff():
    # Same direction (180 deg): vector shear == |25 - 10| = 15.0 km/h
    assert calc_vector_wind_shear_kmh(10.0, 180.0, 25.0, 180.0) == 15.0


def test_vector_wind_shear_opposite_directions_adds_speeds():
    # Opposite directions (0 deg vs 180 deg): vector shear == 10 + 15 = 25.0 km/h
    assert calc_vector_wind_shear_kmh(10.0, 0.0, 15.0, 180.0) == 25.0


def test_vector_wind_shear_perpendicular_pythagorean():
    # 90 deg apart (3-4-5 triangle): sqrt(3^2 + 4^2) = 5.0 km/h
    assert calc_vector_wind_shear_kmh(3.0, 0.0, 4.0, 90.0) == 5.0


def test_telemetry_dq_validation():
    valid_row = {
        "station_id": "CZ_JESENICE",
        "forecast_time": "2026-12-25T12:00",
        "temperature_2m": 4.2,
        "wind_speed_10m": 14.5,
        "wind_direction_10m": 225.0,
        "wind_speed_80m": 22.0,
        "wind_direction_80m": 230.0,
        "_rescued_data": None,
    }
    assert is_valid_telemetry_row(valid_row) is True

    bad_angle = {**valid_row, "wind_direction_10m": 410.0}
    bad_speed = {**valid_row, "wind_speed_10m": -12.5}
    rescued = {**valid_row, "_rescued_data": '{"unexpected": "val"}'}

    assert is_valid_telemetry_row(bad_angle) is False
    assert is_valid_telemetry_row(bad_speed) is False
    assert is_valid_telemetry_row(rescued) is False