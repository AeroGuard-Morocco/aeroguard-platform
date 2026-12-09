"""Tests des annotations DQ sur les schémas cibles aviation et météo."""

from datetime import datetime, timedelta, timezone

import pytest
from pyspark.sql import functions as F

from lakehouse.dq import validate_aviation, validate_weather
from lakehouse.spark_session import get_spark_session


_HOUR = datetime(2017, 1, 1, 12, tzinfo=timezone.utc)
_AVIATION_SCHEMA = """
    source STRING, event_id STRING, mode STRING, processing_context STRING,
    icao24 STRING, event_ts TIMESTAMP, position_ts TIMESTAMP, ingest_ts TIMESTAMP,
    latitude DOUBLE, longitude DOUBLE, baro_altitude_m DOUBLE, geo_altitude_m DOUBLE,
    snapshot_ts TIMESTAMP, weather_surface_match BOOLEAN
"""
_WEATHER_SCHEMA = """
    source STRING, grid_id STRING, weather_hour TIMESTAMP, processing_context STRING,
    ingest_ts TIMESTAMP, weather_version_id STRING, measurement_units MAP<STRING, STRING>,
    vertical_references MAP<STRING, STRING>, temperature_2m DOUBLE, wind_speed_250hPa DOUBLE
"""


@pytest.fixture(scope="module")
def spark():
    session = get_spark_session(app_name="test-dq-rules", driver_memory="1g")
    try:
        yield session
    finally:
        session.stop()


def _aviation(**overrides):
    return {
        "source": "adsbexchange",
        "event_id": "a" * 64,
        "mode": "replay",
        "processing_context": "batch",
        "icao24": "020026",
        "event_ts": _HOUR,
        "position_ts": _HOUR,
        "ingest_ts": _HOUR,
        "latitude": 34.0,
        "longitude": -6.0,
        **overrides,
    }


def _weather(**overrides):
    return {
        "source": "open_meteo",
        "grid_id": "32:-6",
        "weather_hour": _HOUR,
        "processing_context": "replay",
        "ingest_ts": _HOUR,
        "weather_version_id": "b" * 64,
        "measurement_units": {},
        "vertical_references": {},
        "temperature_2m": 14.4,
        **overrides,
    }


def test_aviation_accepts_universal_boundaries_and_nullable_fields(spark):
    rows = [
        _aviation(latitude=-90.0, longitude=180.0, baro_altitude_m=-18.0),
        _aviation(latitude=90.0, longitude=-180.0, processing_context="replay"),
        _aviation(source="opensky", mode="live", processing_context="live"),
    ]
    result = validate_aviation(spark.createDataFrame(rows, _AVIATION_SCHEMA)).collect()
    assert len(result) == len(rows)
    assert all(row.dq_passed and row.dq_errors == row.dq_warnings == [] for row in result)
    assert sorted(row.baro_altitude_m for row in result if row.baro_altitude_m is not None) == [-18.0]


def test_aviation_flags_invalid_coordinates_identity_and_context(spark):
    rows = [
        _aviation(icao24="02Z026", latitude=90.01, longitude=-180.01),
        _aviation(icao24="020026\n", latitude=float("nan"), longitude=float("-inf")),
        _aviation(source=" \t ", event_id="invalid", processing_context="unknown"),
    ]
    result = validate_aviation(spark.createDataFrame(rows, _AVIATION_SCHEMA)).collect()
    issues = {frozenset(row.dq_errors) for row in result}
    assert len(result) == 3
    assert not any(row.dq_passed for row in result)
    assert issues == {
        frozenset({"icao24:invalid_value", "latitude:invalid_value", "longitude:invalid_value"}),
        frozenset({"icao24:invalid_value", "latitude:non_finite", "longitude:non_finite"}),
        frozenset({"source:blank", "event_id:invalid_value", "processing_context:invalid_value"}),
    }


def test_aviation_flags_missing_columns_null_keys_and_incorrect_types(spark):
    df = spark.createDataFrame(
        [_aviation(source=None, position_ts=None)], _AVIATION_SCHEMA
    ).drop("event_id").withColumns({
        "event_ts": F.lit("not a timestamp"),
        "longitude": F.lit("-6.0"),
    })
    row = validate_aviation(df).first()
    assert not row.dq_passed
    assert set(row.dq_errors) == {
        "source:null", "event_id:missing_column", "position_ts:null",
        "event_ts:invalid_type", "longitude:invalid_type",
    }
    assert row.longitude == "-6.0"


def test_aviation_warns_without_rejecting_a_position(spark):
    df = spark.createDataFrame([
        _aviation(
            geo_altitude_m=float("inf"),
            weather_surface_match=False,
            snapshot_ts=_HOUR - timedelta(seconds=1),
        ),
    ], _AVIATION_SCHEMA)
    row = validate_aviation(df).first()
    assert row.dq_passed and row.dq_errors == []
    assert set(row.dq_warnings) == {
        "geo_altitude_m:non_finite", "weather_surface_unavailable", "snapshot_before_position",
    }


def test_weather_preserves_multiple_versions_and_null_measurements(spark):
    df = spark.createDataFrame([
        _weather(),
        _weather(weather_version_id="c" * 64, temperature_2m=None),
        _weather(weather_version_id="d" * 64, wind_speed_250hPa=float("-inf")),
    ], _WEATHER_SCHEMA)
    result = {row.weather_version_id: row for row in validate_weather(df).collect()}
    assert len(result) == 3
    assert all(row.dq_passed and row.dq_errors == [] for row in result.values())
    assert result["b" * 64].dq_warnings == []
    assert result["c" * 64].temperature_2m is None
    assert result["c" * 64].dq_warnings == ["weather_measurements_missing"]
    assert result["d" * 64].dq_warnings == ["wind_speed_250hPa:non_finite"]


def test_weather_flags_invalid_key_and_subhour_timestamp(spark):
    df = spark.createDataFrame([
        _weather(
            grid_id="32,-6",
            weather_version_id="bad",
            weather_hour=_HOUR + timedelta(microseconds=1),
        ),
    ], _WEATHER_SCHEMA)
    row = validate_weather(df).first()
    assert not row.dq_passed
    assert set(row.dq_errors) == {
        "grid_id:invalid_value", "weather_version_id:invalid_value", "weather_hour:invalid_value",
    }


def test_weather_flags_missing_keys_and_rejects_implicit_casts(spark):
    df = spark.createDataFrame([_weather(grid_id=None)], _WEATHER_SCHEMA).drop(
        "weather_version_id"
    ).withColumns({
        "weather_hour": F.lit("2017-01-01T12"),
        "relative_humidity_2m": F.lit(67.5),
        "fetched_ts": F.lit(None),
    })
    row = validate_weather(df).first()
    assert not row.dq_passed
    assert set(row.dq_errors) == {
        "grid_id:null", "weather_version_id:missing_column",
        "weather_hour:invalid_type", "relative_humidity_2m:invalid_type",
    }
