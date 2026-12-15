import hashlib
import json
from datetime import datetime, timezone

import pytest

from lakehouse.bronze.reader import BRONZE_SCHEMA
from lakehouse.silver.batch import publish
from lakehouse.silver.transform import annotate, unique_valid
from lakehouse.spark_session import get_spark_session


@pytest.fixture(scope="module")
def spark():
    session = get_spark_session(app_name="test-silver", driver_memory="1g")
    try:
        yield session
    finally:
        session.stop()


def bronze(spark, source, records):
    now = datetime(2020, 1, 1, tzinfo=timezone.utc)
    rows = [(json.dumps(record) if isinstance(record, dict) else record,
             "history.jsonl", "f" * 64, i, str(i), now, source, "replay")
            for i, record in enumerate(records, 1)]
    return spark.createDataFrame(rows, BRONZE_SCHEMA)


def test_weather_versions(spark):
    weather = dict(source="open_meteo", mode="replay", grid_id="32:-6",
                   weather_hour="2017-01-01T00", temperature_2m=-0.0)
    records = [weather, dict(weather, temperature_2m=0), dict(weather, fetched_ts=100),
               dict(weather, temperature_2m=1.5), dict(weather, cloud_cover="bad"),
               dict(weather, weather_hour="2017-01-01T24")]
    checked = annotate(bronze(spark, "open_meteo", records), "weather")
    rows = unique_valid(checked, "weather").orderBy("line_no").collect()
    assert [r.line_no for r in rows] == [1, 3, 4]
    first = rows[0]
    assert json.loads(first.weather_projection)[:9] == [
        "weather-version-v1", "open_meteo", "32:-6", "2017-01-01T00:00:00Z",
        None, None, None, None, "0000000000000000"]
    assert first.weather_version_id == hashlib.sha256(first.weather_projection.encode()).hexdigest()
    assert first.measurement_units["temperature_2m"] == "°C"
    assert "visibility" not in first.vertical_references


def test_aviation_publish_twice(spark, tmp_path):
    position = dict(source="adsbexchange", mode="replay", event_id="a" * 64,
                    icao24=" 00ABCD ", callsign=" ", event_ts=100, snapshot_ts=100.125,
                    latitude=34, longitude=-6, altitude_m=500)
    records = [dict(position, latitude=95), position, dict(position, altitude_m=800), "{"]
    src, dst, bad = [str(tmp_path / name) for name in ("bronze", "silver", "invalid")]
    bronze(spark, "adsbexchange", records).write.format("delta").save(src)
    config = {"bronze": {"aviation": dict(output_path=src, source_namespace="test")},
              "silver": {"aviation": dict(output_path=dst, quarantine_path=bad)}}
    for _ in range(2):
        report = publish(spark, "aviation", config)
        assert (report["invalid"], report["duplicates"], report["unique_valid"]) == (2, 1, 1)
    row, = spark.read.format("delta").load(dst).collect()
    assert row.icao24 == "00abcd" and row.callsign is None
    assert row.baro_altitude_m == 500 and row.position_ts == row.event_ts
    assert row.snapshot_ts.microsecond == 125000
    rejected = spark.read.format("delta").load(bad).collect()
    assert len(rejected) == 2
    assert "{" in [json.loads(r.original_row_json)["raw_payload"] for r in rejected]


def test_enrichment_versions_and_boundaries(spark):
    from lakehouse.silver.enrich import enrich

    flight = dict(source="adsbexchange", mode="replay", icao24="00abcd", event_ts=3599,
                  latitude=34.2, longitude=-6.1, geo_altitude_m=11000, on_ground=False)
    cases = [{}, {"on_ground": True}, {"on_ground": None}, {"geo_altitude_m": 11001},
             {"event_ts": 3600}, {"geo_altitude_m": None}]
    positions = [dict(flight, event_id=f"{i:064x}", **case) for i, case in enumerate(cases)]
    aviation = unique_valid(annotate(bronze(spark, "adsbexchange", positions),
                                     "aviation"), "aviation")
    obs = dict(source="open_meteo", mode="replay", grid_id="34:-7", weather_hour="1970-01-01T00",
               wind_speed_250hPa=20, temperature_250hPa=-50, geopotential_height_250hPa=10000)
    records = [dict(obs, fetched_ts=1, temperature_2m=12), dict(obs, fetched_ts=2),
               dict(obs, fetched_ts=2, wind_speed_250hPa=25), dict(obs, temperature_2m=30)]
    weather = annotate(bronze(spark, "open_meteo", records), "weather")
    latest = max(weather.filter("line_no IN (2, 3)").collect(), key=lambda r: r.weather_version_id)
    rows = enrich(aviation, weather, "open_meteo", 1000).orderBy("line_no").collect()
    assert len(rows) == len(cases)
    assert rows[0].grid_id == "34:-7" and rows[0].weather_version_id == latest.weather_version_id
    assert rows[0].weather_altitude_gap_m == 1000 and rows[0].weather_upper_match
    assert rows[0].wind_at_altitude == latest.wind_speed_250hPa
    assert all(r.weather_surface_match is False for r in rows)
    assert all(r.weather_upper_match is False and r.wind_at_altitude is None for r in rows[1:])
    assert rows[4].weather_version_id is None and rows[5].weather_altitude_gap_m is None
    with pytest.raises(ValueError, match="Tolérance"):
        enrich(aviation, weather, "open_meteo", -1)
