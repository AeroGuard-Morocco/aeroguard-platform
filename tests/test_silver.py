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


def kafka_records(spark, topic, messages):
    from streaming.bronze import project

    return project(spark.createDataFrame(
        [(topic, 0, offset, datetime(2020, 1, 1, tzinfo=timezone.utc), 0, key, None, value)
         for offset, key, value in messages],
        """topic STRING, partition INT, offset LONG, timestamp TIMESTAMP,
           timestampType INT, key BINARY, headers ARRAY<STRUCT<key:STRING,value:BINARY>>,
           value BINARY""",
    ))


def test_replay_merge_and_quarantine(spark, tmp_path):
    import yaml
    from streaming.silver import CONFIG, process

    config = yaml.safe_load((CONFIG / "lakehouse.yaml").read_text())
    config["streaming"].update(silver_root=str(tmp_path / "silver"),
                               quarantine_root=str(tmp_path / "bad"))
    flight = json.dumps(dict(source="adsbexchange", mode="replay", event_id="a" * 64,
                             icao24="00abcd", event_ts=100, latitude=34, longitude=-6)).encode()
    topic = "test.j3.aviation.flights.replay"
    key = b"00abcd"
    first = kafka_records(spark, topic, [(1, key, flight), (2, key, flight),
                                        (3, b"wrong", flight), (4, key, None), (5, key, b"\xff")])
    process(first, "test", config)
    process(kafka_records(spark, topic, [(6, key, flight), (4, key, None)]), "test", config)
    row, = spark.read.format("delta").load(str(tmp_path / "silver/test/aviation")).collect()
    assert row.kafka_offset == 1 and row.kafka_key == key and row.processing_context == "replay"
    bad = spark.read.format("delta").load(str(tmp_path / "bad/test/aviation")).collect()
    assert len(bad) == 3
    assert any("kafka_key:mismatch" in r.dq_errors for r in bad)
    assert sum("raw_payload:invalid_json_object" in r.dq_errors for r in bad) == 2


def test_replay_rejects_forged_weather_version(spark):
    from pyspark.sql import functions as F

    obs = dict(source="open_meteo", mode="replay", grid_id="34:-7",
               weather_hour="2017-01-01T00", weather_version_id="0" * 64)
    data = kafka_records(spark, "test.j3.weather.hourly.raw",
                         [(1, b"34:-7", json.dumps(obs).encode())])
    data = data.withColumns({"source": F.lit("open_meteo"), "mode": F.lit("replay")})
    row = annotate(data, "weather", replay=True).first()
    assert not row.dq_passed and "weather_version_id:mismatch" in row.dq_errors


def test_stream_late_weather_and_older_revision(spark, tmp_path):
    import yaml
    from streaming.enrich import CONFIG, start

    config = yaml.safe_load((CONFIG / "lakehouse.yaml").read_text())
    config["streaming"].update(silver_root=str(tmp_path / "silver"),
                               enrichment_checkpoint_root=str(tmp_path / "cp"))
    root = tmp_path / "silver/test"
    flight = dict(source="adsbexchange", mode="replay", event_id="b" * 64,
                  icao24="abcd00", event_ts=100, latitude=34, longitude=-6.1,
                  geo_altitude_m=11000, on_ground=False)
    aviation = unique_valid(annotate(bronze(spark, "adsbexchange", [flight]),
                                     "aviation"), "aviation")
    aviation.write.format("delta").save(str(root / "aviation"))

    def weather(fetched, temperature):
        obs = dict(source="open_meteo", mode="replay", grid_id="34:-7",
                   weather_hour="1970-01-01T00", fetched_ts=fetched, temperature_2m=temperature,
                   wind_speed_250hPa=30, temperature_250hPa=-50, geopotential_height_250hPa=10800)
        return unique_valid(annotate(bronze(spark, "open_meteo", [obs]), "weather"), "weather")

    def run():
        start(spark, "test", config, available_now=True).awaitTermination()
        row, = spark.read.format("delta").load(str(root / "aviation_enriched")).collect()
        assert row.event_id == flight["event_id"]
        return row

    path = str(root / "weather")
    latest = weather(500, 20)
    latest.limit(0).write.format("delta").save(path)
    missing = run()
    assert missing.weather_version_id is None and not missing.weather_upper_match
    latest.write.format("delta").mode("append").save(path)
    matched = run()
    assert matched.temperature_2m == 20 and matched.weather_upper_match
    weather(400, 25).write.format("delta").mode("append").save(path)
    assert run().weather_version_id == matched.weather_version_id
    weather(600, 23).write.format("delta").mode("append").save(path)
    corrected = run()
    assert corrected.temperature_2m == 23 and corrected.weather_version_id != matched.weather_version_id
