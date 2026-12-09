"""Tests du routage DQ et de la persistance des rejets."""

import hashlib
import json

import pytest
from pyspark.sql import functions as F

from lakehouse.dq.quarantine import split_observations, write_quarantine
from lakehouse.spark_session import get_spark_session


@pytest.fixture(scope="module")
def spark():
    session = get_spark_session(app_name="test-quarantine", driver_memory="1g")
    try:
        yield session
    finally:
        session.stop()


def test_split_keeps_warnings_and_all_rejections(spark):
    rows = [
        ("clean", True, [], []),
        ("warned", True, [], ["weather_surface_unavailable"]),
        ("rejected", False, ["position_ts:null"], ["snapshot_before_position"]),
        ("missing_verdict", None, [], []),
    ]
    df = spark.createDataFrame(
        rows, "event_id STRING, dq_passed BOOLEAN, dq_errors ARRAY<STRING>, dq_warnings ARRAY<STRING>"
    )
    valid, invalid = split_observations(df)
    assert {row.event_id: row.dq_warnings for row in valid.collect()} == {
        "clean": [], "warned": ["weather_surface_unavailable"],
    }
    rejected = {row.event_id: row for row in invalid.collect()}
    assert set(rejected) == {"rejected", "missing_verdict"}
    assert rejected["rejected"].dq_errors == ["position_ts:null"]
    assert rejected["rejected"].dq_warnings == ["snapshot_before_position"]


def test_delta_quarantine_is_idempotent_and_keeps_original_values(spark, tmp_path):
    rows = [
        (None, "not numeric", "unrecognised", "aviation.flights.raw", 0, 1,
         False, ["event_id:null", "latitude:invalid_type"], ["weather_surface_unavailable"]),
        (None, "not numeric", "live", "aviation.flights.raw", 0, 2,
         False, ["event_id:null"], []),
        ("valid", "34.4", "live", "aviation.flights.raw", 0, 3, True, [], ["warning"]),
    ]
    rows.append(rows[0])
    df = spark.createDataFrame(rows, """
        event_id STRING, latitude STRING, processing_context STRING, kafka_topic STRING,
        kafka_partition INT, kafka_offset LONG, dq_passed BOOLEAN,
        dq_errors ARRAY<STRING>, dq_warnings ARRAY<STRING>
    """).withColumn("ingest_ts", F.lit("2026-12-09 12:00:00").cast("timestamp"))

    path = tmp_path / "quarantine"
    write_quarantine(df, path, processing_context="live", source_namespace="test-kafka")
    first_write = spark.read.format("delta").load(str(path)).collect()
    assert len(first_write) == 2
    retry = df.withColumn("ingest_ts", F.lit("2026-12-09 13:00:00").cast("timestamp"))
    write_quarantine(retry, path, processing_context="live", source_namespace="test-kafka")

    stored = spark.read.format("delta").load(str(path)).collect()
    assert len(stored) == len({row.quarantine_id for row in stored}) == 2
    assert {row.processing_context for row in stored} == {"live"}
    assert {row.source_namespace for row in stored} == {"test-kafka"}
    by_offset = {json.loads(row.technical_identity)["kafka_offset"]: row for row in stored}
    assert set(by_offset) == {1, 2}
    rejected = by_offset[1]
    expected_identity = json.dumps({
        "processing_context": "live",
        "source_namespace": "test-kafka",
        "technical_identity": '{"kafka_topic":"aviation.flights.raw","kafka_partition":0,"kafka_offset":1}',
    }, separators=(",", ":"))
    assert rejected.quarantine_id == hashlib.sha256(expected_identity.encode("utf-8")).hexdigest()
    assert {row.quarantine_id for row in first_write} == {row.quarantine_id for row in stored}
    assert rejected.dq_errors == ["event_id:null", "latitude:invalid_type"]
    assert rejected.dq_warnings == ["weather_surface_unavailable"]
    assert not rejected.dq_passed
    original = json.loads(rejected.original_row_json)
    assert original["event_id"] is None
    assert original["latitude"] == "not numeric"
    assert original["processing_context"] == "unrecognised"
    assert original["kafka_topic"] == "aviation.flights.raw"
    assert original["ingest_ts"] == "2026-12-09T12:00:00.000000Z"


def test_file_reject_without_event_id_keeps_batch_and_replay_distinct(spark, tmp_path):
    df = spark.createDataFrame(
        [("part.jsonl:81", "part.jsonl", False, ["event_id:missing_column"], [])],
        "file_record STRING, input_path STRING, dq_passed BOOLEAN, "
        "dq_errors ARRAY<STRING>, dq_warnings ARRAY<STRING>",
    )
    path = tmp_path / "quarantine"
    options = {"source_namespace": "test-files", "record_id_column": "file_record"}
    for context in ("batch", "batch", "replay"):
        write_quarantine(df, path, processing_context=context, **options)
    rows = spark.read.format("delta").load(str(path)).collect()
    assert len(rows) == len({row.quarantine_id for row in rows}) == 2
    assert {row.processing_context for row in rows} == {"batch", "replay"}
    assert all(json.loads(row.original_row_json)["input_path"] == "part.jsonl" for row in rows)
    assert all("event_id" not in json.loads(row.original_row_json) for row in rows)


def test_write_requires_stable_identity_and_refuses_other_delta_tables(spark, tmp_path):
    df = spark.createDataFrame(
        [(False, ["source:null"], [])],
        "dq_passed BOOLEAN, dq_errors ARRAY<STRING>, dq_warnings ARRAY<STRING>",
    )
    new_path = tmp_path / "quarantine"
    with pytest.raises(ValueError, match="identifiant technique stable"):
        write_quarantine(df, new_path, processing_context="batch", source_namespace="test")
    assert not new_path.exists()

    bronze_path = tmp_path / "bronze"
    spark.range(1).write.format("delta").save(str(bronze_path))
    with pytest.raises(ValueError, match="quarantaine dédiée"):
        write_quarantine(
            df.withColumn("record", F.lit("file:1")),
            bronze_path,
            processing_context="batch",
            source_namespace="test",
            record_id_column="record",
        )
    assert spark.read.format("delta").load(str(bronze_path)).first().asDict() == {"id": 0}
