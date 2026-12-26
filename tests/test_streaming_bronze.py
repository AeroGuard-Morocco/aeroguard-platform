import pytest

from streaming.bronze import project, start, subscriptions


def test_subscriptions_isolate_test_and_live():
    assert subscriptions("live") == ["aviation.flights.raw"]
    assert subscriptions("replay") == ["aviation.flights.replay", "weather.hourly.raw"]
    assert subscriptions("test") == ["test.j3." + t for t in subscriptions("replay")]
    with pytest.raises(ValueError):
        subscriptions("unknown")


def test_refuse_unpaired_checkpoint_or_delta(tmp_path):
    settings = {"bronze_root": tmp_path / "out", "checkpoint_root": tmp_path / "cp"}
    (tmp_path / "out/test/_delta_log").mkdir(parents=True)
    with pytest.raises(ValueError, match="sans checkpoint"):
        start(None, "test", "localhost:9092", settings)
    commits = tmp_path / "cp/live/commits"
    commits.mkdir(parents=True)
    (commits / "0").touch()
    with pytest.raises(ValueError, match="sans table"):
        start(None, "live", "localhost:9092", settings)


def test_projection_keeps_binary_and_null_messages():
    from lakehouse.spark_session import get_spark_session

    spark = get_spark_session(app_name="test-stream-projection", driver_memory="1g")
    try:
        records = spark.createDataFrame(
            [("t", 0, 1, None, 0, b"k", [("trace", b"abc")], b"\xff{"),
             ("t", 0, 2, None, 0, None, None, None)],
            """topic STRING, partition INT, offset LONG, timestamp TIMESTAMP,
               timestampType INT, key BINARY, headers ARRAY<STRUCT<key:STRING,value:BINARY>>,
               value BINARY""",
        )
        first, second = project(records).orderBy("kafka_offset").collect()
        assert first.raw_value == b"\xff{" and first.kafka_key == b"k"
        assert first.kafka_headers[0].value == b"abc"
        assert second.raw_payload is None and second.raw_value is None
        assert first.ingest_ts is not None
    finally:
        spark.stop()
