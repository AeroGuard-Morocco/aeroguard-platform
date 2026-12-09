"""Validation Delta de l'ingestion Bronze sur des fichiers temporaires."""

import pytest
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse.bronze import batch_ingest
from lakehouse.bronze.reader import BRONZE_SCHEMA, iter_bronze_frames
from lakehouse.spark_session import get_spark_session


_SOURCE = {
    "source": "adsbexchange",
    "mode": "replay",
    "source_namespace": "aviation.adsbexchange.history",
}


@pytest.fixture(scope="module")
def spark():
    session = get_spark_session(
        app_name="test-bronze-ingest",
        driver_memory="1g",
        extra_configs={"spark.databricks.delta.snapshotPartitions": "4"},
    )
    try:
        yield session
    finally:
        session.stop()


def _rows(spark, path):
    return spark.read.format("delta").load(str(path)).orderBy("source_file", "line_no").collect()


def _counts(stats):
    assert stats.duration_seconds >= 0
    return stats.rows_read, stats.rows_inserted, stats.rows_already_present


def test_first_ingestion_retry_and_distinct_file(spark, tmp_path):
    source = tmp_path / "first.jsonl"
    second = tmp_path / "second.jsonl"
    target = tmp_path / "bronze"
    payloads = ['{"event_id":"same"}', '{"event_id":"same"}', "{broken", ""]
    source.write_bytes(("\n".join(payloads) + "\n").encode("utf-8"))
    second.write_bytes(b'{"event_id":"same"}\n{"event_id":"additional"}\n')

    first = batch_ingest.ingest_bronze(spark, source, target, batch_size=2, **_SOURCE)
    assert _counts(first) == (4, 4, 0)
    before = _rows(spark, target)
    assert [row.raw_payload for row in before] == payloads
    assert len({row.technical_id for row in before}) == 4
    version = DeltaTable.forPath(spark, str(target)).history(1).first().version

    retry = batch_ingest.ingest_bronze(spark, source, target, batch_size=3, **_SOURCE)
    assert _counts(retry) == (4, 0, 4)
    assert _rows(spark, target) == before
    assert DeltaTable.forPath(spark, str(target)).history(1).first().version == version

    extra = batch_ingest.ingest_bronze(spark, second, target, **_SOURCE)
    assert _counts(extra) == (2, 2, 0)
    after = _rows(spark, target)
    assert after[:4] == before
    assert len({row.technical_id for row in after}) == 6
    assert sum(row.raw_payload == payloads[0] for row in after) == 3


def test_duplicate_technical_rows_in_one_group_are_inserted_once(spark, tmp_path, monkeypatch):
    source = tmp_path / "duplicates.jsonl"
    target = tmp_path / "bronze"
    source.write_bytes(b"{}\n{}\n")

    def duplicated(*args, **kwargs):
        for frame in iter_bronze_frames(*args, **kwargs):
            yield frame
            yield frame.withColumn("ingest_ts", F.current_timestamp())

    monkeypatch.setattr(batch_ingest, "iter_bronze_frames", duplicated)
    stats = batch_ingest.ingest_bronze(spark, source, target, **_SOURCE)
    assert _counts(stats) == (4, 2, 2)
    rows = _rows(spark, target)
    assert len({row.technical_id for row in rows}) == len(rows) == 2


def test_partial_ingestion_can_resume_without_replacing_existing_rows(spark, tmp_path, monkeypatch):
    source = tmp_path / "partial.jsonl"
    target = tmp_path / "bronze"
    source.write_bytes(b'{"n":1}\n{"n":2}\n{"n":3}\n')

    def interrupted(*args, **kwargs):
        frames = iter_bronze_frames(*args, **kwargs)
        try:
            yield next(frames)
            raise OSError("Interruption simulée après le premier lot")
        finally:
            frames.close()

    with monkeypatch.context() as patch:
        patch.setattr(batch_ingest, "iter_bronze_frames", interrupted)
        with pytest.raises(OSError, match="Interruption simulée"):
            batch_ingest.ingest_bronze(
                spark, source, target, batch_size=2, batches_per_merge=1, **_SOURCE,
            )
    committed = _rows(spark, target)
    assert [row.line_no for row in committed] == [1, 2]

    resumed = batch_ingest.ingest_bronze(spark, source, target, batch_size=3, **_SOURCE)
    assert _counts(resumed) == (3, 1, 2)
    final = _rows(spark, target)
    assert final[:2] == committed
    assert [row.line_no for row in final] == [1, 2, 3]


def test_empty_file_creates_an_empty_bronze_table(spark, tmp_path):
    source = tmp_path / "empty.jsonl"
    target = tmp_path / "bronze"
    source.touch()

    stats = batch_ingest.ingest_bronze(spark, source, target, **_SOURCE)
    assert _counts(stats) == (0, 0, 0)
    df = spark.read.format("delta").load(str(target))
    assert df.schema == BRONZE_SCHEMA
    assert df.isEmpty()


def test_refuses_incompatible_delta_and_paths_that_overlap_sources(spark, tmp_path):
    source = tmp_path / "input.jsonl"
    source.write_bytes(b"{}\n")
    target = tmp_path / "other-delta"
    spark.range(1).write.format("delta").save(str(target))
    with pytest.raises(ValueError, match="Schéma Delta incompatible"):
        batch_ingest.ingest_bronze(spark, source, target, **_SOURCE)
    assert spark.read.format("delta").load(str(target)).first().asDict() == {"id": 0}
    with pytest.raises(ValueError, match="chevauche le fichier source"):
        batch_ingest.ingest_bronze(spark, source, source, **_SOURCE)
    with pytest.raises(ValueError, match="chevauche le fichier source"):
        batch_ingest.ingest_bronze(spark, source, tmp_path, **_SOURCE)
    with pytest.raises(ValueError, match="dans une autre table Delta"):
        batch_ingest.ingest_bronze(spark, source, target / "nested", **_SOURCE)
    assert source.read_bytes() == b"{}\n"
