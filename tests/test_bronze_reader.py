"""Validation du lecteur Bronze sur des fichiers temporaires."""

import hashlib
import json
from datetime import timezone

import pytest

from lakehouse.bronze import (
    BRONZE_SCHEMA,
    GitLFSPointerError,
    iter_bronze_frames,
    iter_jsonl_records,
)
from lakehouse.spark_session import get_spark_session


_SOURCE = {
    "source": "adsbexchange",
    "mode": "replay",
    "source_namespace": "aviation.adsbexchange.history",
}


@pytest.fixture(scope="module")
def spark():
    session = get_spark_session(app_name="test-bronze-reader", driver_memory="1g")
    try:
        yield session
    finally:
        session.stop()


def test_bronze_frames_use_explicit_schema_and_bounded_batches(spark, tmp_path):
    path = tmp_path / "positions.jsonl"
    payloads = [' {"callsign": "ÉTÉ"} ', '{"event_id":"second"}', '{"event_id":"third"}']
    path.write_bytes(("\r\n".join(payloads)).encode("utf-8"))

    rows = []
    sizes = []
    for frame in iter_bronze_frames(spark, path, batch_size=2, **_SOURCE):
        assert frame.schema == BRONZE_SCHEMA
        batch = frame.orderBy("line_no").collect()
        rows.extend(batch)
        sizes.append(len(batch))

    assert sizes == [2, 1]
    assert [row.raw_payload for row in rows] == payloads
    assert [row.line_no for row in rows] == [1, 2, 3]
    assert all(row.source_file == str(path) for row in rows)
    assert all(row.source == "adsbexchange" and row.mode == "replay" for row in rows)
    assert len({row.ingest_ts for row in rows}) == 1
    assert rows[0].ingest_ts is not None


def test_malformed_blank_and_unterminated_lines_are_preserved(tmp_path):
    path = tmp_path / "malformed.jsonl"
    path.write_bytes(b'{broken\r\n\n  \r\n{"valid":true}\nlast\r')
    rows = list(iter_jsonl_records(path, **_SOURCE))
    assert [row["raw_payload"] for row in rows] == [
        "{broken", "", "  ", '{"valid":true}', "last\r",
    ]
    assert [row["line_no"] for row in rows] == [1, 2, 3, 4, 5]
    assert rows[0]["ingest_ts"].tzinfo == timezone.utc


def test_fingerprint_covers_multiple_blocks_and_original_line_endings(tmp_path):
    path = tmp_path / "blocks.jsonl"
    content = (b'{"icao24":"020026"}\r\n' * 60_000) + b'{}'
    path.write_bytes(content)
    hashes = []
    for _ in range(2):
        records = iter_jsonl_records(path, **_SOURCE)
        try:
            hashes.append(next(records)["file_fingerprint"])
        finally:
            records.close()
    assert hashes == [hashlib.sha256(content).hexdigest()] * 2


def test_identity_is_stable_across_reads_and_path_changes(tmp_path):
    path = tmp_path / "positions.jsonl"
    copy = tmp_path / "copy.jsonl"
    path.write_bytes(b'{"event_id":"same"}\n{"event_id":"same"}\n')
    copy.write_bytes(path.read_bytes())

    first = list(iter_jsonl_records(path, **_SOURCE))
    repeated = list(iter_jsonl_records(path, **_SOURCE))
    copied = list(iter_jsonl_records(copy, **_SOURCE))
    ids = [row["technical_id"] for row in first]
    assert ids == [row["technical_id"] for row in repeated]
    assert ids == [row["technical_id"] for row in copied]
    assert len(set(ids)) == 2
    assert first[0]["raw_payload"] == first[1]["raw_payload"]
    expected = json.dumps([
        "bronze-jsonl-v1", _SOURCE["source_namespace"], first[0]["file_fingerprint"], 1,
    ], separators=(",", ":"))
    assert ids[0] == hashlib.sha256(expected.encode("utf-8")).hexdigest()

    other_source = dict(_SOURCE, source_namespace="other.history")
    other_ids = {row["technical_id"] for row in iter_jsonl_records(path, **other_source)}
    assert set(ids).isdisjoint(other_ids)


def test_empty_file_yields_no_rows_or_frames(spark, tmp_path):
    path = tmp_path / "empty.jsonl"
    path.touch()
    assert list(iter_jsonl_records(path, **_SOURCE)) == []
    assert list(iter_bronze_frames(spark, path, **_SOURCE)) == []


def test_missing_file_raises_file_not_found(tmp_path):
    with pytest.raises(FileNotFoundError, match="absent.jsonl"):
        next(iter_jsonl_records(tmp_path / "absent.jsonl", **_SOURCE))


def test_lfs_pointer_reports_missing_content(tmp_path):
    path = tmp_path / "pointer.jsonl"
    path.write_bytes(
        b"version https://git-lfs.github.com/spec/v1\n"
        b"oid sha256:" + b"a" * 64 + b"\nsize 123456\n"
    )
    with pytest.raises(GitLFSPointerError, match="pointeur Git LFS"):
        next(iter_jsonl_records(path, **_SOURCE))


def test_invalid_utf8_reports_physical_line(tmp_path):
    path = tmp_path / "invalid-encoding.jsonl"
    path.write_bytes(b"{}\n\xff\n")
    records = iter_jsonl_records(path, **_SOURCE)
    assert next(records)["line_no"] == 1
    with pytest.raises(ValueError, match="UTF-8 invalide .*ligne 2"):
        next(records)
