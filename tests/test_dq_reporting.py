"""Tests des compteurs DQ et de l'export JSON."""

import json

import pytest

from lakehouse.dq.reporting import build_dq_report, export_dq_report
from lakehouse.spark_session import get_spark_session


_SCHEMA = "dq_passed BOOLEAN, dq_errors ARRAY<STRING>, dq_warnings ARRAY<STRING>"


@pytest.fixture(scope="module")
def spark():
    session = get_spark_session(app_name="test-dq-reporting", driver_memory="1g")
    try:
        yield session
    finally:
        session.stop()


def test_report_counts_observations_and_reasons_and_exports_json(spark, tmp_path):
    df = spark.createDataFrame([
        (True, [], []),
        (True, [], ["météo indisponible", "météo indisponible"]),
        (False, ["event_id:null", "source:null"], ["météo indisponible", "autre"]),
        (False, ["source:null", "source:null"], []),
        (None, None, [None]),
    ], _SCHEMA)
    report = build_dq_report(df)
    assert report == {
        "total": 5,
        "valid": 2,
        "invalid": 3,
        "with_warnings": 2,
        "validity_rate": 0.4,
        "rejection_rate": 0.6,
        "errors_by_reason": {"event_id:null": 1, "source:null": 2},
        "warnings_by_reason": {"météo indisponible": 2, "autre": 1},
    }
    assert report["total"] == report["valid"] + report["invalid"]
    path = tmp_path / "reports" / "dq.json"
    assert export_dq_report(report, path) == path
    assert json.loads(path.read_text(encoding="utf-8")) == report


def test_report_handles_empty_dataframe(spark):
    assert build_dq_report(spark.createDataFrame([], _SCHEMA)) == {
        "total": 0,
        "valid": 0,
        "invalid": 0,
        "with_warnings": 0,
        "validity_rate": 0.0,
        "rejection_rate": 0.0,
        "errors_by_reason": {},
        "warnings_by_reason": {},
    }
