"""Tests du socle Spark/Delta de la Task 1 (lakehouse/spark_session.py).

Couverture exigée :
- démarrage de la session Spark,
- création d'un DataFrame,
- écriture puis lecture d'une table Delta,
- nombre de lignes conservé,
- présence du journal Delta (_delta_log),
- fuseau horaire UTC.
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

from lakehouse.spark_session import get_spark_session


@pytest.fixture(scope="module")
def spark():
    """Session Spark partagée par le module, arrêtée proprement en fin."""
    session = get_spark_session(
        app_name="test-spark-session",
        driver_memory="1g",  # test léger, inutile de réserver 3g
    )
    try:
        yield session
    finally:
        session.stop()


@pytest.fixture()
def delta_table_dir(spark, tmp_path: Path) -> Path:
    """Écrit une table Delta indépendante dans le répertoire du test."""
    table_dir = tmp_path / "delta_smoke"
    data = [
        (1, "RAM729", 34000.0),
        (2, "THY19J", 36000.0),
        (3, "IBE3340", 33000.0),
    ]
    df = spark.createDataFrame(
        data, schema="icao_seq INT, callsign STRING, altitude_ft DOUBLE"
    )
    df.write.format("delta").mode("overwrite").save(str(table_dir))
    return table_dir


def test_session_starts_with_utc_timezone(spark):
    """La session démarre et la timezone de session est UTC."""
    assert spark is not None
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    assert spark.conf.get("spark.sql.shuffle.partitions") == "4"


def test_dataframe_creation(spark):
    """Création d'un DataFrame simple à partir de lignes explicites."""
    worker_python = spark.sparkContext.parallelize([0], 1).map(
        lambda _: sys.executable
    ).collect()
    assert worker_python == [sys.executable]
    data = [
        (1, "RAM729", 34000.0),
        (2, "THY19J", 36000.0),
        (3, "IBE3340", 33000.0),
    ]
    df = spark.createDataFrame(
        data, schema="icao_seq INT, callsign STRING, altitude_ft DOUBLE"
    )
    assert df.count() == 3
    assert df.columns == ["icao_seq", "callsign", "altitude_ft"]


def test_delta_write_read_roundtrip(spark, delta_table_dir):
    """Écriture Delta, relecture, conservation du nombre de lignes."""
    read_back = spark.read.format("delta").load(str(delta_table_dir))
    assert read_back.count() == 3
    # Les valeurs sont conservées exactement.
    rows = {r["icao_seq"]: r["altitude_ft"] for r in read_back.collect()}
    assert rows == {1: 34000.0, 2: 36000.0, 3: 33000.0}


def test_delta_log_present(spark, delta_table_dir):
    """Le journal Delta (_delta_log) existe et contient au moins la v0."""
    log_dir = delta_table_dir / "_delta_log"
    assert log_dir.is_dir(), "le répertoire _delta_log est absent"
    entries = sorted(p.name for p in log_dir.glob("*.json"))
    assert any(e.startswith("00000000000000000000") for e in entries), (
        f"version 0 du journal introuvable dans {entries}"
    )


def test_delta_history(spark, delta_table_dir):
    """DESCRIBE HISTORY : au moins une opération WRITE en version 0."""
    history = (
        spark.sql(f"DESCRIBE HISTORY delta.`{delta_table_dir}`")
        .select("version", "operation")
        .collect()
    )
    assert len(history) >= 1
    first = [h for h in history if h["version"] == 0][0]
    assert first["operation"] == "WRITE"
