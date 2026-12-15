"""Comparer le rejeu enrichi au batch historique J2 et contrôler la reprise."""

from pathlib import Path

import yaml
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse.silver.enrich import OUTPUTS
from lakehouse.spark_session import get_spark_session
from streaming.enrich import CONFIG, start


def validate(spark):
    config = yaml.safe_load((CONFIG / "lakehouse.yaml").read_text())
    root = Path(config["streaming"]["silver_root"]) / "test"
    target = str(root / "aviation_enriched")
    start(spark, "test", config, available_now=True).awaitTermination()
    table = DeltaTable.forPath(spark, target)
    version = table.history(1).first().version
    start(spark, "test", config, available_now=True).awaitTermination()
    if table.history(1).first().version != version:
        raise ValueError("Réécriture inattendue après reprise")
    actual = table.toDF()
    expected = spark.read.format("delta").load(config["silver"]["enriched"]["output_path"])
    metrics = actual.agg(
        F.count("*").alias("positions"),
        F.count_distinct("source", "event_id").alias("unique_positions"),
        F.count("weather_version_id").alias("matched"),
        F.count_if("weather_surface_match").alias("surface"),
        F.count_if("weather_upper_match").alias("upper"),
    ).first().asDict()
    columns = ["source", "event_id", *OUTPUTS, "weather_version_id"]
    rows = actual.select(*columns)
    reference = expected.select(*columns)
    if (metrics["positions"] != 109892 or metrics["unique_positions"] != 109892
            or rows.exceptAll(reference).take(1) or reference.exceptAll(rows).take(1)):
        raise ValueError(f"Écart avec le batch J2 {metrics}")
    print(metrics)


if __name__ == "__main__":
    session = get_spark_session(app_name="validate-enrichment-stream")
    try:
        validate(session)
    finally:
        session.stop()
