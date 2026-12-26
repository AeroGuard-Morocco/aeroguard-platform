"""Contrôler les seuils historiques et mesurer les signaux sans écrire en base."""

import json
from pathlib import Path

import yaml
from pyspark.sql import functions as F

from lakehouse.spark_session import get_spark_session
from streaming.anomalies import RULES, evaluate, metric
from streaming.bronze import CONFIG


def validate(spark):
    settings = yaml.safe_load((CONFIG / "lakehouse.yaml").read_text())["streaming"]
    profile = yaml.safe_load((CONFIG / "anomalies.yaml").read_text())
    path = Path(settings["silver_root"]) / "test/aviation_enriched"
    data = spark.read.format("delta").load(str(path))
    cutoff = F.to_timestamp(F.lit(profile["calibration_end_utc"]))
    calibration = F.col("event_ts") < cutoff
    q = profile["quantile"]
    stats = data.filter(calibration).agg(*[
        F.percentile_approx(metric(name), q, 1000000).alias(name) for name in RULES
    ]).first().asDict()
    if stats != profile["thresholds"]:
        raise ValueError(f"Seuils à réexaminer {stats}")
    scored = evaluate(data, profile).withColumn(
        "period", F.when(calibration, "2017-2024").otherwise("2025-2026"))
    results = scored.groupBy("period").agg(
        F.count("*").alias("positions"), F.count_if("has_signal").alias("flagged"),
        F.sum(F.size("signals")).alias("signals"),
        *[F.count_if(F.array_contains("signals.code", code)).alias(code)
          for code in RULES.values()],
        *[F.count(metric(name)).alias("eligible_" + name) for name in RULES],
    ).orderBy("period").collect()
    if sum(r.positions for r in results) != 109892:
        raise ValueError("Lot J3 incomplet")
    print(json.dumps([r.asDict() for r in results]))


if __name__ == "__main__":
    session = get_spark_session(app_name="validate-anomalies")
    try:
        validate(session)
    finally:
        session.stop()
