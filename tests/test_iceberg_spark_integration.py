"""Optional external integration test: requires Spark/Java/Maven runtime.

RUN_ICEBERG_IT=1 pytest -q tests/test_iceberg_spark_integration.py
"""
import os
from pathlib import Path
import pytest

pytestmark = pytest.mark.skipif(os.getenv("RUN_ICEBERG_IT") != "1", reason="Set RUN_ICEBERG_IT=1 for Spark+Iceberg integration")


def test_medallion_end_to_end(tmp_path):
    from scripts.make_demo_inputs import generate
    from scripts.quality_gates import inspect
    from lakehouse.medallion import main
    from lakehouse.iceberg_session import create_spark
    raw = tmp_path / "demo"
    generate(raw)
    main(["--step", "all", "--aviation-source", "raw", "--weather-source", "raw",
          "--aviation-root", str(raw / "history"),
          "--weather-cache", str(raw / "weather/cache_v2"),
          "--quality-report", str(tmp_path / "quality.json"),
          "--warehouse", str(tmp_path / "warehouse"),
          "--export-root", str(tmp_path / "gold")])
    spark = create_spark(warehouse=tmp_path / "warehouse")
    try:
        assert spark.table("ag.bronze.aviation").count() == 2880
        assert spark.table("ag.silver.aviation").count() == 2880
        assert spark.table("ag.silver.weather").count() == 4 * 24
        assert spark.table("ag.silver.enriched").count() == 2880
        assert spark.table("ag.gold.ml_features").count() == 2880
        assert spark.table("ag.silver.enriched").filter("weather_upper_match").count() > 0
        exports = tmp_path / "gold"
        stats, passed = inspect(spark, "gold", exports)
        assert passed, stats
        assert stats["daily_positions_sum"] == 2880
        assert len(stats["parquet_matches_iceberg"]) == 5

        # Même nombre de lignes, contenu périmé.
        daily = spark.table("ag.gold.traffic_daily")
        from pyspark.sql import functions as F
        (daily.withColumn("positions", F.col("positions") + 1)
         .write.mode("overwrite").parquet(str(exports / "traffic_daily")))
        stats, passed = inspect(spark, "gold", exports)
        assert not passed
        assert not stats["parquet_matches_iceberg"]["traffic_daily"]
    finally:
        spark.stop()
