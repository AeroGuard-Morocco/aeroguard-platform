"""Data quality acceptance gates for Iceberg tables; exit nonzero when invalid.

Checks run in Spark, read existing tables, and never mutate them.
"""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path


def inspect(spark, stage, exports):
    if stage == "bronze":
        a = spark.table("ag.bronze.aviation")
        w = spark.table("ag.bronze.weather")
        n1, n2 = a.count(), w.count()
        return {
            "aviation_raw_records": n1,
            "weather_raw_records": n2,
            "aviation_duplicate_ids": n1 - a.select("record_id").distinct().count(),
            "weather_duplicate_ids": n2 - w.select("record_id").distinct().count(),
        }, n1 > 0 and n2 > 0 and n1 == a.select("record_id").distinct().count() and n2 == w.select("record_id").distinct().count()
    if stage == "silver":
        a = spark.table("ag.silver.aviation")
        w = spark.table("ag.silver.weather")
        e = spark.table("ag.silver.enriched")
        n, ne, nw = a.count(), e.count(), w.count()
        from pyspark.sql import functions as F
        coverage = e.agg(
            F.avg(F.col("weather_surface_match").cast("double")).alias("surface"),
            F.avg(F.col("weather_upper_match").cast("double")).alias("upper")
        ).first()
        result = {
            "aviation_clean_positions": n, "enriched_positions": ne,
            "unique_aircraft": a.select("icao24").distinct().count(),
            "weather_cell_hours": nw,
            "rejected_positions": spark.table("ag.silver.aviation_rejected").count(),
            "duplicate_event_ids": n - a.select("event_id").distinct().count(),
            "duplicate_weather_keys": nw - w.select("grid_id", "weather_hour").distinct().count(),
            "surface_match_rate": float(coverage["surface"] or 0.0),
            "upper_match_rate": float(coverage["upper"] or 0.0),
        }
        good = n > 0 and ne == n and nw > 0 and result["duplicate_event_ids"] == 0 and result["duplicate_weather_keys"] == 0
        return result, good
    if stage == "gold":
        f = spark.table("ag.gold.ml_features")
        d = spark.table("ag.gold.traffic_daily")
        e = spark.table("ag.silver.enriched")
        from pyspark.sql import functions as F
        positions = f.count()
        grouped = d.agg(F.sum("positions").alias("total")).first()["total"]
        export = Path(exports) / "ml_features"
        result = {
            "ml_feature_rows": positions,
            "silver_enriched_rows": e.count(),
            "daily_positions_sum": int(grouped or 0),
            "gold_parquet_export_exists": export.is_dir() and bool(list(export.glob("*.parquet"))),
        }
        good = positions > 0 and positions == result["silver_enriched_rows"] == result["daily_positions_sum"] and result["gold_parquet_export_exists"]
        return result, good
    raise ValueError(f"Unknown gate: {stage}")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--stage", required=True, choices=("bronze", "silver", "gold"))
    p.add_argument("--warehouse", required=True, type=Path)
    p.add_argument("--exports", type=Path, default=Path("data/gold_exports"))
    p.add_argument("--report", required=True, type=Path)
    args = p.parse_args()
    from lakehouse.iceberg_session import create_spark
    spark = create_spark(app_name=f"AeroGuard-Quality-{args.stage}", warehouse=args.warehouse)
    try:
        results, passed = inspect(spark, args.stage, args.exports)
    finally:
        spark.stop()
    output = {"stage": args.stage, "passed": passed,
              "created_utc": datetime.now(timezone.utc).isoformat(), "statistics": results}
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(output, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(output, indent=2, ensure_ascii=False))
    if not passed:
        raise SystemExit(f"QUALITY_GATE_FAILED: {args.stage}; voir {args.report}")


if __name__ == "__main__":
    main()
