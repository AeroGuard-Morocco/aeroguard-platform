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
        from pyspark.sql import functions as F

        silver = spark.table("ag.silver.enriched").select("event_id")
        features = spark.table("ag.gold.ml_features")
        positions = features.count()
        ids = features.select("event_id")
        result = {
            "ml_feature_rows": positions,
            "silver_enriched_rows": silver.count(),
            "distinct_event_ids": ids.agg(F.countDistinct("event_id")).first()[0],
            "missing_event_ids": silver.join(ids, "event_id", "left_anti").count(),
        }
        good = (positions > 0 and positions == result["silver_enriched_rows"]
                == result["distinct_event_ids"] and result["missing_event_ids"] == 0)
        grains = {
            "traffic_daily": ["event_date", "mode"],
            "traffic_hourly": ["event_date", "hour_utc", "grid_id", "mode"],
            "traffic_by_cell": ["grid_id", "mode"],
            "weather_analytics": ["event_date", "wind_band", "mode"],
        }
        matches = {}
        for name in (*grains, "ml_features"):
            table = spark.table(f"ag.gold.{name}")
            if name in grains:
                stats = table.agg(
                    F.sum("positions"), F.count("*"),
                    F.countDistinct(F.struct(*grains[name])),
                    F.count(F.when(F.col("positions") > 0, 1)),
                ).first()
                result[name + "_positions_sum"] = stats[0]
                good &= stats[0] == positions and stats[1] == stats[2] == stats[3]
            path = Path(exports) / name
            matches[name] = False
            if any(path.glob("*.parquet")):
                exported = spark.read.parquet(str(path))
                matches[name] = (table.dtypes == exported.dtypes
                                 and table.count() == exported.count()
                                 and table.exceptAll(exported).isEmpty())
        result["daily_positions_sum"] = result["traffic_daily_positions_sum"]
        result["gold_parquet_export_exists"] = any((Path(exports) / "ml_features").glob("*.parquet"))
        result["parquet_matches_iceberg"] = matches
        return result, good and all(matches.values())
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
