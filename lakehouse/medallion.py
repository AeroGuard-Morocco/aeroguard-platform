"""AeroGuard: API RAW -> Bronze Iceberg -> Silver Spark -> Gold KPI et ML.

Deux modes d'entree par source: les reponses originales (recommande) ou un
JSONL normalise comme solution de repli lorsque les archives ne sont pas
presentes. Le fichier Python history_enriched.jsonl n'est JAMAIS utilise :
l'enrichissement est recalcule dans Spark au stade Silver.

python -m lakehouse.medallion --step all
python -m lakehouse.medallion --step all --aviation-source normalized --weather-source normalized
"""
from __future__ import annotations

import argparse
import json
import os
import math
import re
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType, BooleanType, DoubleType, LongType, StringType,
    StructField, StructType,
)
from lakehouse.iceberg_session import ROOT, create_spark

D = DoubleType()
S = StringType()
L = LongType()
B = BooleanType()


def schema_fields(fields):
    return StructType([StructField(k, t, True) for k, t in fields])


AIRCRAFT = schema_fields([
    ("hex", S), ("flight", S), ("lat", D), ("lon", D), ("alt_baro", S),
    ("alt_geom", D), ("gs", D), ("baro_rate", D), ("track", D), ("seen_pos", D),
])
SNAPSHOT = schema_fields([("now", D), ("aircraft", ArrayType(AIRCRAFT))])
FLIGHT_NORMALIZED = schema_fields([
    ("event_id", S), ("event_ts", L), ("icao24", S), ("callsign", S),
    ("latitude", D), ("longitude", D), ("altitude_m", D),
    ("geo_altitude_m", D), ("velocity_mps", D), ("vertical_rate_mps", D),
    ("heading_deg", D), ("on_ground", B), ("snapshot_ts", D),
    ("position_age_s", D), ("source", S), ("mode", S),
])
SURFACE = (
    "temperature_2m", "relative_humidity_2m", "precipitation",
    "wind_speed_10m", "wind_direction_10m", "pressure_msl", "cloud_cover",
)
UPPER = (
    "visibility", "temperature_250hPa", "wind_speed_250hPa",
    "wind_direction_250hPa", "relative_humidity_250hPa", "geopotential_height_250hPa",
)
WEATHER_VARS = SURFACE + UPPER
WEATHER_NORMALIZED = schema_fields([
    ("grid_id", S), ("weather_hour", S), ("mode", S), ("weather_model", S),
    ("fetched_ts", L), *[(n, D) for n in WEATHER_VARS],
])
HOURLY = schema_fields([("time", ArrayType(S)), *[(n, ArrayType(D)) for n in WEATHER_VARS]])
WEATHER_CACHE = schema_fields([
    ("fetched_ts", L), ("data", schema_fields([("hourly", HOURLY)])),
])
FLIGHT_COLUMNS = [
    "event_id", "event_ts", "icao24", "callsign", "latitude", "longitude",
    "altitude_m", "geo_altitude_m", "velocity_mps", "vertical_rate_mps",
    "heading_deg", "on_ground", "snapshot_ts", "position_age_s", "source", "mode",
]


def ensure_actual_file(path: Path):
    if not path.is_file():
        raise FileNotFoundError(f"{path} introuvable. Lancez git lfs pull ou les collecteurs.")
    with path.open("rb") as f:
        first = f.read(70)
    if first.startswith(b"version https://git-lfs.github.com/spec/v1"):
        raise ValueError(f"{path} est un pointeur Git LFS. Executez: git lfs pull")


def has_files(folder: Path, suffix: str):
    return folder.is_dir() and any(p.is_file() for p in folder.rglob(f"*{suffix}"))


def choose_source(requested: str, raw_available: bool):
    if requested == "auto":
        return "raw" if raw_available else "normalized"
    return requested


def write_iceberg(spark: SparkSession, df: DataFrame, table: str):
    """Remplacement atomique de table pour un recalcul batch reproductible.

    En production incrementale: implementer MERGE avec checkpoints et suivi de lots.
    """
    if spark.catalog.tableExists(table):
        df.writeTo(table).overwrite(F.lit(True))
    else:
        df.writeTo(table).using("iceberg").tableProperty("format-version", "2").create()


def create_namespaces(spark):
    for level in ("bronze", "silver", "gold"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS ag.{level}")


def bronze_flights(spark, source, raw_root, normalized):
    if source == "raw":
        if not has_files(raw_root, ".json.gz"):
            raise FileNotFoundError(f"Aucune archive .json.gz dans {raw_root}")
        snapshots = (spark.read.option("multiLine", "true")
                     .option("recursiveFileLookup", "true")
                     .option("pathGlobFilter", "*.json.gz")
                     .schema(SNAPSHOT).json(str(raw_root)))
        rows = snapshots.select(
            F.input_file_name().alias("source_file"),
            F.col("now").alias("snapshot_ts"),
            F.posexplode_outer("aircraft").alias("aircraft_index", "aircraft"),
        ).where(F.col("aircraft").isNotNull())
        records = rows.select(
            F.sha2(F.concat_ws("|", "source_file", F.col("aircraft_index").cast("string"),
                               F.col("snapshot_ts").cast("string")), 256).alias("record_id"),
            F.to_json(F.struct("snapshot_ts", "aircraft")).alias("raw_payload"),
            "source_file", F.lit("readsb_snapshot").alias("record_format"),
            F.lit("synthetic" if os.getenv("AEROGUARD_DEMO") == "1" else "adsbexchange").alias("source"), F.current_timestamp().alias("ingest_ts"),
        )
    else:
        ensure_actual_file(normalized)
        rows = spark.read.text(str(normalized)).where(F.length(F.trim("value")) > 0)
        records = rows.select(
            F.sha2("value", 256).alias("record_id"),
            F.col("value").alias("raw_payload"),
            F.input_file_name().alias("source_file"),
            F.lit("normalized_fallback").alias("record_format"),
            F.lit("synthetic" if os.getenv("AEROGUARD_DEMO") == "1" else "adsbexchange").alias("source"), F.current_timestamp().alias("ingest_ts"),
        )
    write_iceberg(spark, records.dropDuplicates(["record_id"]), "ag.bronze.aviation")


def bronze_weather(spark, source, cache_root, normalized):
    if source == "raw":
        if not has_files(cache_root, ".json"):
            raise FileNotFoundError(f"Aucune reponse Open-Meteo JSON dans {cache_root}")
        # Chaque fichier cache conserve la reponse API (24 heures) et fetched_ts.
        files = (spark.read.option("multiLine", "true")
                 .option("recursiveFileLookup", "true")
                 .option("pathGlobFilter", "*.json")
                 .schema(WEATHER_CACHE).json(str(cache_root)))
        records = files.select(
            F.input_file_name().alias("source_file"),
            F.to_json(F.struct("fetched_ts", "data")).alias("raw_payload"),
        ).select(
            F.sha2(F.concat_ws("|", "source_file", "raw_payload"), 256).alias("record_id"),
            "raw_payload", "source_file", F.lit("open_meteo_cache").alias("record_format"),
            F.lit("synthetic" if os.getenv("AEROGUARD_DEMO") == "1" else "open_meteo").alias("source"), F.current_timestamp().alias("ingest_ts"),
        )
    else:
        ensure_actual_file(normalized)
        records = spark.read.text(str(normalized)).where(F.length(F.trim("value")) > 0).select(
            F.sha2("value", 256).alias("record_id"),
            F.col("value").alias("raw_payload"),
            F.input_file_name().alias("source_file"),
            F.lit("weather_normalized_fallback").alias("record_format"),
            F.lit("synthetic" if os.getenv("AEROGUARD_DEMO") == "1" else "open_meteo").alias("source"), F.current_timestamp().alias("ingest_ts"),
        )
    write_iceberg(spark, records.dropDuplicates(["record_id"]), "ag.bronze.weather")


def normalize_flights(spark, bounds):
    bronze = spark.table("ag.bronze.aviation")
    # Reinterprete les donnees de l'API, pas les fichiers deja enrichis.
    a = bronze.where("record_format = 'readsb_snapshot'").withColumn("obj", F.from_json("raw_payload", schema_fields([
        ("snapshot_ts", D), ("aircraft", AIRCRAFT),
    ])))
    ao = a.select("obj.*")
    aircraft = F.col("aircraft")
    name = F.lower(F.trim(aircraft.getField("hex")))
    event_ts = (F.col("snapshot_ts") - aircraft.getField("seen_pos")).cast("long")
    raw = ao.select(
        F.sha2(F.concat_ws("|", name, event_ts.cast("string")), 256).alias("event_id"),
        event_ts.alias("event_ts"), name.alias("icao24"),
        F.trim(aircraft.getField("flight")).alias("callsign"),
        aircraft.getField("lat").alias("latitude"), aircraft.getField("lon").alias("longitude"),
        (aircraft.getField("alt_baro").cast("double") * F.lit(.3048)).alias("altitude_m"),
        (aircraft.getField("alt_geom") * F.lit(.3048)).alias("geo_altitude_m"),
        (aircraft.getField("gs") * F.lit(.514444)).alias("velocity_mps"),
        (aircraft.getField("baro_rate") * F.lit(.00508)).alias("vertical_rate_mps"),
        aircraft.getField("track").alias("heading_deg"),
        F.when(aircraft.getField("alt_baro") == "ground", True)
         .when(aircraft.getField("alt_baro").cast("double").isNotNull(), False)
         .otherwise(F.lit(None).cast("boolean")).alias("on_ground"),
        F.col("snapshot_ts"), aircraft.getField("seen_pos").alias("position_age_s"),
        F.lit("synthetic" if os.getenv("AEROGUARD_DEMO") == "1" else "adsbexchange").alias("source"), F.lit("demo" if os.getenv("AEROGUARD_DEMO") == "1" else "replay").alias("mode"),
    )
    nb = bronze.where("record_format = 'normalized_fallback'").withColumn("obj", F.from_json("raw_payload", FLIGHT_NORMALIZED))
    normalized = nb.select(*[
        (F.coalesce(F.col(f"obj.{c}"), F.lit("adsbexchange")) if c == "source" else
         F.coalesce(F.col(f"obj.{c}"), F.lit("replay")) if c == "mode" else F.col(f"obj.{c}"))
        .alias(c) for c in FLIGHT_COLUMNS
    ])
    combined = raw.unionByName(normalized)
    south, north, west, east = bounds
    invalid = (
        F.col("event_id").isNull() | (F.col("event_ts") <= 0) |
        (~F.col("icao24").rlike("^[0-9a-f]{6}$")) |
        (F.col("velocity_mps").isNotNull() & ~F.col("velocity_mps").between(0, 600)) |
        (F.col("altitude_m").isNotNull() & ~F.col("altitude_m").between(-1000, 30000)) |
        F.col("latitude").isNull() | F.col("longitude").isNull() |
        (~F.col("latitude").between(south, north - 1e-10)) |
        (~F.col("longitude").between(west, east - 1e-10)) |
        (F.col("position_age_s").isNotNull() &
         (~F.col("position_age_s").between(0, 60)))
    )
    invalid = F.coalesce(invalid, F.lit(True))
    write_iceberg(spark, combined.where(invalid).withColumn("dq_reason", F.lit("invalid_id_ts_coords_age_speed_or_altitude")),
                  "ag.silver.aviation_rejected")
    good = (combined.where(~invalid)
            .dropDuplicates(["source", "event_id"])
            .withColumn("event_time", F.to_timestamp(F.from_unixtime("event_ts")))
            .withColumn("event_date", F.to_date("event_time"))
            .withColumn("hour_utc", F.hour("event_time"))
            .withColumn("weather_hour", F.date_format("event_time", "yyyy-MM-dd'T'HH"))
            .withColumn("grid_id", F.concat_ws(":", F.floor("latitude").cast("string"),
                                               F.floor("longitude").cast("string"))))
    write_iceberg(spark, good, "ag.silver.aviation")
    return good


def normalize_weather(spark):
    bronze = spark.table("ag.bronze.weather")
    raw = (bronze.where("record_format = 'open_meteo_cache'")
           .withColumn("obj", F.from_json("raw_payload", WEATHER_CACHE)))
    # Le chemin fait partie de la provenance du collecteur existant :
    # .../cache_v2/{era5|gfs_seamless}/YYYY-MM-DD/33_-8.json
    path = F.regexp_replace(F.col("source_file"), "\\\\", "/")
    model = F.regexp_extract(path, r"/(era5|gfs_seamless)/", 1)
    lat_str = F.regexp_extract(path, r"/(-?\d+)_(-?\d+)\.json$", 1)
    lon_str = F.regexp_extract(path, r"/(-?\d+)_(-?\d+)\.json$", 2)
    raw = (raw.withColumn("raw_model", model)
           .withColumn("raw_grid", F.concat_ws(":", lat_str, lon_str))
           .select("obj", "raw_model", "raw_grid")
           .select("raw_model", "raw_grid", "obj.fetched_ts", "obj.data.hourly")
           .select("raw_model", "raw_grid", "fetched_ts", "hourly",
                   F.posexplode_outer("hourly.time").alias("pos", "time")))
    raw = raw.where(F.col("time").isNotNull()).select(
        F.col("raw_grid").alias("grid_id"), F.substring("time", 1, 13).alias("weather_hour"),
        F.col("raw_model").alias("weather_model"), F.col("fetched_ts"),
        *[F.element_at(F.col(f"hourly.{field}"), F.col("pos") + F.lit(1)).alias(field)
          for field in WEATHER_VARS],
    )
    nb = bronze.where("record_format = 'weather_normalized_fallback'")
    fallback = nb.withColumn("obj", F.from_json("raw_payload", WEATHER_NORMALIZED)).select(
        "obj.grid_id", "obj.weather_hour", "obj.weather_model", "obj.fetched_ts",
        *[F.col(f"obj.{field}").alias(field) for field in WEATHER_VARS]
    )
    union = raw.unionByName(fallback)
    # ERA5 contient les variables au sol; GFS celles d'altitude. GroupBy unique
    # pour obtenir une seule ligne par cellule/heure (sans duplication du JOIN).
    out = union.where((F.col("grid_id") != ":") & F.col("weather_hour").isNotNull()).groupBy(
        "grid_id", "weather_hour"
    ).agg(
        F.concat_ws("+", F.sort_array(F.collect_set("weather_model"))).alias("weather_model"),
        F.max("fetched_ts").alias("fetched_ts"),
        *[F.max(field).alias(field) for field in WEATHER_VARS],
    ).withColumn("weather_date", F.to_date(F.concat(F.col("weather_hour"), F.lit(":00:00"))))
    write_iceberg(spark, out, "ag.silver.weather")
    return out


def enrich_silver(spark, tolerance=1000):
    a = spark.table("ag.silver.aviation").alias("a")
    w = spark.table("ag.silver.weather").alias("w")
    joined = a.join(w, on=["grid_id", "weather_hour"], how="left")
    gap = F.abs(F.col("geo_altitude_m") - F.col("geopotential_height_250hPa"))
    upper = ((F.col("on_ground") == F.lit(False)) & (gap <= tolerance) &
             F.col("wind_speed_250hPa").isNotNull() & F.col("temperature_250hPa").isNotNull())
    enriched = (
        joined
        .withColumn("weather_surface_match", F.col("temperature_2m").isNotNull())
        .withColumn("weather_upper_match", F.coalesce(upper, F.lit(False)))
        .withColumn("weather_altitude_gap_m", gap)
        .withColumn("wind_at_altitude", F.when(upper, F.col("wind_speed_250hPa")))
        .withColumn("temperature_at_altitude", F.when(upper, F.col("temperature_250hPa")))
        .withColumn("humidity_at_altitude", F.when(upper, F.col("relative_humidity_250hPa")))
        .withColumn("wind_direction_at_altitude", F.when(upper, F.col("wind_direction_250hPa")))
    )
    write_iceberg(spark, enriched, "ag.silver.enriched")
    return enriched


def make_features(spark):
    df = spark.table("ag.silver.enriched")
    w = Window.partitionBy("icao24", "mode").orderBy("event_ts", "event_id")
    df = df.withColumn("previous_ts", F.lag("event_ts").over(w))
    df = df.withColumn("gap_s", F.col("event_ts") - F.col("previous_ts"))
    is_new = F.when(F.col("gap_s").isNull() | (F.col("gap_s") <= 0) | (F.col("gap_s") > 180), 1).otherwise(0)
    df = df.withColumn("segment_no", F.sum(is_new).over(
        w.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
    df = df.withColumn("segment_id", F.concat_ws("-", "icao24", "mode", F.col("segment_no").cast("string")))
    seg = Window.partitionBy("segment_id").orderBy("event_ts", "event_id")
    df = (df
          .withColumn("dt_prev_s", F.col("event_ts") - F.lag("event_ts").over(seg))
          .withColumn("climb_rate_obs_mps", (F.col("altitude_m") - F.lag("altitude_m").over(seg)) / F.col("dt_prev_s"))
          .withColumn("accel_mps2", (F.col("velocity_mps") - F.lag("velocity_mps").over(seg)) / F.col("dt_prev_s"))
          .withColumn("turn_rate_dps", (F.pmod(F.col("heading_deg") - F.lag("heading_deg").over(seg) + 180, 360) - 180) / F.col("dt_prev_s"))
          .withColumn("horizon_s", F.lead("event_ts").over(seg) - F.col("event_ts"))
          .withColumn("altitude_next_delta_m", F.lead("altitude_m").over(seg) - F.col("altitude_m"))
          .withColumn("speed_next_delta_mps", F.lead("velocity_mps").over(seg) - F.col("velocity_mps")))
    for name in ("vertical_rate_mps", "climb_rate_obs_mps", "accel_mps2", "turn_rate_dps"):
        df = df.withColumn(f"abs_{name}", F.abs(F.col(name)))
    df = df.withColumn("ml_candidate", (F.col("on_ground") == False) & (F.col("altitude_m") >= 7000) &
                       (F.col("dt_prev_s") > 0) & (F.col("dt_prev_s") <= 180))
    return df


def gold_tables(spark, export_root):
    f = make_features(spark)
    write_iceberg(spark, f, "ag.gold.ml_features")
    f = spark.table("ag.gold.ml_features")
    hourly = f.groupBy("event_date", "hour_utc", "grid_id", "mode").agg(
        F.count("*").alias("positions"), F.countDistinct("icao24").alias("aircraft_distinct"),
        F.avg("altitude_m").alias("avg_altitude_m"),
        F.avg("vertical_rate_mps").alias("avg_vertical_rate_mps"),
        F.sum(F.when(F.col("altitude_m") >= 7000, 1).otherwise(0)).alias("positions_ge_7000m"),
        F.sum(F.when(F.col("altitude_m") < 7000, 1).otherwise(0)).alias("positions_lt_7000m"),
        F.avg("velocity_mps").alias("avg_velocity_mps"),
        F.avg("wind_at_altitude").alias("avg_wind_at_altitude_mps"),
        F.avg(F.col("weather_surface_match").cast("double")).alias("weather_surface_coverage"),
        F.avg(F.col("weather_upper_match").cast("double")).alias("weather_upper_coverage"),
        F.sum(F.when(F.abs("vertical_rate_mps") > 20, 1).otherwise(0)).alias("vertical_rate_review_count"),
    )
    daily = f.groupBy("event_date", "mode").agg(
        F.count("*").alias("positions"), F.countDistinct("icao24").alias("aircraft_distinct"),
        F.avg("altitude_m").alias("avg_altitude_m"),
        F.avg("vertical_rate_mps").alias("avg_vertical_rate_mps"),
        F.sum(F.when(F.col("altitude_m") >= 7000, 1).otherwise(0)).alias("positions_ge_7000m"),
        F.sum(F.when(F.col("altitude_m") < 7000, 1).otherwise(0)).alias("positions_lt_7000m"),
        F.avg("velocity_mps").alias("avg_velocity_mps"),
        F.avg(F.col("weather_surface_match").cast("double")).alias("weather_surface_coverage"),
        F.avg(F.col("weather_upper_match").cast("double")).alias("weather_upper_coverage"),
    )
    weather_analytics = (f.withColumn("wind_band", F.when(F.col("wind_at_altitude") < 15, "<15 m/s")
                           .when(F.col("wind_at_altitude") < 30, "15-30 m/s")
                           .when(F.col("wind_at_altitude").isNotNull(), ">=30 m/s")
                           .otherwise("not_available"))
                         .groupBy("event_date", "wind_band", "mode").agg(
                             F.count("*").alias("positions"),
                             F.avg("velocity_mps").alias("avg_velocity_mps"),
                             F.avg("vertical_rate_mps").alias("avg_vertical_rate_mps")))
    by_cell = f.groupBy("grid_id", "mode").agg(
        F.count("*").alias("positions"), F.countDistinct("icao24").alias("aircraft_distinct"),
        F.avg("velocity_mps").alias("avg_velocity_mps"))
    tables = {
        "traffic_hourly": hourly, "traffic_daily": daily,
        "weather_analytics": weather_analytics, "traffic_by_cell": by_cell,
    }
    for name, df in tables.items():
        write_iceberg(spark, df, f"ag.gold.{name}")
    export_root.mkdir(parents=True, exist_ok=True)
    # Gold exporte de maniere independante pour Streamlit et l'entrainement hors Spark.
    for name in (*tables, "ml_features"):
        df = spark.table(f"ag.gold.{name}")
        (df.coalesce(1) if name != "ml_features" else df).write.mode("overwrite").parquet(str(export_root / name))
    return tables


def quality_report(spark, path):
    """Summary for handoff. Counts deliberately refer only to available samples."""
    a = spark.table("ag.silver.aviation")
    e = spark.table("ag.silver.enriched")
    stats = e.agg(
        F.count("*").alias("positions"),
        F.countDistinct("icao24").alias("distinct_aircraft"),
        F.avg(F.col("weather_surface_match").cast("double")).alias("surface_match_rate"),
        F.avg(F.col("weather_upper_match").cast("double")).alias("upper_match_rate"),
        F.min("event_ts").alias("first_event_ts"),
        F.max("event_ts").alias("last_event_ts"),
    ).first().asDict()
    stats.update({
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "scope": "available ADS-B Exchange sample days, NOT full continuous 2017-2026",
        "valid_positions": a.count(),
        "rejected_positions": spark.table("ag.silver.aviation_rejected").count(),
        "weather_grid_hours": spark.table("ag.silver.weather").count(),
    })
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(stats, indent=2, default=str), encoding="utf-8")
    print("Qualite:", path)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--step", choices=("bronze", "silver", "gold", "all"), default="all")
    p.add_argument("--aviation-source", choices=("auto", "raw", "normalized"), default="auto")
    p.add_argument("--weather-source", choices=("auto", "raw", "normalized"), default="auto")
    p.add_argument("--aviation-root", type=Path, default=ROOT / "data/raw/history")
    p.add_argument("--aviation-jsonl", type=Path, default=ROOT / "data/raw/history_normalized.jsonl")
    p.add_argument("--weather-cache", type=Path, default=ROOT / "data/weather/cache_v2")
    p.add_argument("--weather-jsonl", type=Path, default=ROOT / "data/weather/replay.jsonl")
    p.add_argument("--warehouse", type=Path, default=ROOT / "data/iceberg_warehouse")
    p.add_argument("--export-root", type=Path, default=ROOT / "data/gold_exports")
    p.add_argument("--bounds", type=float, nargs=4, default=(32, 36, -9, -5))
    p.add_argument("--altitude-tolerance", type=float, default=1000)
    p.add_argument("--quality-report", type=Path, default=ROOT / "reports/iceberg_quality.json")
    a = p.parse_args(argv)
    if not (-90 <= a.bounds[0] < a.bounds[1] <= 90 and -180 <= a.bounds[2] < a.bounds[3] <= 180):
        p.error("Bornes geographiques incorrectes")
    av = choose_source(a.aviation_source, has_files(a.aviation_root, ".json.gz"))
    wx = choose_source(a.weather_source, has_files(a.weather_cache, ".json"))
    print(f"Sources Bronze : aviation={av}, meteo={wx}", flush=True)
    spark = create_spark(warehouse=a.warehouse)
    try:
        create_namespaces(spark)
        if a.step in ("all", "bronze"):
            bronze_flights(spark, av, a.aviation_root, a.aviation_jsonl)
            bronze_weather(spark, wx, a.weather_cache, a.weather_jsonl)
            print("Bronze OK : ag.bronze.aviation + ag.bronze.weather", flush=True)
        if a.step in ("all", "silver"):
            normalize_flights(spark, a.bounds)
            normalize_weather(spark)
            enrich_silver(spark, a.altitude_tolerance)
            print("Silver OK : ag.silver.aviation / weather / enriched", flush=True)
        if a.step in ("all", "gold"):
            tables = gold_tables(spark, a.export_root)
            print("Gold OK :", ", ".join(tables), "+ ml_features", flush=True)
        if a.step in ("all", "gold", "silver") and spark.catalog.tableExists("ag.silver.enriched"):
            quality_report(spark, a.quality_report)
        for namespace, name in (("bronze", "aviation"), ("bronze", "weather"),
                                ("silver", "enriched"), ("gold", "ml_features")):
            try:
                print(f"ag.{namespace}.{name}: {spark.table(f'ag.{namespace}.{name}').count()} lignes")
            except Exception:
                pass
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
