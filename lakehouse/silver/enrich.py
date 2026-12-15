"""Enrichissement rétrospectif des positions Silver par la météo horaire."""

import argparse
import json
import math
from pathlib import Path

import yaml
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window, functions as F

from lakehouse.spark_session import get_spark_session
from producers.enrich_history import FIELDS

ALTITUDE = {
    "wind_at_altitude": "wind_speed_250hPa",
    "temperature_at_altitude": "temperature_250hPa",
    "wind_direction_at_altitude": "wind_direction_250hPa",
    "humidity_at_altitude": "relative_humidity_250hPa",
}
OUTPUTS = [
    "grid_id", "weather_hour", *FIELDS, "weather_model", "weather_fetched_ts",
    "weather_surface_match", "weather_upper_match", "weather_altitude_gap_m", *ALTITUDE,
]
KIND = "silver-aviation-enriched-v1"


def with_weather_keys(aviation: DataFrame) -> DataFrame:
    return aviation.withColumns({
        "grid_id": F.concat_ws(":", F.floor("latitude"), F.floor("longitude")),
        "weather_hour": F.date_trunc("hour", "event_ts"),
    })


def enrich(aviation: DataFrame, weather: DataFrame, source: str, tolerance: float) -> DataFrame:
    if not math.isfinite(tolerance) or tolerance < 0:
        raise ValueError("Tolérance verticale invalide")
    if aviation.sparkSession.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Session Spark UTC requise")
    keys = ["grid_id", "weather_hour"]
    order = Window.partitionBy(*keys).orderBy(
        F.desc_nulls_last("fetched_ts"), F.desc("weather_version_id")
    )
    latest = (weather.filter(F.col("source") == source)
              .withColumn("_rank", F.row_number().over(order)).filter("_rank = 1")
              .select(*keys, *FIELDS, "weather_model", "weather_version_id",
                      F.col("fetched_ts").alias("weather_fetched_ts")))
    positions = with_weather_keys(aviation.drop(*OUTPUTS, "weather_version_id"))
    joined = positions.join(latest, keys, "left").withColumns({
        "weather_surface_match": F.col("temperature_2m").isNotNull(),
        "weather_altitude_gap_m": F.abs(F.col("geo_altitude_m")
                                        - F.col("geopotential_height_250hPa")),
    })
    upper = (F.col("on_ground").eqNullSafe(False)
             & (F.col("weather_altitude_gap_m") <= tolerance)
             & F.col("wind_speed_250hPa").isNotNull()
             & F.col("temperature_250hPa").isNotNull())
    return (joined.withColumn("weather_upper_match", F.coalesce(upper, F.lit(False)))
            .withColumns({name: F.when(F.col("weather_upper_match"), F.col(field))
                          for name, field in ALTITUDE.items()}))


def compare_reference(data: DataFrame, path: str) -> dict:
    """Comparer les multiensembles pour détecter aussi les pertes et répétitions."""
    columns = ["source", "event_id", *OUTPUTS]
    actual = data.withColumns({
        "weather_fetched_ts": F.unix_seconds("weather_fetched_ts"),
        "weather_hour": F.date_format("weather_hour", "yyyy-MM-dd'T'HH"),
    }).select(*columns)
    expected = (data.sparkSession.read.schema(actual.schema).option("mode", "FAILFAST")
                .json(path).select(*columns))
    return {"unexpected": actual.exceptAll(expected).count(),
            "missing": expected.exceptAll(actual).count()}


def merge_enriched(data: DataFrame, target: Path, kind: str) -> bool:
    """Publier les enrichissements et signaler une fusion évitée."""
    spark = data.sparkSession
    table = (DeltaTable.createIfNotExists(spark).location(str(target))
             .property("aeroguard.tableKind", kind).addColumns(data.schema).execute())
    if (table.detail().first().properties.get("aeroguard.tableKind") != kind
            or table.toDF().dtypes != data.dtypes):
        raise ValueError(f"Table incompatible {target}")
    # Delta 3.2 recopie les fichiers correspondants même sans mise à jour.
    # EXCEPT ALL compare aussi les valeurs nulles et les multiplicités.
    columns = ["source", "event_id", *OUTPUTS, "weather_version_id"]
    if data.select(*columns).exceptAll(table.toDF().select(*columns)).isEmpty():
        return True
    changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in [*OUTPUTS, "weather_version_id"])
    (table.alias("t").merge(data.alias("s"), "t.source = s.source AND t.event_id = s.event_id")
     .whenMatchedUpdateAll(condition=changed).whenNotMatchedInsertAll().execute())
    return False


def publish(spark, config, verify=False):
    settings = config["silver"]
    options = settings["enriched"]
    aviation, weather, target = [
        Path(settings[name]["output_path"]).resolve()
        for name in ("aviation", "weather", "enriched")
    ]
    for src in (aviation, weather):
        if target == src or target in src.parents or src in target.parents:
            raise ValueError("La sortie doit être séparée des entrées Silver")
    data = enrich(spark.read.format("delta").load(str(aviation)),
                  spark.read.format("delta").load(str(weather)),
                  options["weather_source"], options["altitude_tolerance_m"]).persist()
    try:
        report = data.agg(
            F.count("*").alias("positions"),
            F.count("weather_version_id").alias("matched"),
            F.count_if("weather_surface_match").alias("surface"),
            F.count_if("weather_upper_match").alias("upper"),
        ).first().asDict()
        if verify:
            report.update(compare_reference(data, options["reference_path"]))
            if report["missing"] or report["unexpected"]:
                raise ValueError(f"Écarts avec la référence historique {report}")
        report["merge_skipped"] = merge_enriched(data, target, KIND)
        return report
    finally:
        data.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=Path("configs/lakehouse.yaml"))
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args()
    spark = get_spark_session(app_name="silver-enrichment")
    try:
        print(json.dumps(publish(spark, yaml.safe_load(args.config.read_text()), args.verify)))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
