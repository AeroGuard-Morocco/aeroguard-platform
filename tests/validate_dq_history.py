"""Validation historique manuelle. Exécuter depuis la racine avec PYTHONPATH=."""

import hashlib
import json
import math
import random
import struct
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import yaml
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse.dq.quarantine import split_observations, write_quarantine
from lakehouse.dq.reporting import build_dq_report, export_dq_report
from lakehouse.dq.rules import validate_aviation, validate_weather
from lakehouse.spark_session import get_spark_session


_SOURCES = {
    "raw": "data/raw/history_normalized.jsonl",
    "enriched": "data/processed/history_enriched.jsonl",
    "weather": "data/weather/replay.jsonl",
}
_SEED = 2505
_SAMPLE_SIZE = 10_000
_SURFACE = (
    "temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m",
    "wind_direction_10m", "pressure_msl", "cloud_cover",
)


def _sample(path):
    with open(path, "rb") as lines:
        total = sum(1 for _ in lines)
    chosen = set(random.Random(_SEED).sample(range(1, total + 1), min(total, _SAMPLE_SIZE)))
    with open(path, encoding="utf-8") as lines:
        for number, line in enumerate(lines, 1):
            if number in chosen:
                yield number, line.rstrip("\r\n")


def _fields(contract):
    return yaml.safe_load(Path(f"configs/schemas/{contract}.yaml").read_text())["fields"]


def _source_value(field, source_role, source):
    target = field["target"]
    original = field["source"].get(source_role)
    if source_role == "enriched" and target not in _GENERATED and original is None:
        original = field["source"].get("history") or target
    if not isinstance(original, str):
        return None
    value = source.get(original)
    if value is None:
        return None
    kind = field["spark_type"]
    if kind == "TIMESTAMP":
        if original == "weather_hour":
            parsed = datetime.strptime(value, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
            if parsed.strftime("%Y-%m-%dT%H") != value:
                raise ValueError(f"Format horaire source invalide : {value!r}")
            return parsed
        if type(value) not in (int, float):
            raise ValueError(f"Timestamp source non numérique : {original}={value!r}")
        return datetime.fromtimestamp(value, tz=timezone.utc)
    if kind == "DOUBLE" and type(value) in (int, float):
        return float(value)
    return value


_GENERATED = {"processing_context", "ingest_ts", "input_path", "weather_version_id"}


def _weather_version(source, row, measures):
    canonical = [
        "weather-version-v1", row["source"], row["grid_id"],
        row["weather_hour"].strftime("%Y-%m-%dT%H:00:00Z"),
        str(source["fetched_ts"]) if source.get("fetched_ts") is not None else None,
        row["weather_model"], row["surface_model"], row["upper_model"],
    ]
    for field in measures:
        value = source.get(field["target"])
        if value is None:
            canonical.append(None)
        elif field["spark_type"] == "INT" and type(value) is int:
            canonical.append(str(value))
        elif field["spark_type"] == "DOUBLE" and type(value) in (int, float) and math.isfinite(value):
            canonical.append(struct.pack(">d", 0.0 if value == 0 else value).hex())
        else:
            raise ValueError(f"Mesure source hors du profil canonique : {field['target']}={value!r}")
    canonical.extend(sorted(row[name].items()) for name in ("measurement_units", "vertical_references"))
    return hashlib.sha256(json.dumps(
        canonical, ensure_ascii=False, separators=(",", ":"), allow_nan=False,
    ).encode("utf-8")).hexdigest()


def _adapt(spark, kind, path, fields, measures, ingested):
    role = {"raw": "history", "enriched": "enriched", "weather": "replay"}[kind]
    schema = ", ".join(f"{field['target']} {field['spark_type']}" for field in fields)
    schema += ", source_line LONG, original_json STRING"
    rows = []
    for number, original in _sample(path):
        source = json.loads(original)
        row = {field["target"]: _source_value(field, role, source) for field in fields}
        row.update(
            processing_context="batch", ingest_ts=ingested, input_path=path,
            source_line=number, original_json=original,
        )
        if kind == "weather":
            row["measurement_units"] = {
                field["target"]: field["source_unit"]["replay"]
                for field in measures if field["source_unit"]["replay"] is not None
            }
            row["vertical_references"] = {
                field["target"]: "250 hPa" for field in measures
                if field["target"].endswith("_250hPa")
            }
            row["weather_version_id"] = _weather_version(source, row, measures)
        else:
            row["position_ts"] = row["event_ts"]
            row["callsign"] = (row["callsign"] or "").strip() or None
        rows.append(row)
    return spark.createDataFrame(rows, schema)


def _count_when(condition, name):
    return F.count(F.when(condition, 1)).alias(name)


def _all_present(names):
    condition = F.lit(True)
    for name in names:
        condition = condition & F.col(name).isNotNull()
    return condition


def _source_statistics(df, kind, upper):
    stats = []
    if kind != "weather":
        stats += [
            _count_when(F.col("callsign").isNull(), "callsign_empty_or_null"),
            _count_when(F.col("baro_altitude_m").isNull(), "baro_altitude_null"),
            _count_when(F.col("baro_altitude_m") < 0, "baro_altitude_negative"),
            _count_when(F.col("on_ground") & F.col("geo_altitude_m").isNotNull(), "ground_with_geo_altitude"),
        ]
    if kind != "raw":
        stats += [
            _count_when(_all_present(_SURFACE), "surface_complete"),
            _count_when(_all_present(upper), "upper_complete"),
            _count_when(_all_present((*_SURFACE, *upper)), "surface_and_upper_complete"),
            _count_when(F.col("visibility").isNotNull(), "visibility_present"),
        ]
    if kind == "enriched":
        stats += [
            _count_when(F.col("weather_fetched_ts").isNotNull(), "weather_provenance_present"),
            _count_when(F.col("weather_upper_match"), "upper_match"),
            _count_when(F.col("weather_altitude_gap_m").isNotNull(), "altitude_gap_present"),
        ]
    return df.agg(*stats).first().asDict()


def _validate(df, kind, directory, name):
    validator = validate_weather if kind == "weather" else validate_aviation
    annotated = validator(df).persist()
    try:
        report = build_dq_report(annotated)
        valid, invalid = split_observations(annotated)
        assert (valid.count(), invalid.count()) == (report["valid"], report["invalid"])
        assert report["total"] == report["valid"] + report["invalid"]
        sample_fields = ["source_line", "dq_errors", "dq_warnings", "original_json"]
        examples = []
        for row in invalid.orderBy("source_line").select(*sample_fields).take(2):
            source = json.loads(row.original_json)
            examples.append({
                "line": row.source_line,
                "source_fields": {name: source.get(name) for name in (
                    "source", "event_id", "icao24", "event_ts", "grid_id", "weather_hour",
                    "fetched_ts", "weather_model", "weather_version_id",
                ) if name in source},
                "errors": row.dq_errors,
                "warnings": row.dq_warnings,
            })
        path = directory / name
        delta_counts = []
        for _ in range(2):
            write_quarantine(
                annotated, path, processing_context="batch",
                source_namespace=_SOURCES[kind], record_id_column="source_line",
            )
            if DeltaTable.isDeltaTable(df.sparkSession, str(path)):
                stored = df.sparkSession.read.format("delta").load(str(path))
                counts = stored.agg(
                    F.count("*").alias("rows"),
                    F.countDistinct("quarantine_id").alias("identities"),
                ).first()
                delta_counts.append(counts.rows)
                assert counts.rows == counts.identities == report["invalid"]
            else:
                assert report["invalid"] == 0
                delta_counts.append(0)
        if report["invalid"]:
            first = stored.orderBy(F.get_json_object("technical_identity", "$.record_id").cast("long")).first()
            assert json.loads(first.original_row_json)["original_json"] == (
                invalid.orderBy("source_line").select("original_json").first().original_json
            )
        result = {**report, "quarantine_after_each_write": delta_counts, "rejection_examples": examples}
        path = export_dq_report(result, directory / f"{name}.json")
        print(name, path.read_text(encoding="utf-8"), flush=True)
    finally:
        annotated.unpersist()


def main():
    aviation, weather = _fields("aviation"), _fields("weather")
    first = next(i for i, field in enumerate(weather) if field["target"] == "temperature_2m")
    last = next(i for i, field in enumerate(weather) if field["target"] == "geopotential_height_250hPa")
    measures = weather[first:last + 1]
    upper = [field["target"] for field in measures if field["target"].endswith("_250hPa")]
    spark = get_spark_session(
        app_name="validate-dq-history", driver_memory="2g",
        extra_configs={"spark.databricks.delta.snapshotPartitions": "4"},
    )
    ingested = datetime.now(timezone.utc)
    try:
        with TemporaryDirectory(prefix="aeroguard-dq-") as directory:
            for kind, source in _SOURCES.items():
                fields = weather if kind == "weather" else [*aviation, *measures]
                df = _adapt(spark, kind, source, fields, measures, ingested).persist()
                try:
                    print(kind, "source_stats", json.dumps(_source_statistics(df, kind, upper)), flush=True)
                    _validate(df, kind, Path(directory), kind)
                    if kind == "weather":
                        # Les mêmes lignes réelles, avec l'identifiant absent du fichier source.
                        legacy = df.withColumn("weather_version_id", F.lit(None).cast("string"))
                        _validate(legacy, kind, Path(directory), "weather_without_version_derivation")
                finally:
                    df.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
