"""Décodage strict des lignes Bronze historiques selon les contrats YAML."""

import json
import math
from datetime import datetime, timezone
from pathlib import Path

import yaml
from pyspark.sql import DataFrame, Window, functions as F

from lakehouse.weather_version import add_weather_version
from lakehouse.dq.rules import validate_aviation, validate_weather

SCHEMAS = Path(__file__).resolve().parents[2] / "configs/schemas"
KEYS = {"aviation": ["source", "event_id"], "weather": ["weather_version_id"]}


def _convert(name, kind, value):
    if value is None:
        return None
    if kind == "STRING" and isinstance(value, str):
        value.encode("utf-8")
        if name == "icao24":
            return value.strip().lower()
        if name == "callsign":
            return value.strip() or None
        return value
    if kind == "BOOLEAN" and type(value) is bool:
        return value
    if kind == "DOUBLE" and type(value) in (float, int) and math.isfinite(value):
        return float(value)
    if kind == "INT" and type(value) is int and -(2**31) <= value < 2**31:
        return value
    if name == "weather_hour" and isinstance(value, str):
        hour = datetime.strptime(value, "%Y-%m-%dT%H")
        if hour.isoformat(timespec="hours") == value:
            return hour.replace(tzinfo=timezone.utc)
    if kind == "TIMESTAMP" and name != "weather_hour":
        if type(value) is int or (name == "snapshot_ts" and type(value) is float):
            return datetime.fromtimestamp(value, timezone.utc)
    raise ValueError(name)


def annotate(bronze: DataFrame, dataset: str, *, replay=False) -> DataFrame:
    """Conserver les erreurs de conversion, même pour une mesure facultative."""
    adapter = {"aviation": "history", "weather": "replay"}[dataset]
    fields = yaml.safe_load((SCHEMAS / f"{dataset}.yaml").read_text())["fields"]
    weather = yaml.safe_load((SCHEMAS / "weather.yaml").read_text())["fields"]
    measures = [f for f in weather if f["spark_type"] in ("INT", "DOUBLE")
                and f["source"].get("replay")]
    schema = [f"{f['target']} {f['spark_type']}" for f in fields
              if f["target"] not in ("ingest_ts", "input_path", "processing_context")
              and not (replay and f["target"].startswith("kafka_"))]
    if dataset == "weather":
        schema.append("weather_projection STRING")
    else:
        schema.extend(f"{f['target']} {f['spark_type']}" for f in measures)
    schema.append("parse_errors ARRAY<STRING>")
    mapping = [(f["target"], f["spark_type"], f["source"][adapter])
               for f in fields if f["source"].get(adapter)]

    @F.udf(", ".join(schema))
    def decode(raw, source, mode):
        errors = []
        row = {"parse_errors": errors}
        try:
            if replay and raw is not None:
                raw = bytes(raw).decode("utf-8")
            data = json.loads(raw)
            if not isinstance(data, dict):
                raise ValueError
        except (ValueError, TypeError, RecursionError):
            errors.append("raw_payload:invalid_json_object")
            return row
        for name, kind, key in mapping:
            try:
                row[name] = _convert(name, kind, data.get(key))
            except (ValueError, OverflowError, OSError):
                errors.append(f"{name}:invalid_type")
        for name, expected in (("source", source), ("mode", mode)):
            if row.get(name) != expected:
                errors.append(f"{name}:bronze_mismatch")
        if dataset == "weather":
            add_weather_version(row, measures)
            if replay and data.get("weather_version_id") != row.get("weather_version_id"):
                errors.append("weather_version_id:mismatch")
        return row

    if replay:
        provenance = ["kafka_topic", "kafka_partition", "kafka_offset", "kafka_key",
                      "kafka_timestamp", "kafka_timestamp_type", "raw_value",
                      F.lit(None).cast("string").alias("input_path")]
    else:
        provenance = ["technical_id", "line_no", "file_fingerprint",
                      F.col("source_file").alias("input_path")]
    typed = bronze.select(
        "raw_payload", "ingest_ts", *provenance,
        F.lit("replay" if replay else "batch").alias("processing_context"),
        decode("raw_value" if replay else "raw_payload", "source", "mode").alias("decoded"),
    ).select("*", "decoded.*").drop("decoded")
    if replay:
        key = "icao24" if dataset == "aviation" else "grid_id"
        mismatch = ~F.col("kafka_key").eqNullSafe(F.encode(key, "UTF-8"))
        typed = typed.withColumn("parse_errors", F.when(
            mismatch, F.array_append("parse_errors", F.lit("kafka_key:mismatch"))
        ).otherwise(F.col("parse_errors")))
    validate = validate_weather if dataset == "weather" else validate_aviation
    return (validate(typed)
            .withColumn("dq_errors", F.concat("parse_errors", "dq_errors"))
            .withColumn("dq_passed", F.size("dq_errors") == 0).drop("parse_errors"))


def unique_valid(annotated: DataFrame, dataset: str) -> DataFrame:
    tie_breakers = (["kafka_topic", "kafka_partition", "kafka_offset"]
                    if "raw_value" in annotated.columns
                    else ["file_fingerprint", "line_no", "technical_id"])
    order = Window.partitionBy(*KEYS[dataset]).orderBy("ingest_ts", *tie_breakers)
    return (annotated.filter("dq_passed").withColumn("_rank", F.row_number().over(order))
            .filter("_rank = 1").drop("_rank", "raw_payload", "raw_value", "dq_errors", "dq_passed"))
