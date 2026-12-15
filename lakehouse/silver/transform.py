"""Décodage strict des lignes Bronze historiques selon les contrats YAML."""

import hashlib
import json
import math
import struct
from datetime import datetime, timezone
from pathlib import Path

import yaml
from pyspark.sql import DataFrame, Window, functions as F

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


def _version(row, measures):
    units = {f["target"]: f["source_unit"]["replay"] for f in measures
             if f["source_unit"]["replay"]}
    levels = {"pressure_msl": "MSL"}
    for field in measures:
        name = field["target"]
        for suffix, level in [("_2m", "2 m"), ("_10m", "10 m"), ("_250hPa", "250 hPa")]:
            if name.endswith(suffix):
                levels[name] = level
    row.update(measurement_units=units, vertical_references=levels)
    if row.get("weather_hour") is None:
        return
    fetched = row.get("fetched_ts")
    parts = [
        "weather-version-v1", row.get("source"), row.get("grid_id"),
        row["weather_hour"].isoformat(timespec="hours")[:13] + ":00:00Z",
        str(int(fetched.timestamp())) if fetched else None,
        row.get("weather_model"), row.get("surface_model"), row.get("upper_model"),
    ]
    for field in measures:
        value = row.get(field["target"])
        if value is not None:
            value = (str(value) if field["spark_type"] == "INT"
                     else struct.pack(">d", value or 0.0).hex())
        parts.append(value)
    parts.extend([sorted(units.items()), sorted(levels.items())])
    projection = json.dumps(parts, ensure_ascii=False, separators=(",", ":"))
    row["weather_projection"] = projection
    row["weather_version_id"] = hashlib.sha256(projection.encode()).hexdigest()


def annotate(bronze: DataFrame, dataset: str) -> DataFrame:
    """Conserver les erreurs de conversion, même pour une mesure facultative."""
    adapter = {"aviation": "history", "weather": "replay"}[dataset]
    fields = yaml.safe_load((SCHEMAS / f"{dataset}.yaml").read_text())["fields"]
    weather = yaml.safe_load((SCHEMAS / "weather.yaml").read_text())["fields"]
    measures = [f for f in weather if f["spark_type"] in ("INT", "DOUBLE")
                and f["source"].get("replay")]
    schema = [f"{f['target']} {f['spark_type']}" for f in fields
              if f["target"] not in ("ingest_ts", "input_path", "processing_context")]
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
            _version(row, measures)
        return row

    typed = bronze.select(
        "raw_payload", "technical_id", "line_no", "file_fingerprint", "ingest_ts",
        F.col("source_file").alias("input_path"), F.lit("batch").alias("processing_context"),
        decode("raw_payload", "source", "mode").alias("decoded"),
    ).select("*", "decoded.*").drop("decoded")
    validate = validate_weather if dataset == "weather" else validate_aviation
    return (validate(typed)
            .withColumn("dq_errors", F.concat("parse_errors", "dq_errors"))
            .withColumn("dq_passed", F.size("dq_errors") == 0).drop("parse_errors"))


def unique_valid(annotated: DataFrame, dataset: str) -> DataFrame:
    order = Window.partitionBy(*KEYS[dataset]).orderBy("ingest_ts", "file_fingerprint",
                                                       "line_no", "technical_id")
    return (annotated.filter("dq_passed").withColumn("_rank", F.row_number().over(order))
            .filter("_rank = 1").drop("_rank", "raw_payload", "dq_errors", "dq_passed"))
