"""Annote des DataFrames au schéma cible, après normalisation des sources."""

from pyspark.sql import Column, DataFrame, functions as F


_PROVENANCE_TYPES = {
    "input_path": "string",
    "kafka_topic": "string",
    "kafka_partition": "int",
    "kafka_offset": "bigint",
    "kafka_timestamp": "timestamp",
    "kafka_timestamp_type": "int",
    "kafka_key": "binary",
}
_WEATHER_MEASURE_TYPES = {
    "temperature_2m": "double",
    "relative_humidity_2m": "int",
    "precipitation": "double",
    "wind_speed_10m": "double",
    "wind_direction_10m": "int",
    "pressure_msl": "double",
    "cloud_cover": "int",
    "visibility": "double",
    "temperature_250hPa": "double",
    "wind_speed_250hPa": "double",
    "wind_direction_250hPa": "int",
    "relative_humidity_250hPa": "int",
    "geopotential_height_250hPa": "double",
}
_AVIATION_REQUIRED = {
    "source": "string",
    "event_id": "string",
    "mode": "string",
    "processing_context": "string",
    "icao24": "string",
    "event_ts": "timestamp",
    "position_ts": "timestamp",
    "ingest_ts": "timestamp",
    "latitude": "double",
    "longitude": "double",
}
_AVIATION_OPTIONAL = {
    "callsign": "string",
    "snapshot_ts": "timestamp",
    "last_contact": "timestamp",
    "position_age_s": "double",
    "baro_altitude_m": "double",
    "geo_altitude_m": "double",
    "ground_speed_mps": "double",
    "vertical_rate_mps": "double",
    "track_deg": "double",
    "on_ground": "boolean",
    "grid_id": "string",
    "weather_hour": "timestamp",
    "weather_version_id": "string",
    "weather_fetched_ts": "timestamp",
    "weather_model": "string",
    "weather_surface_match": "boolean",
    "weather_upper_match": "boolean",
    "weather_altitude_gap_m": "double",
    "wind_at_altitude": "double",
    "temperature_at_altitude": "double",
    "wind_direction_at_altitude": "int",
    "humidity_at_altitude": "int",
    **_WEATHER_MEASURE_TYPES,
    **_PROVENANCE_TYPES,
}
_WEATHER_REQUIRED = {
    "source": "string",
    "grid_id": "string",
    "weather_hour": "timestamp",
    "processing_context": "string",
    "ingest_ts": "timestamp",
    "weather_version_id": "string",
    "measurement_units": "map<string,string>",
    "vertical_references": "map<string,string>",
}
_WEATHER_OPTIONAL = {
    "fetched_ts": "timestamp",
    "mode": "string",
    "weather_model": "string",
    "surface_model": "string",
    "upper_model": "string",
    **_WEATHER_MEASURE_TYPES,
    **_PROVENANCE_TYPES,
}
_EXECUTION_CONTEXTS = ("batch", "replay", "live")
_SHA256_PATTERN = r"\A[0-9a-f]{64}\z"
_ICAO24_PATTERN = r"\A[0-9a-f]{6}\z"
_MICROS_PER_HOUR = 3_600_000_000


def _code(condition: Column, code: str) -> Column:
    return F.when(condition, F.lit(code))


def _non_finite(value: Column) -> Column:
    return F.isnan(value) | (F.abs(value) == float("inf"))


def _annotate(
    df: DataFrame,
    required: dict[str, str],
    optional: dict[str, str],
    invalid_values: dict[str, Column],
    warnings: list[Column],
) -> DataFrame:
    actual_types = {field.name: field.dataType.simpleString() for field in df.schema}
    errors = []
    for name, expected_type in {**required, **optional}.items():
        actual_type = actual_types.get(name)
        if actual_type is None:
            if name in required:
                errors.append(F.lit(f"{name}:missing_column"))
            continue

        value = F.col(name)
        if name in required:
            errors.append(_code(value.isNull(), f"{name}:null"))

        if actual_type != expected_type:
            errors.append(_code(value.isNotNull(), f"{name}:invalid_type"))
            continue

        present = value.isNotNull()
        if name in required and expected_type == "string":
            blank = value.rlike(r"(?U)\A\s*\z")
            errors.append(_code(blank, f"{name}:blank"))
            present = present & ~blank

        if name in invalid_values:
            errors.append(_code(present & invalid_values[name], f"{name}:invalid_value"))
        if expected_type == "double":
            issue = _code(present & _non_finite(value), f"{name}:non_finite")
            (errors if name in required else warnings).append(issue)

    return df.withColumns({
        "dq_errors": F.array_compact(F.array(*errors).cast("array<string>")),
        "dq_warnings": F.array_compact(F.array(*warnings).cast("array<string>")),
    }).withColumn("dq_passed", F.size("dq_errors") == 0)


def validate_aviation(df: DataFrame) -> DataFrame:
    """Annote chaque position, quel que soit son contexte Batch, Replay ou Live."""
    latitude, longitude = F.col("latitude"), F.col("longitude")
    invalid_values = {
        "event_id": ~F.col("event_id").rlike(_SHA256_PATTERN),
        "mode": ~F.col("mode").isin("replay", "live"),
        "processing_context": ~F.col("processing_context").isin(*_EXECUTION_CONTEXTS),
        "icao24": ~F.col("icao24").rlike(_ICAO24_PATTERN),
        "latitude": ~_non_finite(latitude) & ~latitude.between(-90, 90),
        "longitude": ~_non_finite(longitude) & ~longitude.between(-180, 180),
    }
    types = {field.name: field.dataType.simpleString() for field in df.schema}
    warnings = []
    if types.get("weather_surface_match") == "boolean":
        warnings.append(_code(~F.col("weather_surface_match"), "weather_surface_unavailable"))
    if types.get("snapshot_ts") == types.get("position_ts") == "timestamp":
        warnings.append(_code(
            F.col("snapshot_ts") < F.col("position_ts"),
            "snapshot_before_position",
        ))
    return _annotate(df, _AVIATION_REQUIRED, _AVIATION_OPTIONAL, invalid_values, warnings)


def validate_weather(df: DataFrame) -> DataFrame:
    """Annote chaque version météo, y compris les observations sans mesure."""
    invalid_values = {
        "grid_id": ~F.col("grid_id").rlike(r"\A-?[0-9]+:-?[0-9]+\z"),
        "weather_version_id": ~F.col("weather_version_id").rlike(_SHA256_PATTERN),
        "processing_context": ~F.col("processing_context").isin(*_EXECUTION_CONTEXTS),
        "weather_hour": F.unix_micros("weather_hour") % _MICROS_PER_HOUR != 0,
    }
    columns = set(df.columns)
    has_measurements = F.lit(False)
    for name in _WEATHER_MEASURE_TYPES:
        if name in columns:
            has_measurements = has_measurements | F.col(name).isNotNull()
    warnings = [_code(~has_measurements, "weather_measurements_missing")]
    return _annotate(df, _WEATHER_REQUIRED, _WEATHER_OPTIONAL, invalid_values, warnings)
