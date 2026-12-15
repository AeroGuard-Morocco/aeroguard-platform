"""Profil canonique weather-version-v1 partagé par Silver et le rejeu."""

import hashlib
import json
import struct


def add_weather_version(row, measures):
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
