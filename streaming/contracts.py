"""Input constraints shared by the Python producers and PyFlink."""
import json
import math
import re
from datetime import datetime


def validate(row, weather=False):
    if not isinstance(row, dict) or row.get("mode") not in ("live", "demo", "replay"):
        raise ValueError("mode")
    if row["mode"] == "live" and row.get("source") not in (("open_meteo",) if weather else ("opensky", "adsb.lol", "flyitalyadsb")):
        raise ValueError("source")
    if row["mode"] != "demo" and str(row.get("source", "")).startswith("synthetic"):
        raise ValueError("source")
    if weather:
        if not re.fullmatch(r"-?\d+:-?\d+", str(row.get("grid_id"))):
            raise ValueError("grid_id")
        datetime.strptime(str(row["weather_hour"])[:13], "%Y-%m-%dT%H")
    else:
        if not re.fullmatch("[0-9a-f]{6}", str(row.get("icao24", ""))) or not isinstance(row.get("event_id"), str) or not row["event_id"]:
            raise ValueError("identifier")
        if type(row.get("event_ts")) is not int or not 0 < row["event_ts"] < 253402300800:
            raise ValueError("event_ts")
        for key, maximum in (("latitude", 90), ("longitude", 180)):
            if type(row.get(key)) not in (int, float) or not -maximum <= row[key] <= maximum:
                raise ValueError(key)
        for key in ("altitude_m", "velocity_mps", "heading_deg", "vertical_rate_mps"):
            if row.get(key) is not None and (type(row[key]) not in (float, int) or not math.isfinite(row[key])):
                raise ValueError(key)
    json.dumps(row, allow_nan=False)


def valid_input(raw, weather=False):
    try:
        validate(json.loads(raw), weather)
        return True
    except (ValueError, KeyError, TypeError, OverflowError) as exc:
        print(json.dumps({"event": "invalid_input", "weather": weather, "error": type(exc).__name__}), flush=True)
        return False
