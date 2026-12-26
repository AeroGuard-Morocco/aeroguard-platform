"""Synthetic-only raw Readsb + Open-Meteo cache fixture for offline training/testing.

Never confuse these generated events with actual ADS-B or atmospheric evidence.
"""
import argparse
import gzip
import json
import hashlib
import math
import random
from datetime import datetime, timezone, timedelta
from pathlib import Path

SURFACE = ("temperature_2m", "relative_humidity_2m", "precipitation",
           "wind_speed_10m", "wind_direction_10m", "pressure_msl", "cloud_cover")
UPPER = ("visibility", "temperature_250hPa", "wind_speed_250hPa",
         "wind_direction_250hPa", "relative_humidity_250hPa", "geopotential_height_250hPa")


def generate(root: Path):
    rnd = random.Random(42)
    days = ["2023-06-01", "2024-06-01", "2025-06-01", "2026-06-01"]
    flights_out = []
    weather_out = []
    for day in days:
        date = datetime.fromisoformat(day).replace(tzinfo=timezone.utc)
        for model, fields in (("era5", SURFACE), ("gfs_seamless", UPPER)):
            times = [(date + timedelta(hours=h)).strftime("%Y-%m-%dT%H:%M") for h in range(24)]
            values = {
                "temperature_2m": 22.0, "relative_humidity_2m": 65.0, "precipitation": 0.0,
                "wind_speed_10m": 5.0, "wind_direction_10m": 270.0, "pressure_msl": 1012.0,
                "cloud_cover": 25.0, "visibility": 12000.0, "temperature_250hPa": -50.0,
                "wind_speed_250hPa": 28.0, "wind_direction_250hPa": 280.0,
                "relative_humidity_250hPa": 50.0, "geopotential_height_250hPa": 10420.0,
            }
            cache = root / "weather" / "cache_v2" / model / day / "33_-8.json"
            cache.parent.mkdir(parents=True, exist_ok=True)
            cache.write_text(json.dumps({"fetched_ts": int(date.timestamp()),
                "data": {"hourly": {"time": times, **{k: [values[k]]*24 for k in fields}}}}), encoding="utf-8")
            if model == "gfs_seamless":
                for h in range(24):
                    weather_out.append({"grid_id": "33:-8", "weather_hour": times[h][:13],
                        "fetched_ts": int(date.timestamp()), "mode": "replay",
                        "source": "open_meteo", "weather_model": "era5+gfs_seamless",
                        "temperature_2m": 22.0, "relative_humidity_2m": 65.0,
                        "precipitation": 0.0, "wind_speed_10m": 5.0,
                        "wind_direction_10m": 270.0, "pressure_msl": 1012.0,
                        "cloud_cover": 25.0, **{k: values[k] for k in UPPER}})
        for n in range(60):
            now = date + timedelta(hours=12, minutes=n)
            aircraft = []
            for i in range(12):
                p = n / 60
                aircraft.append({
                    "hex": f"a{i+1:05x}", "flight": f"SYNTH{i+1:03d}",
                    "lat": 33.2 + .002 * n + i * .003,
                    "lon": -7.85 + .002 * n + i * .002,
                    "alt_baro": str(round(34200 + 100*math.sin(n*.15+i) + rnd.randrange(-30, 30))),
                    "alt_geom": 34500 + 80*math.sin(n*.15+i),
                    "gs": 450 + 10*math.sin(n*.09+i),
                    "track": 270 + 4*math.sin(n*.04+i),
                    "baro_rate": 5*math.cos(n*.15+i),
                    "seen_pos": 0.5,
                })
            file = root / "history" / now.strftime("%Y/%m/%d/%H%M%SZ.json.gz")
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_bytes(gzip.compress(json.dumps({"now": now.timestamp(), "aircraft": aircraft}).encode()))
            for a in aircraft:
                ts = int(now.timestamp() - a["seen_pos"])
                flights_out.append({"event_id": hashlib.sha256(f'{a["hex"]}|{ts}'.encode()).hexdigest(),
                    "event_ts": ts, "icao24": a["hex"], "callsign": a["flight"],
                    "latitude": a["lat"], "longitude": a["lon"],
                    "altitude_m": float(a["alt_baro"]) * .3048,
                    "geo_altitude_m": a["alt_geom"] * .3048,
                    "velocity_mps": a["gs"] * .514444,
                    "vertical_rate_mps": a["baro_rate"] * .00508,
                    "heading_deg": a["track"], "on_ground": False,
                    "position_age_s": a["seen_pos"], "snapshot_ts": now.timestamp(),
                    "source": "synthetic", "mode": "replay"})
    (root / "history_normalized.jsonl").write_text(
        "".join(json.dumps(r) + "\n" for r in sorted(flights_out, key=lambda x: x["event_ts"])),
        encoding="utf-8")
    (root / "weather" / "replay.jsonl").write_text(
        "".join(json.dumps(r) + "\n" for r in weather_out), encoding="utf-8")
    return len(days)*60


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root", type=Path, default=Path("data/demo_inputs"))
    args=p.parse_args()
    print("Captures synthetiques :",generate(args.root), "->",args.root)
    print("Elles ne sont pas des donnees reelles.")


if __name__ == "__main__":
    main()
