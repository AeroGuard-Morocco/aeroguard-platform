import argparse
import json
import time
import requests
from pathlib import Path

parser = argparse.ArgumentParser()

parser.add_argument("--date")

args = parser.parse_args()

mode = "replay" if args.date else "live"

url = "https://api.open-meteo.com/v1/forecast"

if args.date:
    url = (
        "https://historical-forecast-api.open-meteo.com"
        "/v1/forecast"
    )

variables = [
    "temperature_2m",
    "visibility",
    "wind_speed_250hPa",
    "temperature_250hPa",
    "geopotential_height_250hPa"
]

rows = []

for lat in range(32, 36):
    for lon in range(-9, -5):

        params = {
            "latitude": lat + 0.5,
            "longitude": lon + 0.5,
            "hourly": ",".join(variables),
            "wind_speed_unit": "ms",
            "timezone": "GMT"
        }

        if args.date:
            params["start_date"] = args.date
            params["end_date"] = args.date
        else:
            params["forecast_days"] = 2

        response = requests.get(
            url, params=params, timeout=30
        )

        response.raise_for_status()

        hourly = response.json()["hourly"]

        for i, hour in enumerate(hourly["time"]):

            row = {
                "grid_id": f"{lat}:{lon}",
                "weather_hour": hour[:13],
                "fetched_ts": int(time.time()),
                "mode": mode
            }

            for variable in variables:
                values = hourly.get(variable)
                row[variable] = (
                    values[i] if values else None
                )

            rows.append(row)

path = Path(f"data/weather/{mode}.jsonl")

path.parent.mkdir(parents=True, exist_ok=True)

previous = []

if args.date and path.exists():
    previous = [
        json.loads(line)
        for line in path.read_text().splitlines()
    ]

unique = {
    (r["grid_id"], r["weather_hour"]): r
    for r in previous + rows
}

tmp = path.with_suffix(".tmp")

with tmp.open("w") as f:
    for row in unique.values():
        f.write(json.dumps(row) + "\n")

tmp.replace(path)

print("Observations météo :", len(unique))