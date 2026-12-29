"""Open-Meteo live 16 cells -> Kafka weather.hourly.raw.

Hourly polling; no need to query API for each airplane position.
"""
from __future__ import annotations

import argparse
from producers.delivery import Delivery
import os
import time
from datetime import datetime, timezone

import requests
from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()
VARIABLES = (
    "temperature_2m", "relative_humidity_2m", "precipitation",
    "wind_speed_10m", "wind_direction_10m", "pressure_msl", "cloud_cover",
    "visibility", "temperature_250hPa", "wind_speed_250hPa",
    "wind_direction_250hPa", "relative_humidity_250hPa", "geopotential_height_250hPa",
)


def fetch_weather(bounds=(32, 36, -9, -5)):
    now = datetime.now(timezone.utc)
    hour = now.strftime("%Y-%m-%dT%H")
    for lat in range(bounds[0], bounds[1]):
        for lon in range(bounds[2], bounds[3]):
            try:
                response = requests.get("https://api.open-meteo.com/v1/forecast", params={
                    "latitude": lat + .5, "longitude": lon + .5,
                    "hourly": ",".join(VARIABLES), "timezone": "GMT",
                    "wind_speed_unit": "ms", "forecast_days": 2,
                }, timeout=60)
                response.raise_for_status()
                hourly = response.json()["hourly"]
            except (requests.RequestException, KeyError, ValueError) as exc:
                print(f"Cellule indisponible {lat}:{lon} ({type(exc).__name__})", flush=True)
                if getattr(getattr(exc, "response", None), "status_code", None) == 429:
                    return
                continue
            indexes = [i for i, t in enumerate(hourly["time"]) if t[:13] == hour]
            if not indexes:
                continue
            i = indexes[0]
            row = {"grid_id": f"{lat}:{lon}", "weather_hour": hour,
                   "fetched_ts": int(now.timestamp()), "mode": "live",
                   "source": "open_meteo", "weather_model": "forecast"}
            for key in VARIABLES:
                values = hourly.get(key)
                row[key] = values[i] if values and i < len(values) else None
            yield row
            time.sleep(.2)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--once", action="store_true")
    p.add_argument("--interval", type=int, default=3600)
    a = p.parse_args()
    producer = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                         "enable.idempotence": True, "acks": "all"})
    delivery = Delivery(producer)
    try:
        while True:
            count = 0
            for row in fetch_weather():
                count += 1
                delivery.send("weather.hourly.raw", f"{row['mode']}:{row['grid_id']}", row)
            delivery.confirm()
            print("Meteo publiee:", count, flush=True)
            if a.once and not count:
                raise SystemExit("Aucune cellule disponible")
            if a.once:
                break
            time.sleep(min(a.interval, 3601 - time.time() % 3600) if count else 300)
    finally:
        producer.flush(20)


if __name__ == "__main__":
    main()
