"""Collect eight OpenSky samples over a 15-minute local observation window."""
import argparse
import getpass
import json
import os
import time
from pathlib import Path

from confluent_kafka import Producer
from producers.delivery import Delivery
from producers.opensky_client import get_flights
from producers.weather_live_producer import fetch_weather


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--folder", type=Path)
    args = parser.parse_args()
    for name in ("OPENSKY_CLIENT_ID", "OPENSKY_CLIENT_SECRET"):
        if not os.getenv(name):
            os.environ[name] = getpass.getpass(name + " > ")
        if not os.environ[name]:
            parser.error("Identifiants OpenSky incomplets")
    producer = Producer({"bootstrap.servers": "127.0.0.1:9092", "broker.address.family": "v4",
                         "enable.idempotence": True, "acks": "all"})
    delivery = Delivery(producer)
    folder = args.folder or Path("data/live_runs") / str(int(time.time()))
    folder.mkdir(parents=True)
    print(folder, flush=True)
    weather_hour = None

    def record(**row):
        with (folder / "cycles.jsonl").open("a") as stream:
            print(json.dumps(row), file=stream)
        print({k: v for k, v in row.items() if k != "ids"}, flush=True)

    def refresh():
        nonlocal weather_hour
        hour = int(time.time() // 3600)
        if weather_hour != hour:
            cells = list(fetch_weather())
            for row in cells:
                delivery.send("weather.hourly.raw", "live:" + row["grid_id"], row)
            delivery.confirm()
            record(weather=len(cells), ts=time.time())
            if cells:
                weather_hour = hour

    refresh()
    start = time.monotonic()
    for cycle in range(8):
        due = time.monotonic() + 120
        rows = get_flights()
        sent = time.time()
        for row in rows:
            row["source"] = "opensky"
            delivery.send("aviation.flights.raw", row["icao24"], row)
        delivery.confirm()
        record(cycle=cycle, ts=sent, count=len(rows), ids=[r["event_id"] for r in rows])
        until = due if cycle < 7 else start + 900
        while time.monotonic() < until:
            time.sleep(max(0, min(until - time.monotonic(), 3601 - time.time() % 3600)))
            refresh()


if __name__ == "__main__":
    main()
