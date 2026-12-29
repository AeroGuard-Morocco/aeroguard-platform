"""Publish predownloaded historical Open-Meteo rows BEFORE replaying flights.

python -m producers.weather_replay_producer --date 2024-06-01
"""
import argparse
import json
import os
from pathlib import Path
from confluent_kafka import Producer


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--file", type=Path, default=Path("data/weather/replay.jsonl"))
    p.add_argument("--date", required=True)
    a = p.parse_args()
    if not a.file.is_file():
        p.error(f"Fichier meteo manquant: {a.file}")
    producer = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                         "enable.idempotence": True, "acks": "all"})
    n = 0
    with a.file.open(encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            r = json.loads(line)
            if r["weather_hour"][:10] != a.date:
                continue
            r["mode"] = "demo" if os.getenv("AEROGUARD_DEMO") == "1" or r.get("mode") == "demo" else "replay"
            producer.produce("weather.hourly.raw", key=f"{r['mode']}:{r['grid_id']}",
                             value=json.dumps(r, allow_nan=False))
            n += 1
            producer.poll(0)
    if producer.flush(30):
        raise RuntimeError("Kafka n'a pas confirme la meteo historique")
    if not n:
        raise SystemExit("Aucune meteo pour la date demandee")
    print("Meteo replay publiee:", n)


if __name__ == "__main__":
    main()
