"""Replay historical JSONL events through Kafka with accelerated virtual time.

Gap limiting avoids waiting months between the first day of successive months.
Select one continuous day for a meaningful demo of a trajectory.
"""
import argparse
import json
import os
import time
from pathlib import Path
from confluent_kafka import Producer


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--file", type=Path, default=Path("data/raw/history_normalized.jsonl"))
    p.add_argument("--date", required=True, help="YYYY-MM-DD")
    p.add_argument("--speed", type=float, default=60)
    p.add_argument("--max-gap-s", type=float, default=180)
    p.add_argument("--limit", type=int, default=0, help="0 = no limit")
    a = p.parse_args()
    if a.speed <= 0 or a.max_gap_s < 0:
        p.error("--speed > 0 et --max-gap-s >=0 requis")
    if not a.file.is_file():
        p.error(f"Fichier absent: {a.file}. Executez git lfs pull")
    producer = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                         "enable.idempotence": True, "acks": "all"})
    previous_ts = None
    count = 0
    from datetime import datetime, timezone
    with a.file.open(encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            row = json.loads(line)
            day = datetime.fromtimestamp(row["event_ts"], timezone.utc).strftime("%Y-%m-%d")
            if day != a.date:
                continue
            if previous_ts is not None:
                wait = min(max(row["event_ts"]-previous_ts, 0), a.max_gap_s)/a.speed
                if wait:
                    time.sleep(wait)
            previous_ts = row["event_ts"]
            row["mode"] = "demo" if os.getenv("AEROGUARD_DEMO") == "1" or row.get("source") == "synthetic" else "replay"
            producer.produce("aviation.flights.raw", key=row["icao24"],
                             value=json.dumps(row, allow_nan=False))
            count += 1
            producer.poll(0)
            if a.limit and count >= a.limit:
                break
    if producer.flush(30):
        raise RuntimeError("Kafka n'a pas acquitte tous les vols")
    print("Observations rejouees:", count)
    if not count:
        raise SystemExit("Aucun vol ce jour dans le fichier normalise.")


if __name__ == "__main__":
    main()
