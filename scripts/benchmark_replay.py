"""Measure historical replay in a fresh benchmark Compose project only."""
import argparse
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer
from pymongo import MongoClient

from producers.delivery import Delivery
from scripts.audit_live_session import latency
from scripts.check_replay import wait_for_replay

DAY = "2026-01-01"
# Each stage starts after the preceding batch has drained, using different IDs.
STAGES = [("warmup", 30, 0), ("low", 60, 3), ("medium", 120, 10),
          ("high", 240, 30), ("burst1", 360, 0), ("burst2", 360, 0)]
STEADY = [("warmup", 30, 0), ("rate5", 300, 5), ("rate7", 420, 7), ("rate9", 540, 9)]


def load_day(stages=STAGES):
    start = datetime.fromisoformat(DAY).replace(tzinfo=timezone.utc).timestamp()
    with Path("data/raw/history_normalized.jsonl").open() as stream:
        flights = sorted((r for r in map(json.loads, stream) if start <= r["event_ts"] < start + 86400),
                         key=lambda r: r["event_ts"])
    with Path("data/weather/replay.jsonl").open() as stream:
        weather = [r for r in map(json.loads, stream) if r["weather_hour"].startswith(DAY)]
    if (len(weather) != 384 or len(flights) < sum(n for _, n, _ in stages)
            or len({r["event_id"] for r in flights}) != len(flights)
            or any(r["mode"] != "replay" for r in flights + weather)):
        raise ValueError("Historique incomplet ou incompatible")
    return flights, weather


def metrics(sent, written, started, published, finished):
    delays = [written[k] - sent[k] for k in written]
    return dict(input_s=round(published - started, 3), elapsed_s=round(finished - started, 3),
                drain_s=round(finished - published, 3), rows_per_s=round(len(written) / (finished - started), 2),
                pending_at_flush=sum(t > published for t in written.values()) + len(sent) - len(written),
                **latency(delays))


def run_stage(db, delivery, label, rows, rate):
    events = {"replay:" + r["event_id"]: r for r in rows}
    sent = {}
    start = time.time()
    clock = time.monotonic()
    for i, (key, row) in enumerate(events.items()):
        if rate:
            time.sleep(max(0, clock + i / rate - time.monotonic()))
        sent[key] = time.time()
        delivery.send("aviation.flights.raw", row["icao24"], row)
    delivery.confirm()
    published = time.time()
    query = {"_id": {"$in": list(events)}}
    deadline = time.monotonic() + 300
    while db.positions_history.count_documents(query) < len(events) and time.monotonic() < deadline:
        time.sleep(.1)
    finished = time.time()
    status = wait_for_replay(db, events, 5)
    docs = list(db.positions_history.find(query, {"written_at": 1, "model_status": 1}))
    written = {d["_id"]: d["written_at"].replace(tzinfo=timezone.utc).timestamp() for d in docs}
    status["models_ready"] = sum(d.get("model_status") == "ready" for d in docs)
    keys = list(sent)
    for part, subset in (("first", keys[:len(keys)//3]), ("last", keys[-(len(keys)//3):])):
        delays = [written[k] - sent[k] for k in subset if k in written]
        status[part + "_third_median_s"] = latency(delays).get("median_s")
    print(json.dumps(dict(stage=label, rate=rate, **status,
                          **metrics(sent, written, start, published, finished))), flush=True)
    if not status["passed"] or status["models_ready"] != len(events):
        raise RuntimeError("Écart de rejeu ou modèles indisponibles")


def main():
    if os.getenv("AEROGUARD_BENCHMARK") != "1" or os.getenv("MONGO_DATABASE") != "aeroguard_benchmark":
        raise SystemExit("Utiliser scripts/benchmark_replay.sh")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--steady", action="store_true", help="Three one-minute plateaus at 5, 7 and 9 positions/s")
    stages = STEADY if parser.parse_args().steady else STAGES
    flights, weather = load_day(stages)
    broker = "kafka:19092"
    with MongoClient("mongodb://mongodb:27017", serverSelectionTimeoutMS=6000) as client:
        db = client.aeroguard_benchmark
        if db.positions_history.find_one() or db.positions_current.find_one():
            raise SystemExit("Base de test déjà utilisée")
        delivery = Delivery(Producer({"bootstrap.servers": broker, "enable.idempotence": True, "acks": "all"}))
        for row in weather:
            delivery.send("weather.hourly.raw", "replay:" + row["grid_id"], row)
        delivery.confirm()
        time.sleep(10)
        offset = 0
        for name, count, rate in stages:
            run_stage(db, delivery, name, flights[offset:offset + count], rate)
            offset += count
        if db.positions_history.count_documents({}) != offset:
            raise RuntimeError("Volume final incohérent")


if __name__ == "__main__":
    main()
