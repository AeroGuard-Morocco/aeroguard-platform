"""Kafka scored -> MongoDB positions and idempotent alerts/predictions.

At least once: Mongo upserts by stable identifiers, offset committed after writes.
Docker Mongo port published on host as 27018 in this project's compose.
"""
from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaException
from pymongo.errors import DuplicateKeyError
from pymongo import MongoClient, ASCENDING, DESCENDING


def store_record(db, r):
    mode = r["mode"]
    if mode not in ("live", "demo", "replay") or (mode == "live" and r.get("source") not in ("opensky", "adsb.lol", "flyitalyadsb")):
        raise ValueError("Invalid source or mode")
    icao = str(r["icao24"])
    event_id = str(r["event_id"])
    event_ts = int(r["event_ts"])
    key = f"{mode}:{event_id}"
    record = dict(r)
    record["_id"] = key
    record["written_at"] = datetime.now(timezone.utc)
    # Air-traffic historical time may be months before Mongo insertion time.
    # Keep replay and live state independent, avoid overwriting with stale replay.
    db.positions_history.update_one({"_id": key}, {"$setOnInsert": record}, upsert=True)
    current_id = f"{mode}:{icao}"
    newer = {"_id": current_id, "event_ts": {"$lt": event_ts}}
    current = {**record, "_id": current_id}
    try:
        db.positions_current.replace_one(newer, current, upsert=True)
    except DuplicateKeyError:
        # An equal/newer row already exists or another consumer won the insert.
        db.positions_current.replace_one(newer, current)
    if r.get("predicted_altitude_m") is not None or r.get("predicted_velocity_mps") is not None:
        db.predictions.update_one({"_id": key}, {"$setOnInsert": record}, upsert=True)
    if bool(r.get("alert_flag")):
        db.alerts.update_one({"_id": key}, {"$setOnInsert": record}, upsert=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    p.add_argument("--mongo-uri", default=os.getenv("MONGO_URI", "mongodb://localhost:27018"))
    p.add_argument("--database", default=os.getenv("MONGO_DATABASE", "aeroguard_morocco"))
    a = p.parse_args()
    client = MongoClient(a.mongo_uri, serverSelectionTimeoutMS=6000)
    db = client[a.database]
    client.admin.command("ping")
    db.positions_history.create_index([("mode", ASCENDING), ("event_ts", DESCENDING)])
    db.positions_history.create_index([("mode", ASCENDING), ("icao24", ASCENDING), ("event_ts", DESCENDING)])
    db.positions_current.create_index([("mode", ASCENDING), ("event_ts", DESCENDING)])
    db.alerts.create_index([("mode", ASCENDING), ("event_ts", DESCENDING)])
    db.predictions.create_index([("mode", ASCENDING), ("event_ts", DESCENDING)])
    consumer = Consumer({
        "bootstrap.servers": a.bootstrap,
        "group.id": "aeroguard-mongo-scored-v1",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe(["aviation.flights.scored"])
    print("MongoDB sink actif. Ctrl+C pour terminer.")
    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            r = json.loads(message.value().decode("utf-8"))
            store_record(db, r)
            consumer.commit(message=message, asynchronous=False)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        client.close()


if __name__ == "__main__":
    main()
