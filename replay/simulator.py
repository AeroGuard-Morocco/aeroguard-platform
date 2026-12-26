"""Simulation chronologique des événements historiques aviation et météo."""

import argparse
import heapq
import json
import math
import os
import time
from collections import Counter
from datetime import datetime, timezone
from itertools import islice
from pathlib import Path

import yaml
from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from lakehouse.weather_version import add_weather_version

CONFIG = Path(__file__).resolve().parents[1] / "configs"


def routes():
    topics = yaml.safe_load((CONFIG / "topics.yaml").read_text())["topics"]
    result = {t["replay_dataset"]: (t["name"], t["proposed_key"])
              for t in topics if "replay_dataset" in t}
    if set(result) != {"aviation", "weather"} or len({v[0] for v in result.values()}) != 2:
        raise ValueError("Deux topics de rejeu distincts sont requis")
    return result


def records(path, dataset, key, source, day=None):
    with Path(path).open(encoding="utf-8") as stream:
        previous = None
        for number, line in enumerate(stream, 1):
            try:
                row = json.loads(line)
                if row["source"] != source or row["mode"] != "replay":
                    raise ValueError("source ou mode incorrect")
                if not isinstance(row[key], str) or not row[key].strip():
                    raise ValueError("clé vide")
                if dataset == "weather":
                    hour = datetime.strptime(row["weather_hour"], "%Y-%m-%dT%H")
                    ts = int(hour.replace(tzinfo=timezone.utc).timestamp())
                else:
                    ts = row["event_ts"]
                    if type(ts) is not int or not row["event_id"]:
                        raise ValueError("identité ou temps invalide")
                    if previous is not None and ts < previous:
                        raise ValueError("aviation non triée")
                    previous = ts
                if day is None or datetime.fromtimestamp(ts, timezone.utc).date() == day:
                    yield ts, dataset, row
            except (KeyError, TypeError, ValueError, OverflowError, OSError) as exc:
                raise ValueError(f"{path} ligne {number} — {exc}") from exc


def events(inputs, routing, day=None):
    fields = yaml.safe_load((CONFIG / "schemas/weather.yaml").read_text())["fields"]
    measures = [f for f in fields if f["spark_type"] in ("INT", "DOUBLE")
                and f["source"].get("replay")]

    def read(name):
        entry = inputs[name]
        return records(entry["input_path"], name, routing[name][1], entry["source"], day)

    weather = sorted(read("weather"), key=lambda item: item[0])
    for ts, dataset, row in heapq.merge(weather, read("aviation"), key=lambda item: item[0]):
        topic, key = routing[dataset]
        if dataset == "weather":
            typed = dict(row, weather_hour=datetime.fromtimestamp(ts, timezone.utc))
            if row.get("fetched_ts") is not None:
                typed["fetched_ts"] = datetime.fromtimestamp(row["fetched_ts"], timezone.utc)
            add_weather_version(typed, measures)
            row["weather_version_id"] = typed["weather_version_id"]
        yield ts, topic, row[key], json.dumps(row, allow_nan=False, separators=(",", ":")).encode()


def client_config(servers):
    config = {"bootstrap.servers": servers}
    if servers in ("localhost:9092", "127.0.0.1:9092"):
        config["broker.address.family"] = "v4"
    return config


def make_producer(servers):
    return Producer({**client_config(servers), "enable.idempotence": True,
                     "acks": "all", "message.timeout.ms": 30000})


def ensure_topics(servers, names):
    admin = AdminClient(client_config(servers))
    existing = admin.list_topics(timeout=10).topics
    missing = [NewTopic(name, num_partitions=1, replication_factor=1)
               for name in names if name not in existing]
    if missing:
        for future in admin.create_topics(missing, request_timeout=15).values():
            try:
                future.result()
            except KafkaException as exc:
                if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise
    metadata = admin.list_topics(timeout=10).topics
    for name in names:
        if name not in metadata or metadata[name].error or not metadata[name].partitions:
            raise RuntimeError(f"Topic Kafka indisponible {name}")


def replay(stream, producer=None, speed=0, max_wait=2, clock=time.monotonic, sleep=time.sleep):
    if not all(math.isfinite(v) and v >= 0 for v in (speed, max_wait)):
        raise ValueError("Vitesse et attente positives ou nulles requises")
    counts = Counter()
    failures = []
    previous = None
    deadline = clock()

    def delivered(error, message):
        if error:
            failures.append(str(error))
        else:
            counts[message.topic()] += 1

    try:
        for ts, topic, key, value in stream:
            if producer is None:
                counts[topic] += 1
                continue
            if speed and previous is not None:
                deadline += min((ts - previous) / speed, max_wait)
                sleep(max(0, deadline - clock()))
            previous = ts
            if failures:
                raise RuntimeError(failures[0])
            while True:
                try:
                    producer.produce(topic, key=key, value=value, on_delivery=delivered)
                    break
                except BufferError:
                    producer.poll(0.1)
                    if failures:
                        raise RuntimeError(failures[0])
            producer.poll(0)
    finally:
        if producer is not None:
            remaining = producer.flush(35)
    if failures:
        raise RuntimeError(failures[0])
    if producer is not None and remaining:
        raise RuntimeError(f"{remaining} messages non confirmés")
    return dict(counts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=lambda s: datetime.strptime(s, "%Y-%m-%d").date())
    parser.add_argument("--limit", type=int)
    parser.add_argument("--speed", type=float, default=60)
    parser.add_argument("--max-wait", type=float, default=2)
    parser.add_argument("--publish", action="store_true")
    parser.add_argument("--servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    args = parser.parse_args()
    if args.limit is not None and args.limit < 1:
        parser.error("--limit doit être positif")
    inputs = yaml.safe_load((CONFIG / "lakehouse.yaml").read_text())["bronze"]
    routing = routes()
    stream = islice(events(inputs, routing, args.date), args.limit)
    producer = None
    if args.publish:
        ensure_topics(args.servers, [name for name, _ in routing.values()])
        producer = make_producer(args.servers)
    counts = replay(stream, producer, args.speed, args.max_wait)
    print(json.dumps({"published": args.publish, "counts": counts}))


if __name__ == "__main__":
    main()
