"""Mesure locale sur les deux topics test.j3, sans modifier les flux applicatifs."""

import argparse
import json
import time
from datetime import date

import yaml
from confluent_kafka import Consumer, TopicPartition

from replay.simulator import (
    CONFIG, client_config, ensure_topics, events, make_producer, replay, routes,
)


def verify_rows(dataset, expected, received):
    """Comparer la séquence complète et compter les répétitions de clés métier."""
    identities = set()
    for _, payload in received:
        row = json.loads(payload)
        identity = ((row["source"], row["event_id"]) if dataset == "aviation"
                    else row["weather_version_id"])
        identities.add(identity)
    duplicates = len(received) - len(identities)
    if duplicates or received != expected:
        raise ValueError(f"{dataset} — {len(expected)} attendus, {len(received)} reçus, "
                         f"doublons = {duplicates}, séquence identique = {received == expected}")
    return {"received": len(received), "distinct": len(identities), "duplicates": duplicates}


def measure(consumer, producer, routing, sample, expected):
    starts = {}
    for name in expected:
        partitions = consumer.list_topics(timeout=10).topics[name].partitions
        if set(partitions) != {0}:
            raise ValueError(f"Le test exige une seule partition pour {name}")
        starts[name] = consumer.get_watermark_offsets(TopicPartition(name, 0), timeout=10)[1]

    start = time.perf_counter()
    counts = replay(sample, producer, speed=0)
    publish_seconds = time.perf_counter() - start
    ends = {}
    for name, rows in expected.items():
        ends[name] = consumer.get_watermark_offsets(TopicPartition(name, 0), timeout=10)[1]
        if counts.get(name) != len(rows) or ends[name] - starts[name] != len(rows):
            raise RuntimeError(f"Confirmations ou offsets incohérents pour {name}")

    received = {name: [] for name in expected}
    start = time.perf_counter()
    consumer.assign([TopicPartition(name, 0, offset) for name, offset in starts.items()])
    remaining = len(sample)
    while remaining and time.perf_counter() - start < 120:
        for msg in consumer.consume(min(remaining, 2000), timeout=0.25):
            if msg.error():
                raise RuntimeError(msg.error())
            name = msg.topic()
            if msg.offset() != starts[name] + len(received[name]) or msg.offset() >= ends[name]:
                raise RuntimeError(f"Offset inattendu dans {name} à {msg.offset()}")
            received[name].append((msg.key(), msg.value()))
            remaining -= 1
    read_seconds = time.perf_counter() - start
    if remaining:
        raise TimeoutError(f"{remaining} messages manquants")
    topics = {}
    for dataset, (name, _) in routing.items():
        topics[name] = {
            "start": starts[name], "end_exclusive": ends[name], "confirmed": counts[name],
            **verify_rows(dataset, expected[name], received[name]),
        }
    return {
        "topics": topics, "total": len(sample),
        "publish_seconds": round(publish_seconds, 4),
        "publish_messages_per_second": round(len(sample) / publish_seconds),
        "read_seconds": round(read_seconds, 4),
        "read_messages_per_second": round(len(sample) / read_seconds),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--full", action="store_true", help="Traiter tout le lot historique J2")
    args = parser.parse_args()
    servers = "localhost:9092"
    routing = {k: ("test.j3." + name, key) for k, (name, key) in routes().items()}
    inputs = yaml.safe_load((CONFIG / "lakehouse.yaml").read_text())["bronze"]
    day = None if args.full else date(2017, 1, 1)
    volumes = ({"aviation": 109892, "weather": 46080} if args.full
               else {"aviation": 267, "weather": 384})
    sample = list(events(inputs, routing, day))
    expected = {}
    for dataset, (name, _) in routing.items():
        rows = [(key.encode(), value) for _, topic, key, value in sample if topic == name]
        if len(rows) != volumes[dataset]:
            raise ValueError(f"Volume historique inattendu pour {dataset} — {len(rows)}")
        expected[name] = rows
    ensure_topics(servers, list(expected))
    consumer = Consumer({**client_config(servers), "group.id": "j3-validation",
                         "enable.auto.commit": False, "auto.offset.reset": "error"})
    try:
        print(json.dumps(measure(consumer, make_producer(servers), routing, sample, expected)))
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
