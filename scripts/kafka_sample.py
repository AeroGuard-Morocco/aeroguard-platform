"""Read the tail without committing offsets or creating topics."""
import json
import time
from confluent_kafka import Consumer, TopicPartition

from scripts.stream_health import REQUIRED_TOPICS


def sample(broker):
    config = {"bootstrap.servers": broker, "group.id": "audit-live",
              "enable.auto.commit": False, "allow.auto.create.topics": False}
    if broker == "127.0.0.1:9092":
        config["broker.address.family"] = "v4"
    c = Consumer(config)
    try:
        metadata = c.list_topics(timeout=8).topics
        rows = {name: [] for name in REQUIRED_TOPICS}
        start, end = [], {}
        for name in rows:
            if name not in metadata:
                continue
            for part in metadata[name].partitions:
                lo, hi = c.get_watermark_offsets(TopicPartition(name, part), timeout=5)
                if hi > lo:
                    start.append(TopicPartition(name, part, max(lo, hi-500)))
                    end[name, part] = hi
        if start:
            c.assign(start)
        deadline = time.monotonic()+15
        while end and time.monotonic() < deadline:
            msg = c.poll(.5)
            if msg is None or msg.error():
                continue
            key = msg.topic(), msg.partition()
            if key not in end:
                continue
            if msg.offset()+1 >= end[key]:
                end.pop(key)
            obj = json.loads(msg.value())
            if obj.get("mode") == "live":
                rows[msg.topic()].append(obj)
        if end:
            raise TimeoutError("Kafka")
        return rows
    finally:
        c.close()
