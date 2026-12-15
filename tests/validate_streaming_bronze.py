"""Capture des topics J3 et contrôle des offsets avant et après reprise."""

from pathlib import Path

import yaml
from confluent_kafka import Consumer, TopicPartition
from pyspark.sql import functions as F

from lakehouse.spark_session import get_spark_session
from replay.simulator import client_config
from streaming.bronze import CONFIG, start, subscriptions


def validate(spark):
    settings = yaml.safe_load((CONFIG / "lakehouse.yaml").read_text())["streaming"]
    servers = "localhost:9092"
    consumer = Consumer({**client_config(servers), "group.id": "j4-check",
                         "enable.auto.commit": False})
    try:
        topics = consumer.list_topics(timeout=10).topics
        expected = {}
        for topic in subscriptions("test"):
            for partition in topics[topic].partitions:
                lo, hi = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
                if lo != 0 or hi == 0:
                    raise ValueError("Historique J3 absent ou expiré")
                expected[topic, partition] = (0, hi - 1, hi, hi)
    finally:
        consumer.close()

    path = str(Path(settings["bronze_root"]) / "test")
    for attempt in range(2):
        query = start(spark, "test", servers, settings, available_now=True)
        query.awaitTermination()
        data = spark.read.format("delta").load(path)
        stats = data.groupBy("kafka_topic", "kafka_partition").agg(
            F.min("kafka_offset"), F.max("kafka_offset"), F.count("*"),
            F.count_distinct("kafka_offset"),
        )
        actual = {(r[0], r[1]): tuple(r[2:]) for r in stats.collect()}
        if actual != expected:
            raise ValueError(f"Offsets incorrects {actual} attendus {expected}")
        print(f"Passage {attempt + 1} — {actual}", flush=True)


if __name__ == "__main__":
    session = get_spark_session(app_name="validate-bronze-stream", with_kafka=True)
    try:
        validate(session)
    finally:
        session.stop()
