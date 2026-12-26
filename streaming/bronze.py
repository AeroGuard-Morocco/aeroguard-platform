"""Capture Kafka brute vers Delta avec reprise par checkpoint Spark."""

import argparse
import os
from pathlib import Path

import yaml
from pyspark.sql import functions as F

from lakehouse.spark_session import get_spark_session

CONFIG = Path(__file__).resolve().parents[1] / "configs"


def subscriptions(feed):
    topics = yaml.safe_load((CONFIG / "topics.yaml").read_text())["topics"]
    if feed == "live":
        return [t["name"] for t in topics if t.get("observed_context") == "live"]
    if feed not in ("replay", "test"):
        raise ValueError("Flux inconnu")
    prefix = "test.j3." if feed == "test" else ""
    return [prefix + t["name"] for t in topics if "replay_dataset" in t]


def project(records):
    return records.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("timestampType").alias("kafka_timestamp_type"),
        F.col("key").alias("kafka_key"),
        F.col("headers").alias("kafka_headers"),
        F.col("value").alias("raw_value"),
        F.col("value").cast("string").alias("raw_payload"),
        F.current_timestamp().alias("ingest_ts"),
    )


def start(spark, feed, servers, settings, available_now=False):
    output = (Path(settings["bronze_root"]) / feed).resolve()
    checkpoint = (Path(settings["checkpoint_root"]) / feed).resolve()
    if output == checkpoint or output in checkpoint.parents or checkpoint in output.parents:
        raise ValueError("Table et checkpoint doivent être séparés")
    if any((checkpoint / "commits").glob("[0-9]*")) and not (output / "_delta_log").exists():
        raise ValueError("Checkpoint présent sans table Delta correspondante")
    if (output / "_delta_log").exists() and not (checkpoint / "metadata").exists():
        raise ValueError("Table existante sans checkpoint de reprise")
    topics = subscriptions(feed)
    if not topics:
        raise ValueError("Aucun topic configuré")
    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", servers)
              .option("subscribe", ",".join(topics))
              .option("startingOffsets", "earliest")
              .option("failOnDataLoss", "true")
              .option("includeHeaders", "true")
              .option("maxOffsetsPerTrigger", settings["max_offsets_per_trigger"])
              .load())
    writer = (project(source).writeStream.format("delta").outputMode("append")
              .queryName(f"bronze_{feed}").option("checkpointLocation", str(checkpoint)))
    if available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="10 seconds")
    return writer.start(str(output))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("feed", choices=["test", "replay", "live"])
    parser.add_argument("--available-now", action="store_true")
    parser.add_argument("--servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    args = parser.parse_args()
    settings = yaml.safe_load((CONFIG / "lakehouse.yaml").read_text())["streaming"]
    spark = get_spark_session(app_name=f"bronze-{args.feed}", with_kafka=True)
    try:
        query = start(spark, args.feed, args.servers, settings, args.available_now)
        try:
            query.awaitTermination()
        except KeyboardInterrupt:
            query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
