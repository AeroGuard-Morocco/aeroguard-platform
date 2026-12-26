"""Actualisation Silver par cellule et heure touchées dans l’un des deux flux."""

import argparse
from pathlib import Path

import yaml

from lakehouse.silver.enrich import enrich, merge_enriched, with_weather_keys
from lakehouse.spark_session import get_spark_session
from streaming.bronze import CONFIG

KEYS = ["grid_id", "weather_hour"]


def refresh(changes, root, options, feed):
    spark = changes.sparkSession
    keys = changes.distinct().persist()
    try:
        if keys.isEmpty():
            return
        # Relire toutes les versions des cellules modifiées, y compris quand
        # une ancienne collecte arrive après une version plus récente.
        aviation = with_weather_keys(spark.read.format("delta").load(str(root / "aviation")))
        weather = spark.read.format("delta").load(str(root / "weather"))
        data = enrich(aviation.join(keys, KEYS, "left_semi"),
                      weather.join(keys, KEYS, "left_semi"),
                      options["weather_source"], options["altitude_tolerance_m"]).persist()
        try:
            merge_enriched(data, root / "aviation_enriched", f"silver-enriched-{feed}-v1")
        finally:
            data.unpersist()
    finally:
        keys.unpersist()


def start(spark, feed, config, available_now=False):
    if feed not in ("test", "replay"):
        raise ValueError("Flux historique requis")
    settings = config["streaming"]
    options = config["silver"]["enriched"]
    root = (Path(settings["silver_root"]) / feed).resolve()
    checkpoint = (Path(settings["enrichment_checkpoint_root"]) / feed).resolve()
    if root == checkpoint or root in checkpoint.parents or checkpoint in root.parents:
        raise ValueError("Checkpoint et tables doivent être séparés")
    if any((checkpoint / "commits").glob("[0-9]*")) and not (
            root / "aviation_enriched" / "_delta_log").exists():
        raise ValueError("Checkpoint existant sans sortie enrichie")
    aviation = spark.readStream.format("delta").load(str(root / "aviation"))
    weather = spark.readStream.format("delta").load(str(root / "weather"))
    changes = with_weather_keys(aviation).select(*KEYS).unionByName(weather.select(*KEYS))
    writer = (changes.writeStream.queryName(f"enrichment_{feed}")
              .option("checkpointLocation", str(checkpoint))
              .foreachBatch(lambda batch, epoch: refresh(batch, root, options, feed)))
    if available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="10 seconds")
    return writer.start()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("feed", choices=["test", "replay"])
    parser.add_argument("--available-now", action="store_true")
    args = parser.parse_args()
    config = yaml.safe_load((CONFIG / "lakehouse.yaml").read_text())
    spark = get_spark_session(app_name=f"enrichment-{args.feed}")
    try:
        query = start(spark, args.feed, config, args.available_now)
        try:
            query.awaitTermination()
        except KeyboardInterrupt:
            query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
