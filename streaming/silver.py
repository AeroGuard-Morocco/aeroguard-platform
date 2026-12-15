"""Silver des messages historiques reçus par Kafka, depuis la table Bronze."""

import argparse
from pathlib import Path

import yaml
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse.dq.quarantine import write_quarantine
from lakehouse.silver.transform import KEYS, annotate, unique_valid
from lakehouse.spark_session import get_spark_session
from replay.simulator import routes
from streaming.bronze import CONFIG


def process(batch, feed, config):
    settings = config["streaming"]
    prefix = "test.j3." if feed == "test" else ""
    topics = {dataset: prefix + topic for dataset, (topic, _) in routes().items()}
    unknown = F.col("kafka_topic").isNull() | ~F.col("kafka_topic").isin(*topics.values())
    if not batch.filter(unknown).isEmpty():
        raise ValueError("Topic Bronze inattendu, vérifier le routage avant reprise")
    for dataset, name in topics.items():
        source = config["bronze"][dataset]
        records = batch.filter(F.col("kafka_topic") == name).withColumns({
            "source": F.lit(source["source"]), "mode": F.lit("replay"),
        })
        if records.isEmpty():
            continue
        checked = annotate(records, dataset, replay=True).persist()
        try:
            write_quarantine(
                checked, Path(settings["quarantine_root"]) / feed / dataset,
                processing_context="replay", source_namespace=f"kafka.{feed}.{dataset}",
            )
            valid = unique_valid(checked, dataset)
            path = Path(settings["silver_root"]) / feed / dataset
            kind = f"silver-kafka-{feed}-{dataset}-v1"
            table = (DeltaTable.createIfNotExists(batch.sparkSession).location(str(path.resolve()))
                     .property("aeroguard.tableKind", kind).addColumns(valid.schema).execute())
            if (table.detail().first().properties.get("aeroguard.tableKind") != kind
                    or table.toDF().dtypes != valid.dtypes):
                raise ValueError(f"Destination Silver incompatible {path}")
            condition = " AND ".join(f"t.{k} = s.{k}" for k in KEYS[dataset])
            (table.alias("t").merge(valid.alias("s"), condition)
             .whenNotMatchedInsertAll().execute())
        finally:
            checked.unpersist()


def start(spark, feed, config, available_now=False):
    if feed not in ("test", "replay"):
        raise ValueError("Seuls les flux historiques test et replay sont pris en charge")
    settings = config["streaming"]
    roots = [(Path(settings[key]) / feed).resolve() for key in
             ("bronze_root", "silver_root", "quarantine_root", "silver_checkpoint_root")]
    if any(a == b or a in b.parents for i, a in enumerate(roots)
           for j, b in enumerate(roots) if i != j):
        raise ValueError("Les chemins du flux doivent être disjoints")
    bronze, _, _, checkpoint = roots
    stream = spark.readStream.format("delta").load(str(bronze))
    writer = (stream.writeStream.queryName(f"silver_{feed}")
              .option("checkpointLocation", str(checkpoint))
              .foreachBatch(lambda batch, epoch: process(batch, feed, config)))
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
    spark = get_spark_session(app_name=f"silver-{args.feed}")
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
