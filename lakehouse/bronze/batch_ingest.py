"""Ingestion locale Bronze par groupes de lots et MERGE Delta insert-only."""

import argparse
import json
from dataclasses import asdict, dataclass
from functools import reduce
from itertools import islice
from pathlib import Path
from time import perf_counter
from uuid import uuid4

import yaml
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, functions as F

from lakehouse.spark_session import get_spark_session

from .reader import BRONZE_SCHEMA, iter_bronze_frames


@dataclass(frozen=True)
class IngestStats:
    """Les doublons du lot comptent dans les lignes lues mais non insérées."""

    rows_read: int
    rows_inserted: int
    rows_already_present: int
    duration_seconds: float


def _open_target(spark: SparkSession, source: Path, target: Path) -> DeltaTable | None:
    if source == target or target in source.parents or source in target.parents:
        raise ValueError(f"La destination Bronze chevauche le fichier source : {target}")
    if any((parent / "_delta_log").is_dir() for parent in target.parents):
        raise ValueError(f"La destination Bronze se trouve dans une autre table Delta : {target}")
    if not target.exists():
        return None
    if not target.is_dir():
        raise ValueError(f"La destination Bronze doit être un répertoire : {target}")
    if not (target / "_delta_log").is_dir() and not any(target.iterdir()):
        return None
    if not DeltaTable.isDeltaTable(spark, str(target)):
        raise ValueError(f"La destination Bronze n'est pas une table Delta : {target}")
    return _check_schema(DeltaTable.forPath(spark, str(target)), target)


def _check_schema(table: DeltaTable, path: Path) -> DeltaTable:
    actual = {field.name: (field.dataType, field.nullable) for field in table.toDF().schema}
    expected = {field.name: (field.dataType, field.nullable) for field in BRONZE_SCHEMA}
    if actual != expected:
        raise ValueError(f"Schéma Delta incompatible avec Bronze : {path}")
    return table


def _create_target(spark: SparkSession, target: Path) -> DeltaTable:
    table = (
        DeltaTable.createIfNotExists(spark)
        .location(str(target))
        .addColumns(BRONZE_SCHEMA)
        .property("delta.isolationLevel", "Serializable")
        .execute()
    )
    return _check_schema(table, target)


def _merge_group(
    spark: SparkSession, table: DeltaTable, path: Path, batch: DataFrame
) -> tuple[int, int]:
    unique = batch.dropDuplicates(["technical_id"])
    existing = table.toDF().select("technical_id").distinct().withColumn("_seen", F.lit(True))
    stats = batch.select("technical_id").join(existing, "technical_id", "left").agg(
        F.count("*").alias("rows_read"),
        F.max(F.col("_seen").isNull().cast("int")).alias("has_new"),
    ).first()
    if not stats.has_new:
        return stats.rows_read, 0

    # Le MERGE SQL de Delta 3.2 expose les métriques de sa propre transaction.
    view = f"bronze_incoming_{uuid4().hex}"
    unique.coalesce(1).createOrReplaceTempView(view)
    try:
        target = str(path).replace("`", "``")
        metrics = spark.sql(f"""
            MERGE INTO delta.`{target}` AS stored
            USING {view} AS incoming
            ON stored.technical_id = incoming.technical_id
            WHEN NOT MATCHED THEN INSERT *
        """).first()
        return stats.rows_read, int(metrics.num_inserted_rows)
    finally:
        spark.catalog.dropTempView(view)


def ingest_bronze(
    spark: SparkSession,
    input_path: str | Path,
    output_path: str | Path,
    *,
    source: str,
    mode: str,
    source_namespace: str,
    batch_size: int = 1_000,
    batches_per_merge: int = 10,
) -> IngestStats:
    """Ingère un fichier immuable. Une relance reprend les lots non validés."""
    if batches_per_merge < 1:
        raise ValueError("batches_per_merge doit être strictement positif")

    started = perf_counter()
    target_path = Path(output_path).resolve()
    target = _open_target(spark, Path(input_path).resolve(), target_path)
    rows_read = rows_inserted = 0
    frames = iter_bronze_frames(
        spark, input_path, source=source, mode=mode,
        source_namespace=source_namespace, batch_size=batch_size,
    )
    try:
        while group := list(islice(frames, batches_per_merge)):
            if target is None:
                target = _create_target(spark, target_path)
            batch = reduce(DataFrame.unionByName, group)
            read, inserted = _merge_group(spark, target, target_path, batch)
            rows_read += read
            rows_inserted += inserted
        if target is None:
            _create_target(spark, target_path)
    finally:
        frames.close()

    return IngestStats(rows_read, rows_inserted, rows_read - rows_inserted, perf_counter() - started)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Ingérer un fichier JSONL dans Bronze Delta.")
    parser.add_argument("stream", choices=("aviation", "weather"))
    parser.add_argument("--config", type=Path, default=Path("configs/lakehouse.yaml"))
    args = parser.parse_args(argv)

    config = yaml.safe_load(args.config.read_text(encoding="utf-8"))["bronze"]
    stream = config[args.stream]
    if stream.get("partition_by"):
        parser.error("L'ingestion Bronze actuelle attend une destination non partitionnée.")
    spark = get_spark_session(app_name=f"bronze-batch-{args.stream}")
    try:
        stats = ingest_bronze(
            spark, stream["input_path"], stream["output_path"],
            source=stream["source"], mode=stream["mode"],
            source_namespace=stream["source_namespace"], batch_size=config["batch_size"],
        )
        print(json.dumps(asdict(stats), sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
