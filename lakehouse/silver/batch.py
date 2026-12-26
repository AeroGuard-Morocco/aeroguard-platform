"""Publication locale des tables Delta Silver historiques."""

import argparse
import json
from pathlib import Path

import yaml
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from lakehouse.dq.quarantine import write_quarantine
from lakehouse.dq.reporting import build_dq_report
from lakehouse.spark_session import get_spark_session
from .transform import KEYS, annotate, unique_valid


def publish(spark: SparkSession, dataset: str, config: dict) -> dict:
    source = config["bronze"][dataset]
    target = config["silver"][dataset]
    paths = [Path(p).resolve() for p in (source["output_path"], target["output_path"],
                                         target["quarantine_path"])]
    if any(a == b or a in b.parents for i, a in enumerate(paths)
           for j, b in enumerate(paths) if i != j):
        raise ValueError("Les trois tables doivent avoir des chemins disjoints")
    bronze, silver, quarantine = paths
    data = spark.read.format("delta").load(str(bronze))
    checked = annotate(data, dataset).persist()
    try:
        report = build_dq_report(checked)
        valid = unique_valid(checked, dataset)
        report["unique_valid"] = valid.count()
        report["duplicates"] = report["valid"] - report["unique_valid"]
        kind = f"silver-{dataset}-v1"
        table = (DeltaTable.createIfNotExists(spark).location(str(silver))
                 .property("aeroguard.tableKind", kind).addColumns(valid.schema).execute())
        if (table.detail().first().properties.get("aeroguard.tableKind") != kind
                or table.toDF().dtypes != valid.dtypes):
            raise ValueError(f"Table Silver incompatible dans {silver}")
        write_quarantine(checked, quarantine, processing_context="batch",
                         source_namespace=source["source_namespace"],
                         record_id_column="technical_id")
        condition = " AND ".join(f"t.{k} = s.{k}" for k in KEYS[dataset])
        (table.alias("t").merge(valid.alias("s"), condition)
         .whenNotMatchedInsertAll().execute())
        return report
    finally:
        checked.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", choices=KEYS)
    parser.add_argument("--config", type=Path, default=Path("configs/lakehouse.yaml"))
    args = parser.parse_args()
    spark = get_spark_session(app_name="silver-batch")
    try:
        report = publish(spark, args.dataset, yaml.safe_load(args.config.read_text()))
        print(json.dumps(report, ensure_ascii=False))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
