"""Rejouer Bronze J3 et contrôler les deux sorties par rapport au lot J2."""

from pathlib import Path

import yaml
from pyspark.sql import functions as F

from lakehouse.silver.transform import KEYS
from lakehouse.spark_session import get_spark_session
from streaming.silver import CONFIG, start


def validate(spark):
    config = yaml.safe_load((CONFIG / "lakehouse.yaml").read_text())
    settings = config["streaming"]

    def read(path):
        return spark.read.format("delta").load(str(path))

    bronze = read(Path(settings["bronze_root"]) / "test")
    for attempt in range(2):
        query = start(spark, "test", config, available_now=True)
        query.awaitTermination()
        for dataset, expected in (("aviation", 109892), ("weather", 46080)):
            actual = read(Path(settings["silver_root"]) / "test" / dataset)
            reference = read(config["silver"][dataset]["output_path"])
            keys = KEYS[dataset]
            count = actual.count()
            if count != expected or reference.count() != expected:
                raise ValueError(f"Volume incorrect pour {dataset} — {count}")
            if reference.select(*keys).exceptAll(actual.select(*keys)).take(1):
                raise ValueError(f"Clés différentes du batch pour {dataset}")
            coords = ["kafka_topic", "kafka_partition", "kafka_offset"]
            if actual.join(bronze, coords, "left_anti").take(1):
                raise ValueError("Provenance Kafka absente de Bronze")
            if actual.filter(~F.col("processing_context").eqNullSafe("replay")).take(1):
                raise ValueError("Contexte de traitement incorrect")
            quarantine = Path(settings["quarantine_root"]) / "test" / dataset
            if (quarantine / "_delta_log").exists() and read(quarantine).take(1):
                raise ValueError(f"Rejets inattendus pour {dataset}")
            print(f"Passage {attempt + 1} — {dataset} {count}", flush=True)
    print("Lignes Bronze", bronze.count())


if __name__ == "__main__":
    session = get_spark_session(app_name="validate-silver-stream")
    try:
        validate(session)
    finally:
        session.stop()
