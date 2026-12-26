"""Contrôle en lecture seule des cinq tables Delta du lot historique J2."""

import json
from pathlib import Path

import yaml
from pyspark.sql import functions as F

from lakehouse.silver.enrich import compare_reference
from lakehouse.silver.transform import KEYS
from lakehouse.spark_session import get_spark_session


def validate(spark):
    config = yaml.safe_load(Path("configs/lakehouse.yaml").read_text())

    def read(layer, name):
        return spark.read.format("delta").load(config[layer][name]["output_path"])

    def check_keys(data, keys, expected):
        counts = data.agg(F.count("*"), F.count_distinct(*keys)).first()
        if tuple(counts) != (expected, expected):
            raise ValueError(f"Cardinalité ou unicité incorrecte pour {keys} {counts}")

    report = {}
    for name, expected in (("aviation", 109892), ("weather", 46080)):
        bronze = read("bronze", name)
        silver = read("silver", name)
        check_keys(bronze, ["technical_id"], expected)
        check_keys(silver, KEYS[name], expected)
        if bronze.select("technical_id").exceptAll(silver.select("technical_id")).take(1):
            raise ValueError(f"Traçabilité Bronze incomplète pour {name}")
        report[name] = expected

    enriched = read("silver", "enriched")
    check_keys(enriched, KEYS["aviation"], report["aviation"])
    weather_keys = ["weather_version_id", "grid_id", "weather_hour"]
    if enriched.join(read("silver", "weather"), weather_keys, "left_anti").take(1):
        raise ValueError("Version météo introuvable pour la cellule et l’heure")
    reference = config["silver"]["enriched"]["reference_path"]
    differences = compare_reference(enriched, reference)
    if any(differences.values()):
        raise ValueError(f"Écarts historiques {differences}")
    return {**report, **differences}


if __name__ == "__main__":
    session = get_spark_session(app_name="validate-silver-history")
    try:
        print(json.dumps(validate(session)))
    finally:
        session.stop()
