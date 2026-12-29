"""Session Spark Iceberg, isolee de l'ancienne implementation Delta Lake.

Utiliser Python 3.11 + PySpark 3.5.3 + Java 17. Le premier demarrage
telecharge le runtime Iceberg depuis Maven Central.
"""
from __future__ import annotations

import os
from pathlib import Path
from pyspark.sql import SparkSession

ICEBERG_VERSION = os.getenv("ICEBERG_VERSION", "1.12.0")
ICEBERG_PACKAGE = f"org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:{ICEBERG_VERSION}"
ROOT = Path(__file__).resolve().parents[1]


def create_spark(app_name="AeroGuard-Iceberg", warehouse=None):
    warehouse = Path(warehouse or os.getenv("AEROGUARD_WAREHOUSE", ROOT / "data/iceberg_warehouse")).resolve()
    warehouse.mkdir(parents=True, exist_ok=True)
    # Hadoop catalog: autonome sur un poste de travail; warehouse partage
    # entre processus Spark, pas un catalogue multi-machine en production.
    return (
        SparkSession.builder
        .appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "3g"))
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.repositories", "https://repo.maven.apache.org/maven2")
        .config("spark.jars.packages", ICEBERG_PACKAGE)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.ag", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.ag.type", "hadoop")
        .config("spark.sql.catalog.ag.warehouse", warehouse.as_uri())
        .config("spark.sql.defaultCatalog", "ag")
        .getOrCreate()
    )
