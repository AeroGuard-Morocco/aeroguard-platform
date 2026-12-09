"""Fabrique de session Spark pour la plateforme AeroGuard.

Fournit ``get_spark_session()``, unique point d'entrée pour créer la session
Spark 3.5.3 + Delta Lake 3.2.0, calibrée pour un Mac Intel (local[2], mémoire
driver maîtrisée, shuffle partitions réduits).

Aucune session Spark n'est démarrée à l'import du module : la session n'est
créée qu'à l'appel explicite de ``get_spark_session()``.
"""
from __future__ import annotations

import os
import sys
from typing import Any, Dict, Optional

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

# Coordonnées du connecteur Kafka, alignées sur Spark 3.5.3 (Scala 2.12).
KAFKA_CONNECTOR_PACKAGE = (
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
)

# Version de Spark attendue, à titre de garde-fou documentaire.
EXPECTED_SPARK_VERSION = "3.5.3"

# Valeurs par défaut calibrées pour un Mac Intel 16 Go (Kafka et MongoDB
# tournant par ailleurs dans Docker).
DEFAULT_MASTER = "local[2]"
DEFAULT_DRIVER_MEMORY = "3g"
DEFAULT_SHUFFLE_PARTITIONS = "4"


def get_spark_session(
    app_name: str = "AeroGuard",
    master: str = DEFAULT_MASTER,
    driver_memory: str = DEFAULT_DRIVER_MEMORY,
    shuffle_partitions: str = DEFAULT_SHUFFLE_PARTITIONS,
    with_kafka: bool = False,
    extra_configs: Optional[Dict[str, Any]] = None,
) -> SparkSession:
    """Créer (ou réutiliser) la session Spark configurée pour AeroGuard.

    Parameters
    ----------
    app_name:
        Nom de l'application Spark (visible dans les logs et Spark UI).
    master:
        Mode de déploiement. Par défaut ``local[2]`` : deux cœurs, suffisant
        pour la volumétrie du projet et compatible avec les autres processus
        (Kafka, MongoDB) sur un Mac Intel.
    driver_memory:
        Mémoire du driver. ``3g`` par défaut ; à laisser tel quel avec 16 Go
        de RAM au total.
    shuffle_partitions:
        ``spark.sql.shuffle.partitions``. Réduit à ``4`` car la valeur par
        défaut de Spark (200) épuise inutilement un poste Intel.
    with_kafka:
        Active le connecteur Kafka ``spark-sql-kafka-0-10_2.12:3.5.3``.
        Désactivé par défaut : le premier jalon (Task 1) ne consomme pas
        Kafka, et le connecteur entraîne un téléchargement Ivy au premier
        démarrage.
    extra_configs:
        Dictionnaire de configurations Spark supplémentaires, appliquées en
        dernier (elles peuvent donc surcharger les valeurs par défaut).
        Les coordonnées dans ``spark.jars.packages`` s'ajoutent à Delta et
        au connecteur Kafka si celui-ci est activé.

    Returns
    -------
    SparkSession
        Session active, avec les extensions et le catalogue Delta Lake.

    Notes
    -----
    ``getOrCreate`` est utilisé : si une session Spark existe déjà dans le
    processus (mêmes réglages), elle est réutilisée ; les réglages passés
    ici ne s'appliquent qu'à la création. Pour forcer une autre
    configuration, arrêter d'abord la session existante
    (``SparkSession.getActiveSession().stop()``).
    En mode local, les nouveaux workers Python utilisent l'interpréteur
    du processus qui crée la session.
    """
    builder: SparkSession.Builder = SparkSession.builder.appName(app_name)

    configs: Dict[str, str] = {
        "spark.master": master,
        "spark.driver.memory": driver_memory,
        "spark.sql.shuffle.partitions": str(shuffle_partitions),
        # Fuseau horaire de référence pour toutes les conversions temporelles.
        "spark.sql.session.timeZone": "UTC",
        # Extensions et catalogue Delta Lake 3.2.0.
        "spark.sql.extensions": (
            "io.delta.sql.DeltaSparkSessionExtension"
        ),
        "spark.sql.catalog.spark_catalog": (
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        ),
    }

    if extra_configs:
        configs.update({k: str(v) for k, v in extra_configs.items()})

    extra_packages = [KAFKA_CONNECTOR_PACKAGE] if with_kafka else []
    for package in configs.pop("spark.jars.packages", "").split(","):
        package = package.strip()
        if package and package not in extra_packages:
            extra_packages.append(package)

    for key, value in configs.items():
        builder = builder.config(key, value)

    # Rattache les jars du package pip delta-spark (aucune dépendance
    # supplémentaire à installer : delta-spark est déjà dans requirements).
    builder = configure_spark_with_delta_pip(
        builder, extra_packages=extra_packages
    )
    effective_master = configs["spark.master"]
    if effective_master == "local" or effective_master.startswith("local["):
        # PySpark lit PYSPARK_PYTHON à la création du SparkContext.
        previous_python = os.environ.get("PYSPARK_PYTHON")
        os.environ["PYSPARK_PYTHON"] = sys.executable
        try:
            spark = builder.getOrCreate()
        finally:
            if previous_python is None:
                os.environ.pop("PYSPARK_PYTHON", None)
            else:
                os.environ["PYSPARK_PYTHON"] = previous_python
    else:
        spark = builder.getOrCreate()

    if spark.version != EXPECTED_SPARK_VERSION:
        # Avertissement non bloquant : on ne cascade pas de montée de
        # version arbitraire, on signale l'écart pour arbitrage.
        print(
            f"[aeroguard] Avertissement : Spark {spark.version} détecté, "
            f"{EXPECTED_SPARK_VERSION} attendu."
        )

    return spark
