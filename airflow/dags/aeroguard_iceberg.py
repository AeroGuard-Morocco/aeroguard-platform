"""AeroGuard complete batch DAG: API opt-in -> Iceberg -> DQ -> ML -> publish.

Airflow 3.4.x; the worker must mount the same local warehouse and repo. This is
an academic LOCAL catalog, so only one active Spark writer is permitted.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

ROOT = os.getenv("AEROGUARD_ROOT", "/opt/aeroguard")
SCHEDULE = os.getenv("AEROGUARD_BATCH_SCHEDULE", "").strip() or None
DEFAULT_ARGS = {"owner": "AeroGuard-Team", "retries": 1, "retry_delay": timedelta(minutes=2)}

with DAG(
    dag_id="aeroguard_iceberg_medallion",
    description="Collecte (opt-in), controle, Bronze, Silver Spark, Gold KPI/ML, validation et publication",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule=SCHEDULE,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["AeroGuard", "Iceberg", "Spark", "ML", "pipeline-complet"],
) as dag:
    def stage(task_id, stage, minutes=90):
        return BashOperator(
            task_id=task_id,
            cwd=ROOT,
            bash_command=f"python -m scripts.pipeline {stage}",
            execution_timeout=timedelta(minutes=minutes),
            do_xcom_push=False,
        )

    collect = stage("01_collecte_api_optionnelle", "collect", 120)
    preflight = stage("02_validation_sources_et_lfs", "preflight", 5)
    bronze = stage("03_iceberg_bronze", "bronze", 120)
    qa_bronze = stage("04_qualite_bronze", "gate-bronze", 30)
    silver = stage("05_spark_silver_normalisation_meteo", "silver", 120)
    qa_silver = stage("06_qualite_silver", "gate-silver", 30)
    gold = stage("07_iceberg_gold_kpi_features", "gold", 120)
    qa_gold = stage("08_qualite_gold", "gate-gold", 30)
    train = stage("09_entrainement_ml_et_evaluation", "train", 120)
    eval_holdout = stage("10_evaluation_independante_holdout", "evaluate", 40)
    qa_models = stage("11_validation_bundle_ml", "gate-models", 10)
    publish = stage("12_publication_manifest_et_rapports", "publish", 10)

    collect >> preflight >> bronze >> qa_bronze >> silver >> qa_silver \
        >> gold >> qa_gold >> train >> eval_holdout >> qa_models >> publish
