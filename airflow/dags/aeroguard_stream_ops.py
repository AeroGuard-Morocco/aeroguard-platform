"""Periodic observability DAG; no infinite stream workers inside Airflow.

Kafka/Flink/Mongo are started by Docker Compose. This task only observes them.
"""
from __future__ import annotations
import os
from datetime import datetime, timedelta, timezone
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(
    dag_id="aeroguard_streaming_monitor",
    description="Controle Kafka, Flink job RUNNING et MongoDB; produit un rapport de sante",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule=os.getenv("AEROGUARD_STREAM_SCHEDULE", "@hourly") or None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "AeroGuard-Team", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["AeroGuard", "Kafka", "Flink", "MongoDB", "monitoring"],
) as dag:
    check_stream = BashOperator(
        task_id="check_kafka_flink_mongo",
        cwd=os.getenv("AEROGUARD_ROOT", "/opt/aeroguard"),
        bash_command="python -m scripts.stream_health && python -m scripts.verify_live_e2e",
        execution_timeout=timedelta(minutes=5),
        do_xcom_push=False,
    )
