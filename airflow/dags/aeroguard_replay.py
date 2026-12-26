"""Manual bounded historical replay for an integration demo.

Run Flink and the Mongo sink FIRST. Publish historical weather before flights.
The waiting interval is a practical compromise, not an event-time correction.
"""
from __future__ import annotations
import os
from datetime import datetime, timedelta, timezone
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

ROOT = os.getenv("AEROGUARD_ROOT", "/opt/aeroguard")
DATE_ENV = {"AEROGUARD_REPLAY_DATE": "{{ params.replay_date }}"}

with DAG(
    dag_id="aeroguard_replay_demo",
    description="Rejeu date configurable apres envoi meteo (manuel, borne)",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"replay_date": "2024-06-01"},
    default_args={"owner": "AeroGuard-Team", "retries": 0},
    tags=["AeroGuard", "replay", "integration"],
) as dag:
    healthcheck = BashOperator(task_id="01_services_disponibles", cwd=ROOT,
        bash_command="python -m scripts.stream_health", do_xcom_push=False)
    send_weather = BashOperator(task_id="02_publier_meteo_historique", cwd=ROOT,
        bash_command="python -m scripts.pipeline replay-weather", env=DATE_ENV,
        append_env=True, do_xcom_push=False)
    wait = BashOperator(task_id="03_flink_absorbe_meteo", cwd=ROOT,
        bash_command="sleep 20", do_xcom_push=False)
    send_flights = BashOperator(task_id="04_rejouer_avions_bornes", cwd=ROOT,
        bash_command="python -m scripts.pipeline replay-flights", env=DATE_ENV,
        append_env=True, do_xcom_push=False)
    healthcheck >> send_weather >> wait >> send_flights
