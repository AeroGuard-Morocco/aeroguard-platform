#!/bin/bash
# Contrôles locaux avec un MongoDB éphémère, sans identifiants OpenSky.
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH="$PWD/.venv/m1-deps"
export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
export SPARK_LOCAL_IP=127.0.0.1 AEROGUARD_DEMO=0
python_bin=.venv/bin/python
docker compose --profile '*' config -q
docker compose -f docker-compose.demo.yml config -q
"$python_bin" -m scripts.check_ci_contract
"$python_bin" -m pytest -q tests/test_{iceberg_new_pipeline,pipeline_orchestration,demo_fixtures,stream_checks,live,live_session,benchmark_replay,features,replay,ui_professional,professional}.py
RUN_ICEBERG_IT=1 "$python_bin" -m pytest -q tests/test_iceberg_spark_integration.py
"$python_bin" -m scripts.check_scoring --evaluation reports/ml_holdout_evaluation.json \
    --output data/local_m1/scoring.json
mongo=$(docker run --rm -d -p 127.0.0.1::27017 mongo:7.0)
trap 'docker stop "$mongo" >/dev/null' EXIT
address=$(docker port "$mongo" 27017/tcp)
export MONGO_URI="mongodb://$address" MONGO_DATABASE=aeroguard_test_replay
RUN_MONGO_IT=1 "$python_bin" -m pytest -q tests/test_mongo_dashboard_it.py
"$python_bin" -m scripts.check_dashboard
