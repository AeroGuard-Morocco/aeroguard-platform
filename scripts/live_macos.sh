#!/bin/bash
# Local macOS test with bounded provider calls. No automatic fault injection.
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ $# -gt 1 || ( $# == 1 && "$1" != "--prepare" ) ]]; then
    echo "Usage: $0 [--prepare]" >&2
    exit 2
fi
export PYTHONPATH="$PWD/.venv/m1-deps"
export KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092 MONGO_URI=mongodb://127.0.0.1:27018
export MONGO_DATABASE=aeroguard_morocco AEROGUARD_DEMO=0
export FLINK_REST_URL=http://127.0.0.1:8081 DASHBOARD_URL=http://127.0.0.1:8501
export DASHBOARD_PORT=8501 AEROGUARD_MODEL_SUBDIR=models
py=.venv/bin/python
compose=(docker compose --profile streaming --profile dashboard)
"$py" -c 'import streamlit, confluent_kafka; from streaming.scoring_core import ModelBundle; b=ModelBundle("ml/models"); assert len(b.models)==6, "Modèles incomplets"'
if docker compose --profile live ps --services --status running | grep -Eq '^(flight|weather)-producer$'; then
    echo "Un producteur live est déjà actif." >&2
    exit 1
fi
"${compose[@]}" up -d --no-recreate kafka mongodb flink-jobmanager flink-taskmanager mongo-sink dashboard
"$py" -m scripts.create_topics
curl -fsS --retry 12 --retry-connrefused --retry-delay 3 "$FLINK_REST_URL/overview" >/dev/null
active=$(curl -fsS "$FLINK_REST_URL/jobs/overview" | "$py" -c '
import json, sys
jobs = [j for j in json.load(sys.stdin)["jobs"] if j["state"] not in {"FAILED","FINISHED","CANCELED"}]
print(len(jobs))')
if [[ "$active" == 0 ]]; then
    "${compose[@]}" exec -T flink-jobmanager flink run -d -py /opt/flink/usrlib/streaming/flink_job.py
fi
for attempt in {1..30}; do
    if "$py" -c 'from scripts.check_recovery import dedicated_job; print(dedicated_job())' 2>/dev/null; then
        break
    fi
    sleep 2
done
"$py" -c 'from scripts.check_recovery import dedicated_job; dedicated_job()'
curl -fsS "$DASHBOARD_URL/_stcore/health"
if [[ "${1:-}" == --prepare ]]; then
    echo " Services prêts. Aucune collecte lancée."
    exit 0
fi
out=data/live_runs/$(date +%s)
"$py" -u -m scripts.live_session --folder "$out"
status=0
"$py" -m scripts.audit_live_session "$out" || status=1
"$py" -m scripts.verify_live_e2e --report "$out/live_e2e.json" || status=1
echo "Rapports dans $out"
exit "$status"
