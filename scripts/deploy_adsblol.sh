#!/usr/bin/env bash
# Run on a provisioned Ubuntu host, from the existing Compose project.
set -euo pipefail
cd "$HOME/aeroguard-platform"
[[ $(git rev-parse HEAD) == "$1" && -f .env ]]
dc() {
  docker compose -f docker-compose.yml -f docker-compose.adsblol.yml \
    --profile live --profile streaming --profile dashboard --profile airflow "$@"
}
dc config -q
dc build flight-producer dashboard flink-jobmanager airflow
dc run --rm --no-deps --user "$(id -u):0" airflow python -c 'from streaming.scoring_core import ModelBundle; assert len(ModelBundle("ml/models").models) == 6'
dc up -d --no-recreate kafka mongodb
dc run --rm --no-deps mongo-sink python -m scripts.create_topics
job=$(curl -fsS http://127.0.0.1:8081/jobs/overview | python3 -c '
import json,sys
jobs=[j for j in json.load(sys.stdin)["jobs"] if j["state"] not in ("FINISHED","CANCELED","FAILED")]
if len(jobs)!=1 or jobs[0]["state"]!="RUNNING" or jobs[0]["name"]!="AeroGuard Kafka-Weather-ML-Flink":
    sys.exit("Expected one running AeroGuard job on dedicated Flink")
print(jobs[0]["jid"])')
dc exec -T flink-jobmanager flink stop -p file:///opt/flink/checkpoints/savepoints "$job" | tee "$HOME/savepoint-$job.log"
savepoint=$(grep -oE 'file:/+opt/flink/checkpoints/savepoints/savepoint-[[:alnum:]-]+' "$HOME/savepoint-$job.log" | tail -1)
test -n "$savepoint"
dc up -d --no-deps flink-jobmanager flink-taskmanager mongo-sink dashboard weather-producer
curl -fsS --retry 24 --retry-all-errors --retry-delay 5 http://127.0.0.1:8081/overview >/dev/null
dc exec -T flink-jobmanager flink run -d -s "$savepoint" -py /opt/flink/usrlib/streaming/flink_job.py
since=$(date +%s)
dc up -d --no-deps flight-producer
for i in {1..15}; do
  sleep 40
  if dc run --rm --no-deps --user "$(id -u):0" -e FLIGHT_PROVIDER=flyitalyadsb -e LIVE_CHECK_SINCE="$since" airflow python -m scripts.verify_live_e2e --report reports/ec2_live_e2e.json &&
     python3 -c 'import json; assert json.load(open("reports/ec2_live_e2e.json"))["ml"] == "PASS"'; then
    exit 0
  fi
done
exit 1
