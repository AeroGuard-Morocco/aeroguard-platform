#!/bin/bash
# Start a disposable, port-free copy of the streaming stack.
set -euo pipefail
cd "$(dirname "$0")/.."
project="agbench-$(date +%s)-$$"
out="data/benchmarks/$project"
mkdir -p "$out"
echo "$out"
compose=(docker compose -p "$project" -f docker-compose.yml -f docker-compose.benchmark.yml --profile streaming)
"${compose[@]}" config -q
trap '"${compose[@]}" down --volumes' EXIT
"${compose[@]}" up -d --no-build kafka mongodb flink-jobmanager flink-taskmanager
"${compose[@]}" exec -T --user root flink-jobmanager chown flink:flink /opt/flink/checkpoints
"${compose[@]}" run --rm --no-deps mongo-sink python -m scripts.create_topics
"${compose[@]}" up -d --no-build mongo-sink
"${compose[@]}" exec -T flink-jobmanager curl -fsS --retry 15 --retry-delay 2 --retry-connrefused http://localhost:8081/overview
"${compose[@]}" exec -T flink-jobmanager flink run -d -py /opt/flink/usrlib/streaming/flink_job.py
"${compose[@]}" exec -T mongo-sink python -u -m scripts.benchmark_replay "$@" | tee "$out/results.jsonl"
"${compose[@]}" exec -T flink-jobmanager curl -fsS http://localhost:8081/jobs/overview > "$out/jobs.json"
