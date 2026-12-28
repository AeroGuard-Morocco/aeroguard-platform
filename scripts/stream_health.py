"""Streaming services healthcheck; designed for an independent Airflow DAG.

Checks Kafka topics, MongoDB, Flink REST and an active RUNNING Flink job.
No avionics decision is inferred from service health.
"""
import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

REQUIRED_TOPICS = {"aviation.flights.raw", "weather.hourly.raw", "aviation.flights.scored"}


def running_aeroguard_jobs(jobs):
    return [job for job in jobs if job.get("state") == "RUNNING"
            and job.get("name") == "AeroGuard Kafka-Weather-ML-Flink"]


def health(flink_rest, kafka_servers, mongo_uri, database):
    import requests
    from confluent_kafka.admin import AdminClient
    from pymongo import MongoClient
    kafka = AdminClient({"bootstrap.servers": kafka_servers})
    topics = set(kafka.list_topics(timeout=8).topics)
    missing = REQUIRED_TOPICS - topics
    with MongoClient(mongo_uri, serverSelectionTimeoutMS=5000) as client:
        client.admin.command("ping")
        db = client[database]
        mongodb_counts = {name: db[name].estimated_document_count(maxTimeMS=5000)
                          for name in ("positions_current", "positions_history", "alerts", "predictions")}
    resp = requests.get(flink_rest.rstrip("/") + "/jobs/overview", timeout=8)
    resp.raise_for_status()
    jobs = resp.json().get("jobs", [])
    running = [j for j in jobs if j.get("state") == "RUNNING"]
    active = running_aeroguard_jobs(running)
    return {
        "checked_utc": datetime.now(timezone.utc).isoformat(),
        "kafka_ok": not missing,
        "missing_topics": sorted(missing),
        "mongo_ok": True,
        "mongodb_document_counts": mongodb_counts,
        "flink_running_jobs": len(running),
        "flink_job_names": [j.get("name") for j in running],
        "aeroguard_running_jobs": len(active),
        "passed": not missing and len(active) == 1,
    }


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--flink", default=os.getenv("FLINK_REST_URL", "http://localhost:8081"))
    cli.add_argument("--kafka", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    cli.add_argument("--mongo", default=os.getenv("MONGO_URI", "mongodb://localhost:27018"))
    cli.add_argument("--database", default=os.getenv("MONGO_DATABASE", "aeroguard_morocco"))
    cli.add_argument("--report", type=Path, default=Path("reports/stream_health.json"))
    args = cli.parse_args()
    result = health(args.flink, args.kafka, args.mongo, args.database)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))
    if not result["passed"]:
        raise SystemExit("STREAM_HEALTH_FAIL: Vérifier les topics Kafka et la présence d’un seul job AeroGuard actif")


if __name__ == "__main__":
    main()
