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


def topic_activity(messages, now):
    stats = {}
    for topic in sorted(REQUIRED_TOPICS):
        field = "fetched_ts" if topic == "weather.hourly.raw" else "event_ts"
        sources = ("open_meteo",) if field == "fetched_ts" else ("opensky", "adsb.lol", "flyitalyadsb")
        stamps = [r[field] for r in messages.get(topic, []) if r.get("mode") == "live"
                  and r.get("source") in sources and isinstance(r.get(field), int) and 0 < r[field] <= now]
        stats[topic] = {"sample_count": len(stamps), "latest_ts": max(stamps, default=None),
                        "recent": sum(now - t <= (3600 if field == "fetched_ts" else 600) for t in stamps)}
    return stats


def health(flink_rest, kafka_servers, mongo_uri, database):
    import requests
    from confluent_kafka.admin import AdminClient
    from pymongo import MongoClient
    from dashboard.freshness import selection
    from scripts.kafka_sample import sample

    now = datetime.now(timezone.utc)
    result = {"checked_utc": now.isoformat(), "kafka_ok": False, "mongo_ok": False,
              "aeroguard_running_jobs": None, "errors": {}}
    try:
        meta = AdminClient({"bootstrap.servers": kafka_servers}).list_topics(timeout=8).topics
        missing = sorted(t for t in REQUIRED_TOPICS if t not in meta or meta[t].error)
        result.update(kafka_ok=not missing, missing_topics=missing)
        if not missing:
            result["topics"] = topic_activity(sample(kafka_servers), int(now.timestamp()))
            result["messages_recent"] = all(s["recent"] for s in result["topics"].values())
    except Exception as exc:
        result["errors"]["Kafka"] = type(exc).__name__
    try:
        with MongoClient(mongo_uri, serverSelectionTimeoutMS=4000, socketTimeoutMS=5000) as client:
            client.admin.command("ping")
            db = client[database]
            names = ("positions_current", "positions_history", "alerts", "predictions")
            result["mongo_ok"] = True
            result["mongodb_document_counts"] = {k: db[k].estimated_document_count(maxTimeMS=4000) for k in names}
            query = selection("live", int(now.timestamp()))
            result["live_counts"] = {k: db[k].count_documents(query, maxTimeMS=4000) for k in names}
    except Exception as exc:
        result["errors"]["MongoDB"] = type(exc).__name__
    try:
        response = requests.get(flink_rest.rstrip("/") + "/jobs/overview", timeout=6)
        response.raise_for_status()
        jobs = response.json()["jobs"]
        running = [j for j in jobs if j.get("state") == "RUNNING"]
        result.update(flink_running_jobs=len(running), flink_job_names=[j["name"] for j in running],
                      aeroguard_running_jobs=len(running_aeroguard_jobs(jobs)))
    except Exception as exc:
        result["errors"]["Flink"] = type(exc).__name__
    # Infrastructure readiness is also used before a replay with no live messages.
    result["passed"] = (result["kafka_ok"] and result["mongo_ok"] and not result["errors"]
                        and result["aeroguard_running_jobs"] == 1)
    return result


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--flink", default=os.getenv("FLINK_REST_URL", "http://localhost:8081"))
    cli.add_argument("--kafka", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    cli.add_argument("--mongo", default=os.getenv("MONGO_URI", "mongodb://localhost:27018"))
    cli.add_argument("--database", default=os.getenv("MONGO_DATABASE", "aeroguard_morocco"))
    cli.add_argument("--report", type=Path, default=Path("reports/stream_health.json"))
    args = cli.parse_args()
    try:
        result = health(args.flink, args.kafka, args.mongo, args.database)
    except Exception as exc:
        result = {"checked_utc": datetime.now(timezone.utc).isoformat(),
                  "passed": False, "error": type(exc).__name__}
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))
    if not result["passed"]:
        raise SystemExit("STREAM_HEALTH_FAIL: Vérifier les topics Kafka et la présence d’un seul job AeroGuard actif")


if __name__ == "__main__":
    main()
