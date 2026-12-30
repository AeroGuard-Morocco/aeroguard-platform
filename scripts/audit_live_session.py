"""Reconcile the local 15-minute producer log with Kafka and MongoDB."""
import argparse
import json
import math
from datetime import timezone
from pathlib import Path
from statistics import median

from pymongo import MongoClient
from scripts.kafka_sample import sample


def latency(values):
    if not values:
        return {}
    values = sorted(values)
    return {"median_s": round(median(values), 3),
            "p95_s": round(values[math.ceil(0.95 * len(values)) - 1], 3),
            "max_s": round(values[-1], 3)}


def reconcile(cycles, raw, scored, history, predictions, alerts):
    sent = {}
    for cycle in cycles:
        for key in cycle["ids"]:
            sent.setdefault(key, cycle["ts"])
    ids = set(sent)
    inbound = [r["event_id"] for r in raw if r["event_id"] in ids]
    output = [r["event_id"] for r in scored if r["event_id"] in ids]
    stored = {r["event_id"] for r in history}
    expected_predictions = {r["event_id"] for r in history if r.get("predicted_altitude_m") is not None
                            or r.get("predicted_velocity_mps") is not None}
    expected_alerts = {r["event_id"] for r in history if r.get("alert_flag")}
    errors = {"missing_raw": len(ids - set(inbound)), "missing_scored": len(ids - set(output)),
              "missing_history": len(ids - stored), "duplicate_history": len(history) - len(stored),
              "prediction_mismatch": len(expected_predictions ^ predictions),
              "alert_mismatch": len(expected_alerts ^ alerts)}
    delays = {r["event_id"]: r["written_at"].replace(tzinfo=timezone.utc).timestamp()
              - sent[r["event_id"]] for r in history}
    fresh = [s for s in delays.values() if s >= 0]
    return {"cycles": len(cycles), "published": sum(len(c["ids"]) for c in cycles),
            "unique": len(ids), "raw": len(inbound), "scored": len(output),
            "history": len(history), "predictions": len(predictions), "alerts": len(alerts),
            "aircraft": len({r["icao24"] for r in history}),
            "surface_matches": sum(bool(r.get("weather_surface_match")) for r in history),
            "previously_stored": len(delays) - len(fresh), "publish_to_mongo": latency(fresh),
            "by_cycle": [dict(cycle=c["cycle"], sent=len(c["ids"]),
                              new=len([k for k in set(c["ids"]) if sent[k] == c["ts"]]),
                              **latency([delays[k] for k in set(c["ids"])
                                         if sent[k] == c["ts"] and delays.get(k, -1) >= 0]))
                         for c in cycles],
            "errors": errors, "passed": bool(ids) and not any(errors.values())}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    folder = parser.parse_args().folder
    records = [json.loads(line) for line in (folder / "cycles.jsonl").read_text().splitlines()]
    cycles = [r for r in records if "ids" in r]
    query = {"mode": "live", "event_id": {"$in": list({k for c in cycles for k in c["ids"]})}}
    topics = sample("127.0.0.1:9092")
    with MongoClient("mongodb://127.0.0.1:27018", serverSelectionTimeoutMS=5000) as client:
        db = client.aeroguard_morocco
        report = reconcile(cycles, topics["aviation.flights.raw"], topics["aviation.flights.scored"],
                           list(db.positions_history.find(query)), set(db.predictions.distinct("event_id", query)),
                           set(db.alerts.distinct("event_id", query)))
    report["weather_batches"] = [r["weather"] for r in records if "weather" in r]
    output = json.dumps(report, indent=2)
    (folder / "audit.json").write_text(output)
    print(output)
    if not report["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
