"""Vérifie les événements d'un rejeu historique dans les quatre collections Mongo."""
import argparse
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path


def expected_events(path, day, limit):
    events = {}
    with path.open(encoding="utf-8") as source:
        count = 0
        for line in source:
            if not line.strip():
                continue
            row = json.loads(line)
            if datetime.fromtimestamp(row["event_ts"], timezone.utc).date() != day:
                continue
            mode = "demo" if os.getenv("AEROGUARD_DEMO") == "1" else "replay"
            events[mode + ":" + row["event_id"]] = row
            count += 1
            if limit and count == limit:
                break
    return events


def inspect(db, events):
    mode = next(iter(events), "replay:").split(":")[0]
    query = {"mode": mode, "_id": {"$in": list(events)}}
    history = {r["_id"]: r for r in db.positions_history.find(query)}
    alerts = {key for key, row in history.items() if row.get("alert_flag")}
    predictions = {key for key, row in history.items()
                   if row.get("predicted_altitude_m") is not None
                   or row.get("predicted_velocity_mps") is not None}
    latest = {}
    for row in events.values():
        key = mode + ":" + row["icao24"]
        latest[key] = max(row["event_ts"], latest.get(key, 0))
    current = {r["_id"]: r["event_ts"] for r in db.positions_current.find(
        {"mode": mode, "_id": {"$in": list(latest)}})}
    errors = {
        "missing_history": len(events.keys() - history.keys()),
        "wrong_position": sum(any(row[field] != events[key][field]
                                  for field in ("icao24", "event_ts"))
                              for key, row in history.items()),
        "missing_or_stale_aircraft": sum(current.get(key, -1) < ts for key, ts in latest.items()),
        "alert_mismatch": len(alerts ^ set(db.alerts.distinct("_id", query))),
        "prediction_mismatch": len(predictions ^ set(db.predictions.distinct("_id", query))),
    }
    return {"expected": len(events), "history": len(history), "aircraft": len(current),
            "alerts": len(alerts), "predictions": len(predictions),
            "weather_matches": sum(bool(r.get("weather_surface_match")) for r in history.values()),
            "errors": errors, "passed": bool(events) and not any(errors.values())}


def wait_for_replay(db, events, timeout):
    deadline = time.monotonic() + timeout
    while True:
        report = inspect(db, events)
        remaining = deadline - time.monotonic()
        if report["passed"] or remaining <= 0 or not events:
            return report
        time.sleep(min(2, remaining))


def main():
    from datetime import date
    from pymongo import MongoClient
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat, default=os.getenv("AEROGUARD_REPLAY_DATE", "2024-06-01"))
    from scripts.pipeline import paths
    parser.add_argument("--file", type=Path, default=paths()["flights"])
    parser.add_argument("--limit", type=int, default=int(os.getenv("AEROGUARD_REPLAY_LIMIT", "600")))
    parser.add_argument("--wait", type=int, default=0, help="Attente maximale en secondes pour MongoDB")
    args = parser.parse_args()
    if args.limit < 0 or args.wait < 0:
        parser.error("La limite et le délai doivent être positifs ou nuls")
    events = expected_events(args.file, args.date, args.limit)
    with MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27018"), serverSelectionTimeoutMS=5000) as client:
        report = wait_for_replay(client[os.getenv("MONGO_DATABASE", "aeroguard_morocco")], events, args.wait)
    print(json.dumps(report, indent=2))
    if not report["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
