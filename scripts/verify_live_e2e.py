"""Bounded, read-only live check. Run inside the Airflow image."""
import argparse
import json
import math
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from scripts.kafka_sample import sample
from pymongo import MongoClient

from dashboard.freshness import selection
from streaming.scoring_core import ModelBundle, rule_flags
from scripts.stream_health import running_aeroguard_jobs


def main(output_path=Path("reports/live_e2e.json")):
    now = int(time.time())
    report = {"utc": datetime.fromtimestamp(now, timezone.utc).isoformat(), "errors": []}
    errors = report["errors"]
    report["dashboard"] = False
    try:
        url = os.getenv("DASHBOARD_URL", "http://localhost:8501")
        requests.get(url+"/_stcore/health", timeout=5).raise_for_status()
        report["http_ok"] = True
        from streamlit.testing.v1 import AppTest
        app = AppTest.from_file("dashboard/app.py").run(timeout=30)
        app.switch_page("views/flights.py").run(timeout=30)
        if app.exception:
            raise ValueError("Erreur application")
        if not app.dataframe or not app.get("plotly_chart"):
            raise LookupError("Carte absente")
        now = int(app.session_state["map_read_utc"])
        report["window_end_utc"] = datetime.fromtimestamp(now, timezone.utc).isoformat()
    except Exception as exc:
        app = None
        errors.append("Carte absente" if isinstance(exc, LookupError) else "Streamlit " + type(exc).__name__)
    provider = os.getenv("FLIGHT_PROVIDER", "flyitalyadsb")
    report["source"] = provider
    since = int(os.getenv("LIVE_CHECK_SINCE", "0"))
    ids = set()
    weather = set()
    try:
        rows = sample(os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
        report["live_sample"] = {k: len(v) for k, v in rows.items()}
        for topic in ("aviation.flights.raw", "aviation.flights.scored"):
            recent = {x["event_id"] for x in rows[topic] if x.get("source") == provider and x.get("mode") == "live"
                      and x["event_ts"] >= since and 0 <= now-x["event_ts"] <= int(os.getenv("LIVE_MAX_AGE_S", "600"))}
            if not recent:
                errors.append(topic + " sans position récente")
            ids = recent if topic.endswith("raw") else ids & recent
        weather = {(w["grid_id"], w["weather_hour"][:13]) for w in rows["weather.hourly.raw"]
                   if w.get("source") == "open_meteo" and 0 <= now-w["fetched_ts"] < 7200}
        if not weather:
            errors.append("Open-Meteo absent")
    except Exception as exc:
        errors.append("Kafka " + type(exc).__name__)
    try:
        url = os.getenv("FLINK_REST_URL", "http://localhost:8081")
        jobs = requests.get(url+"/jobs/overview", timeout=5).json()["jobs"]
        report["running"] = len(running_aeroguard_jobs(jobs))
        if report["running"] != 1:
            errors.append("Nombre de jobs AeroGuard incorrect")
    except Exception as exc:
        errors.append("Flink " + type(exc).__name__)
    current = []
    try:
        with MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27018"),
                         serverSelectionTimeoutMS=5000) as client:
            db = client[os.getenv("MONGO_DATABASE", "aeroguard_morocco")]
            query = selection("live", now)
            current = list(db.positions_current.find(query).sort("event_ts", -1).limit(1200))
            report["recent"] = len(current)
            report["latest_ts"] = current[0]["event_ts"] if current else None
            if current:
                report["latest_utc"] = datetime.fromtimestamp(current[0]["event_ts"], timezone.utc).isoformat()
                report["latest_age_s"] = now - current[0]["event_ts"]
            for name in ("positions_history", "alerts", "predictions"):
                report[name] = db[name].count_documents(query)
            report["models"] = sorted({str(x.get("model_status")) for x in current})
            matched = [x for x in current if x.get("source") == provider and x["event_id"] in ids and
                       (x["grid_id"], x["weather_hour"]) in weather and x.get("weather_surface_match")
                       and db.positions_history.find_one({"_id": "live:"+x["event_id"]})]
            report["matched"] = len(matched)
            report["weather_surface_matches"] = len(matched)
            report["weather_upper_matches"] = sum(bool(x.get("weather_upper_match")) for x in matched)
            report["rule_alerts"] = sum(bool(x.get("rules_triggered")) for x in matched)
            for x in matched:
                rules = rule_flags(x)
                if x.get("rules_triggered") != rules or x.get("rule_alert") != bool(rules):
                    errors.append("Divergence des règles")
                if x.get("alert_flag") and not db.alerts.find_one({"_id": "live:"+x["event_id"]}):
                    errors.append("Alerte absente")
            if not matched:
                errors.append("Aucune position corrélée Kafka / météo / Mongo")
            manifest = Path("ml/models/model_bundle.json")
            version = json.loads(manifest.read_text())["model_version"] if manifest.exists() else None
            report["expected_version"] = version
            report["matched_event_ids"] = sorted(x["event_id"] for x in matched)
            fields = ("predicted_altitude_m", "predicted_velocity_mps")
            verified = [x for x in matched if version and x.get("model_status") == "ready"
                        and x.get("model_version") == version and x.get("prediction_horizon_s") == 60
                        and all(isinstance(x.get(k), (int, float)) and math.isfinite(x[k]) for k in fields)
                        and db.predictions.find_one({"_id": "live:"+x["event_id"], "model_version": version,
                                                     **{k: x[k] for k in fields}})]
            report["ml"] = "UNVERIFIED"
            if verified:
                example = verified[0]
                result = ModelBundle(manifest.parent).infer(dict(example))
                report["ml"] = "FAIL"
                for key in (*fields, "anomaly_score"):
                    if result.get(key) is None or not math.isclose(result[key], example[key], rel_tol=1e-8):
                        errors.append("Réinférence divergente " + key)
                        break
                else:
                    report["ml"] = "PASS"
                report["prediction_example"] = {k: verified[0][k] for k in (*fields, "event_id", "prediction_horizon_s", "anomaly_score", "dt_prev_s")}
    except Exception as exc:
        errors.append("Mongo " + type(exc).__name__)
    if app is not None and "predictions" in report:
        table = app.dataframe[0].value
        metrics = {m.label: m.value for m in app.metric}
        report["kpi_match"] = (metrics.get("Avions affichés") == str(len(current))
                               and metrics.get("Alertes enregistrées") == str(report["alerts"])
                               and metrics.get("Prédictions disponibles") == str(report["predictions"]))
        if not report["kpi_match"]:
            errors.append("KPI Streamlit différents de MongoDB")
        report["dashboard"] = bool(current) and set(zip(table.icao24, table.event_ts, table.source)) == {
            (x["icao24"], x["event_ts"], x["source"]) for x in current}
        if not report["dashboard"]:
            errors.append("Divergence Streamlit")
    if app is not None and report.get("ml") == "PASS":
        try:
            app.switch_page("views/predictions.py").run(timeout=30)
            if app.exception or len(app.dataframe) < 2:
                raise ValueError("Tableaux absents")
            for index, field in enumerate(("predicted_altitude_m", "predicted_velocity_mps")):
                table = app.dataframe[index].value
                values = table.loc[(table["Source"] == provider) &
                                   (table["ICAO24"] == example["icao24"]), "Prévision"]
                if not any(math.isclose(v, example[field]) for v in values.dropna()):
                    raise ValueError(field)
            report["prediction_ui"] = True
        except Exception as exc:
            report["prediction_ui"] = False
            errors.append("Streamlit prédictions " + type(exc).__name__)
    report["result"] = "FAIL" if errors else "PASS"
    output = json.dumps(report, indent=2, ensure_ascii=False)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(output, encoding="utf-8")
    print(output)
    return int(bool(errors))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, default=Path("reports/live_e2e.json"))
    raise SystemExit(main(parser.parse_args().report))
