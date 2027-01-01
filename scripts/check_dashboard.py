"""Check the local historical Streamlit app against MongoDB and Gold detail rows."""
import json
import os
from pathlib import Path

import pandas as pd
from pymongo import MongoClient
from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parents[1]


def main():
    if os.getenv("AEROGUARD_DEMO", "0") != "0":
        raise SystemExit("Ce contrôle requiert le dashboard historique (AEROGUARD_DEMO=0).")
    app = AppTest.from_file(str(ROOT / "dashboard/app.py"), default_timeout=60).run()

    def check(expected):
        if app.exception or app.error:
            raise RuntimeError([x.value for x in [*app.exception, *app.error]])
        actual = {m.label: m.value for m in app.metric}
        if actual != expected:
            raise ValueError(f"KPI affichés {actual}, attendus {expected}")
        if actual:
            print(json.dumps(actual, ensure_ascii=False))

    app.radio[0].set_value("replay").run()
    app.switch_page("views/flights.py").run()
    with MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27018"),
                     serverSelectionTimeoutMS=5000) as client:
        db = client[os.getenv("MONGO_DATABASE", "aeroguard_morocco")]
        query = {"mode": "replay"}
        rows = list(db.positions_current.find(query, {"weather_upper_match": 1})
                    .sort("event_ts", -1).limit(1200))
        if not rows:
            raise ValueError("Aucun avion en mode replay")
        check({
            "Avions affichés": str(len(rows)),
            "Alertes enregistrées": str(db.alerts.count_documents(query)),
            "Prédictions disponibles": str(db.predictions.count_documents(query)),
            "Météo en altitude": f"{sum(bool(r.get('weather_upper_match')) for r in rows)/len(rows):.1%}",
        })

    app.switch_page("views/historical.py").run()
    gold = pd.read_parquet(ROOT / "data/gold_exports/ml_features",
                           columns=["event_ts", "event_date", "weather_surface_match", "weather_upper_match"])
    def check_gold(gold):
        check({
            "Positions échantillonnées": f"{len(gold):,}".replace(",", " "),
            "Journées échantillonnées": str(gold.event_date.nunique()),
            "Couverture météo au sol": f"{gold.weather_surface_match.fillna(False).mean():.1%}",
            "Couverture en altitude": f"{gold.weather_upper_match.fillna(False).mean():.1%}",
        })

    # The radar cursor also applies to historical analytics. Check both scopes.
    check_gold(gold[gold.event_ts <= app.session_state["replay_ts"]])
    app.radio[0].set_value("live").run()
    check_gold(gold)
    app.radio[0].set_value("replay").run()
    app.switch_page("views/predictions.py").run()
    check({})
    metrics = json.loads((ROOT / "reports/iceberg_ml_metrics.json").read_text())
    if not app.json or json.loads(app.json[0].value) != metrics["common_cohort"]:
        raise ValueError("La cohorte ML affichée ne correspond pas au rapport Iceberg")
    app.switch_page("views/monitoring.py").run()
    check({})
    if not app.success or len([e for e in app.expander if e.label.endswith(": OK")]) != 4:
        raise ValueError("Manifeste ou contrôles qualité absents")
    print("DASHBOARD_OK")


if __name__ == "__main__":
    main()
