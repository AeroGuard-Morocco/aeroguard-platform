import json
import os
import time
from datetime import datetime, timezone
from urllib.request import urlopen

import streamlit as st
from pymongo.errors import PyMongoError

from dashboard.components.ui import heading
from dashboard.freshness import selection
from dashboard.services.data import ROOT, demo, gold_path, report, rows, summary, utc

heading("Supervision des pipelines", "Disponibilité technique, événements réels et qualité des données sont contrôlés séparément.", "monitor_heart")


@st.cache_data(ttl=25, show_spinner=False)
def probe(url, service):
    try:
        with urlopen(url, timeout=2) as response:
            payload = json.load(response)
        if service == "Airflow":
            state = payload["scheduler"]["status"]
            return state == "healthy", "Scheduler · " + state, time.time()
        jobs = [j for j in payload["jobs"] if j["name"] == "AeroGuard Kafka-Weather-ML-Flink"]
        n = sum(j["state"] == "RUNNING" for j in jobs)
        return n == 1, f"{n} job(s) AeroGuard RUNNING", time.time()
    except (OSError, KeyError, ValueError, TypeError) as exc:
        return False, "Sonde inaccessible · " + type(exc).__name__, time.time()


def line(service, status, detail, stamp):
    name, state, message, date = st.columns([1, 1, 2.5, 1.5])
    name.markdown("**" + service + "**")
    state.badge("Confirmé" if status else "À vérifier" if status is False else "Inconnu",
                color="green" if status else "orange" if status is False else "gray")
    message.write(detail)
    date.caption(utc(stamp) + " UTC" if stamp else "Non mesuré")


@st.fragment(run_every="30s")
def observe():
    now = int(time.time())
    snap = report("stream_health.json")
    try:
        stamp = datetime.fromisoformat(snap["checked_utc"]).timestamp()
    except (KeyError, ValueError, TypeError):
        stamp = None
    with st.container(border=True):
        st.markdown("#### Disponibilité des services")
        line("Streamlit", True, "Exécution de cette vue", now)
        try:
            state, last, counts = summary("demo" if demo() else "live", now)
            line("MongoDB", True, f"{counts['positions_history']} observations · {state}", now)
        except PyMongoError as exc:
            line("MongoDB", False, "SERVICE INDISPONIBLE · " + type(exc).__name__, now)
            counts = None
        if demo():
            st.info("La démonstration isolée ne prouve aucune activité des services de production.")
            return
        for name, var, base, suffix in [
            ("Flink", "FLINK_REST_URL", "http://flink-jobmanager:8081", "/jobs/overview"),
            ("Airflow", "AIRFLOW_URL", "http://airflow:8080", "/api/v2/monitor/health"),
        ]:
            line(name, *probe(os.getenv(var, base).rstrip("/") + suffix, name))
        fresh = stamp is not None and 0 <= now - stamp <= 600
        kafka = snap.get("kafka_ok")
        detail = "Trois topics présents" if kafka else "Contrôle absent ou incomplet"
        line("Kafka", kafka if fresh else None, detail + ("" if fresh else " · mesure ancienne ou absente"), stamp)
        if snap.get("errors"):
            st.warning("Dernières erreurs · " + ", ".join(f"{k} ({v})" for k, v in snap["errors"].items()))
    with st.container(border=True):
        st.markdown("#### Activité LIVE · indépendante du mode de consultation")
        st.caption("Dernier échantillon Kafka · 500 messages maximum par partition. L’heure est celle de la position ou de la collecte météo.")
        for label, topic, age in [("Positions ADS-B", "aviation.flights.raw", 600),
                                  ("Open-Meteo", "weather.hourly.raw", 3600),
                                  ("Flink → Kafka", "aviation.flights.scored", 600)]:
            stats = snap.get("topics", {}).get(topic, {})
            ts = stats.get("latest_ts")
            detail = f"{stats.get('sample_count', 0)} messages · âge {now-ts} s" if ts else "Aucun événement mesuré"
            line(label, bool(ts and 0 <= now-ts <= age) if stats and fresh else None, detail, ts)
        if counts is not None:
            query = selection("live", now)
            try:
                scored = rows("positions_current", query, "event_ts model_status model_version", 1)
                predicted = rows("predictions", query, "event_ts model_version", 1)
                row = scored[0] if scored else {}
                line("ML en flux", row.get("model_status") == "ready" if row else None,
                     f"{row.get('model_status', 'sans observation')} · {row.get('model_version') or '—'}", row.get("event_ts"))
                line("Prédictions", bool(predicted), f"{counts['predictions']} récentes",
                     predicted[0]["event_ts"] if predicted else None)
                line("Météo", bool(counts["surface"]), f"{counts['surface']} avions avec météo de surface", last)
            except PyMongoError:
                st.warning("Lecture des dernières mesures interrompue.")
        st.caption("Pour actualiser les mesures Kafka, exécutez scripts.stream_health depuis Airflow.")
        check = report("live_e2e.json")
        if check:
            st.write(f"Dernier test de bout en bout · {check.get('utc')} · Flux {check.get('result')} · ML {check.get('ml')}")


observe()
st.subheader("Qualité batch et bundle")
prefix = "demo_" if demo() else ""
manifest = report(prefix + "pipeline_manifest.json")
if manifest:
    gates = manifest.get("quality_gates", {})
    if len(gates) == 4 and all(g.get("passed") for g in gates.values()):
        st.success("Quatre contrôles validés · " + manifest.get("generated_utc", ""))
    for name, gate in gates.items():
        with st.expander(f"{name}: {'OK' if gate.get('passed') else 'KO'}"):
            st.json(gate)
else:
    st.info("Aucun manifeste de validation pour cet environnement.")
st.caption("Iceberg · " + ("Export Gold présent" if any(gold_path().glob("*.parquet")) else "Aucun export Gold"))
path = ROOT / "ml" / ("demo_models" if demo() else "models")
try:
    card = json.loads((path / "model_bundle.json").read_text())
    files = card["models"]
    available = sum((path / os.path.basename(x["file"])).is_file() for x in files.values())
    st.write(f"Bundle local · {card['model_version']} · {available}/{len(files)} fichiers présents")
    if card["model_version"] != manifest.get("model_version") or available != 6:
        st.warning("Bundle incomplet ou différent du dernier manifeste validé.")
except (OSError, ValueError, KeyError, TypeError):
    st.info("Bundle absent ou illisible. La disponibilité des règles ne confirme pas celle des modèles.")
