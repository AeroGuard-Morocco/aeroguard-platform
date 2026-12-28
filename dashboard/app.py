"""AeroGuard unified Streamlit dashboard: live/replay map + Mongo alerts + Iceberg Gold.

Run: streamlit run dashboard/app.py
Mongo configured via MONGO_URI (host port 27018); no flight provider credentials
are ever included in frontend code.
"""
from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")
st.set_page_config(page_title="AeroGuard Morocco | Iceberg + Flink", page_icon="🛫", layout="wide")
st.title("AeroGuard Morocco")
st.caption("Prototype de recherche : donnees ADS-B et meteo, Spark Iceberg, Kafka/Flink et ML. Pas un systeme ATC.")
DEMO = os.getenv("AEROGUARD_DEMO", "0") == "1"
if DEMO:
    st.warning("MODE DEMONSTRATION SYNTHETIQUE - aucune donnee affichee ici ne prouve un vol reel.")
GOLD_DIR = ROOT / "data" / ("demo_gold_exports" if DEMO else "gold_exports")
MODEL_DIR = ROOT / "ml" / ("demo_models" if DEMO else "models")
REPORT_PREFIX = "demo_" if DEMO else ""


@st.cache_resource

def get_db():
    from pymongo import MongoClient
    uri = os.getenv("MONGO_URI", "mongodb://localhost:27018")
    client = MongoClient(uri, serverSelectionTimeoutMS=2500)
    client.admin.command("ping")
    return client[os.getenv("MONGO_DATABASE", "aeroguard_morocco")]


@st.cache_data(ttl=60)
def get_gold(name):
    path = GOLD_DIR / name
    if not path.is_dir() or not list(path.glob("*.parquet")):
        return pd.DataFrame()
    return pd.read_parquet(path)


def mongo_rows(db, collection, filt, limit=1000):
    docs = list(db[collection].find(filt, {"_id": 0}).sort("event_ts", -1).limit(limit))
    return pd.DataFrame(docs)


def render_realtime(mode):
    st.subheader(f"Surveillance des avions — {mode.upper()}")
    if mode == "demo":
        st.error("SIMULATION VISUELLE : avions, alertes et predictions totalement synthetiques. Aucun modele reel n'est execute.")
    try:
        db = get_db()
        positions = mongo_rows(db, "positions_current", {"mode": mode}, limit=1200)
        alerts = mongo_rows(db, "alerts", {"mode": mode}, limit=300)
        predictions = mongo_rows(db, "predictions", {"mode": mode}, limit=300)
        alert_count = db.alerts.count_documents({"mode": mode})
        prediction_count = db.predictions.count_documents({"mode": mode})
    except Exception as exc:
        st.warning("MongoDB indisponible. Verifiez docker compose, streaming.mongo_sink et MONGO_URI.")
        st.code(str(exc)[:400])
        return
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Avions affiches", len(positions))
    c2.metric("Alertes enregistrees", alert_count)
    c3.metric("Predictions disponibles", prediction_count)
    if len(positions):
        c4.metric("Meteo altitude associee", f"{positions.get('weather_upper_match', pd.Series(False,index=positions.index)).fillna(False).mean():.1%}")
    else:
        c4.metric("Meteo altitude associee", "—")
    if positions.empty:
        st.info("Aucune position MongoDB. Demarrez Flink, le sink Mongo et un producteur de vols.")
        return
    # show only valid mapped positions
    m = positions.dropna(subset=["latitude", "longitude"]).copy()
    if not m.empty:
        m["etat"] = m.get("alert_flag", pd.Series(False,index=m.index)).fillna(False).map({True: "A analyser", False: "Observation"})
        if "callsign" not in m:
            m["callsign"] = ""
        fig = px.scatter_map(
            m, lat="latitude", lon="longitude", color="etat", hover_name="icao24",
            hover_data={"callsign": True, "altitude_m": ":.0f", "velocity_mps": ":.1f", "event_ts": True},
            zoom=5, height=540, map_style="open-street-map",
            color_discrete_map={"Observation": "#3a9a76", "A analyser": "#d76262"},
        )
        fig.update_traces(marker={"size": 11})
        st.plotly_chart(fig, use_container_width=True)
    st.caption("DEMO = EVENEMENTS FICTIFS. REPLAY = dates historiques; LIVE = source API si branchee. Ces positions ne sont pas des donnees certifiees.")
    tab1, tab2, tab3 = st.tabs(["Positions", "Alertes analytiques", "Predictions ML"])
    with tab1:
        cols = [x for x in ["icao24", "callsign", "event_ts", "latitude", "longitude", "altitude_m", "velocity_mps", "weather_upper_match", "model_status"] if x in positions]
        st.dataframe(positions[cols].sort_values("event_ts", ascending=False), use_container_width=True)
    with tab2:
        if alerts.empty:
            st.info("Aucune alerte a afficher.")
        else:
            cols = [x for x in ["icao24", "event_ts", "alert_type", "rules_triggered", "anomaly_score", "model_version"] if x in alerts]
            if alert_count > len(alerts):
                st.caption(f"Les {len(alerts)} dernières observations sur {alert_count} sont affichées.")
            st.dataframe(alerts[cols], use_container_width=True)
    with tab3:
        if predictions.empty:
            st.info("Aucune prediction. Entrainez les modeles Gold puis redeployez le job Flink.")
        else:
            cols = [x for x in ["icao24", "event_ts", "altitude_m", "predicted_altitude_m", "velocity_mps", "predicted_velocity_mps", "prediction_horizon_s", "model_variant"] if x in predictions]
            if prediction_count > len(predictions):
                st.caption(f"Les {len(predictions)} dernières observations sur {prediction_count} sont affichées.")
            st.dataframe(predictions[cols], use_container_width=True)


def render_gold():
    st.subheader("Historique / KPI — Apache Iceberg Gold")
    daily, hourly, cells, wind = (get_gold(n) for n in ("traffic_daily", "traffic_hourly", "traffic_by_cell", "weather_analytics"))
    if daily.empty:
        st.info("Les tables Gold ne sont pas exportees. Executez: python -m lakehouse.medallion --step all")
        return
    daily = daily.copy()
    daily["event_date"] = pd.to_datetime(daily["event_date"])
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Positions echantillonnees", f"{int(daily['positions'].sum()):,}".replace(",", " "))
    c2.metric("Journees echantillonnees", daily["event_date"].nunique())
    weights = daily["positions"] / daily["positions"].sum()
    c3.metric("Couverture meteo sol", f"{(daily['weather_surface_coverage'] * weights).sum():.1%}")
    c4.metric("Couverture meteo croisiere", f"{(daily['weather_upper_coverage'] * weights).sum():.1%}")
    fig = px.line(daily.sort_values("event_date"), x="event_date", y="positions", color="mode", markers=True,
                  title="Volume d'observations par jour echantillonne")
    st.plotly_chart(fig, use_container_width=True)
    if not hourly.empty:
        st.plotly_chart(px.bar(hourly, x="hour_utc", y="positions", color="mode",
                               title="Positions par heure UTC (sur les echantillons)"), use_container_width=True)
    if not cells.empty:
        st.dataframe(cells.sort_values("positions", ascending=False), use_container_width=True)
    if not wind.empty:
        st.plotly_chart(px.bar(wind, x="wind_band", y="positions", color="mode", barmode="group",
                               title="Positions par intensite de vent (météo compatible)"), use_container_width=True)
    st.caption("L'historique ADS-B Exchange disponible ici n'est pas une observation exhaustive de tous les jours 2017-2026.")


def render_ml():
    st.subheader("Modeles et evaluation")
    manifest = MODEL_DIR / "model_bundle.json"
    report = ROOT / "reports" / f"{REPORT_PREFIX}ml_metrics.json"
    if not manifest.exists() or not report.exists():
        st.info("Apres Iceberg Gold : python -m ml.train_iceberg")
        return
    card = json.loads(manifest.read_text(encoding="utf-8"))
    metrics = json.loads(report.read_text(encoding="utf-8"))
    st.write("Version du modele :", card.get("model_version"))
    st.json(metrics.get("common_cohort", {}))
    iso = metrics.get("isolation_forest", {})
    st.dataframe(pd.DataFrame([{"modele": k, **v} for k,v in iso.items()]), use_container_width=True)
    for task, compare in metrics.get("regression", {}).items():
        st.markdown(f"**Prediction {task}**")
        data = [{"modele": name, **values.get("metrics_delta", {})} for name, values in compare.items()
                if "metrics_delta" in values]
        if data:
            st.dataframe(pd.DataFrame(data), use_container_width=True)
    holdout = ROOT / "reports" / f"{REPORT_PREFIX}ml_holdout_evaluation.json"
    if holdout.is_file():
        v = json.loads(holdout.read_text(encoding="utf-8"))
        st.markdown("### Evaluation independante sur periode test")
        st.caption(f"Test: {v.get('common_test_rows', 0)} observations")
        rows = []
        for task, variants in v.get("regression", {}).items():
            for model, res in variants.items():
                if res.get("status") == "evaluated":
                    rows.append({"Cible": task, "Modele": model,
                        "RMSE": res["prediction_delta"]["rmse"],
                        "Baseline RMSE": res["persistence_delta"]["rmse"],
                        "Gain RMSE (%)": res.get("rmse_gain_vs_persistence_pct")})
        if rows:
            st.dataframe(pd.DataFrame(rows), use_container_width=True)
            st.plotly_chart(px.bar(pd.DataFrame(rows), x="Cible", y="RMSE", color="Modele",
                            barmode="group", title="Prediction: comparaison des erreurs"),
                            use_container_width=True)
        st.caption("A = sans meteo; B = avec meteo. Les scores de detection ne sont pas une precision de detection d'incident.")
    st.warning("Un score d'anomalie n'est ni une probabilite d'accident ni une alerte de securite certifiee.")


def render_operations():
    st.subheader("Pipeline / Airflow / Qualite des donnees")
    path = ROOT / "reports" / f"{REPORT_PREFIX}pipeline_manifest.json"
    if path.is_file():
        manifest = json.loads(path.read_text(encoding="utf-8"))
        st.success("Derniere execution batch validee: " + manifest.get("generated_utc", ""))
        for stage, result in manifest.get("quality_gates", {}).items():
            with st.expander(f"Gate {stage}: {'OK' if result.get('passed') else 'KO'}"):
                st.json(result)
        st.info("Si une nouvelle version de modele est entrainee, redeployez le job Flink pour charger le nouveau bundle.")
    else:
        st.info("Aucun manifeste de pipeline publie. Declenchez le DAG aeroguard_iceberg_medallion.")
    h = ROOT / "reports" / "stream_health.json"
    if h.is_file():
        st.markdown("### Dernier controle des services streaming")
        st.json(json.loads(h.read_text(encoding="utf-8")))
    st.caption("Airflow: http://localhost:8080 | Flink: http://localhost:8081 | Streamlit: http://localhost:8501")


page = st.sidebar.radio("Module", ["Carte en temps reel / rejeu", "KPI historiques Gold", "Machine Learning", "Orchestration et qualite", "Architecture"])
if page == "Carte en temps reel / rejeu":
    mode = st.sidebar.radio("Mode", (["demo", "replay", "live"] if DEMO else ["live", "replay"]))
    @st.fragment(run_every="10s")
    def live_panel(selected):
        render_realtime(selected)
    live_panel(mode)
elif page == "KPI historiques Gold":
    render_gold()
elif page == "Machine Learning":
    render_ml()
elif page == "Orchestration et qualite":
    render_operations()
else:
    st.markdown("""
    **Batch** : archives API ADS-B/Open-Meteo → Spark → Iceberg Bronze → Silver → Gold → ML.

    **Streaming** : OpenSky + Open-Meteo → Python → Kafka → Flink (enrichissement, règles, modèles) → Kafka Scored → MongoDB → Streamlit.

    **Qualité** : traçabilité, modèles et dates distincts, joints locaux approximatifs 1°/heure/250 hPa.

    **Limite** : prototype académique, hors systèmes de contrôle aérien.
    """)
