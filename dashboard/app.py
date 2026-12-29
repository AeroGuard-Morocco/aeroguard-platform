"""AeroGuard entry point. Data access lives in dashboard.services."""
import os
import sys
from pathlib import Path

import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from dashboard.services.data import demo

st.set_page_config(page_title="AeroGuard Morocco", page_icon=":material/flight:", layout="wide")
sections = {
    "Opérations": [("overview", "Vue d’ensemble", "space_dashboard"),
                  ("flights", "Live Flight Monitoring", "flight"),
                  ("anomalies", "Anomaly Intelligence", "troubleshoot")],
    "Analyses": [("predictions", "ML Predictions", "model_training"),
                 ("historical", "Historical Analytics", "query_stats")],
    "Plateforme": [("monitoring", "Pipeline Monitoring", "monitor_heart"),
                   ("about", "About & Architecture", "account_tree")],
}
pages = {name: [st.Page(f"views/{file}.py", title=title, icon=f":material/{icon}:",
                        default=file == "overview") for file, title, icon in entries]
         for name, entries in sections.items()}
page = st.navigation(pages, expanded=True)
with st.sidebar:
    options = ["demo"] if demo() else ["live", "replay"]
    selected = st.radio("Source des observations", options, format_func=str.upper,
                        key="traffic_mode", horizontal=True)
    if selected == "live":
        st.caption(f"OpenSky · Fenêtre {os.getenv('LIVE_MAX_AGE_S', '600')} s · Collecte prévue toutes les 120 s · Affichage toutes les 10 s")
with st.container(horizontal=True, vertical_alignment="center"):
    st.markdown("### :material/flight_takeoff: AeroGuard Morocco")
    if page.title == "Historical Analytics" and not demo():
        st.badge("GOLD · HISTORIQUE", color="blue")
    elif page.title in ("Pipeline Monitoring", "About & Architecture") and not demo():
        st.badge("PLATEFORME", color="blue")
    else:
        st.badge(selected.upper(), color={"live": "blue", "demo": "orange", "replay": "violet"}[selected])
st.caption("Aviation Intelligence & Anomaly Analytics")
if demo():
    st.warning("DEMO · Données et trajectoires synthétiques. Aucune observation réelle OpenSky.")
elif selected == "replay" and page.title not in ("Pipeline Monitoring", "About & Architecture", "Historical Analytics"):
    st.caption("REPLAY · Échantillon historique ADS-B Exchange, indépendant du flux en direct.")
with st.sidebar:
    st.caption("ENSIAS · Business Intelligence & Analytics")
    st.caption("Prototype académique · Usage analytique uniquement. Aucun contrôle aérien certifié.")
page.run()
