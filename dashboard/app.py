"""AeroGuard Morocco · navigation and per-session presentation."""
import sys
from pathlib import Path

import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from dashboard.components.navigation import page_header, setup
from dashboard.services.data import demo, mode, utc

st.set_page_config(page_title="AeroGuard Morocco", page_icon=":material/flight:", layout="wide")
routes = [
    ("overview", "Vue d’ensemble", "space_dashboard"),
    ("flights", "Radar aérien", "radar"),
    ("anomalies", "Anomalies", "warning"),
    ("predictions", "Prédictions", "online_prediction"),
    ("historical", "Historique", "query_stats"),
    ("monitoring", "Supervision", "monitor_heart"),
]
pages = [st.Page(f"views/{path}.py", title=title, icon=f":material/{icon}:",
                 default=path == "overview") for path, title, icon in routes]
legacy = st.Page("views/about.py", title="Accueil")
page = st.navigation([*pages, legacy], position="hidden")
setup()
with st.sidebar:
    st.html("""<div class="brand"><span class="brand-icon" aria-hidden="true">✈</span>
    <div>AeroGuard <span>Morocco</span></div></div>""")
    for i, link in enumerate(pages):
        if i in (0, 3, 5):
            st.html(f'<div class="nav-label">{ {0:"Opérations",3:"Analyses",5:"Plateforme"}[i] }</div>')
        with st.container(key="current-route" if page.title == link.title else "nav-"+str(i)):
            st.page_link(link, width="stretch")
if demo():
    st.warning("DEMO · Données et trajectoires synthétiques. Aucune observation réelle.")
if page.title != "Radar aérien":
    st.session_state.playing = False
    page_header()
    if mode() == "replay" and page.title in {"Vue d’ensemble", "Prédictions", "Anomalies"} and "replay_ts" in st.session_state:
        st.caption(f"Rejeu arrêté au {utc(st.session_state.replay_ts)} UTC · Curseur réglable dans le radar.")
page.run()
