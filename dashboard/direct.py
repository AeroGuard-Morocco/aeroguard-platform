"""Run locally with python -m streamlit run dashboard/direct.py."""
import time
from datetime import datetime, timezone

import pandas as pd
import requests
import streamlit as st

from dashboard.components.flight import marker, radar
from producers.coverage_area import BOUNDS, OUTLINE
from producers.opensky_client import API, normalize

st.set_page_config(page_title="AeroGuard · Direct", layout="wide")
st.title("AeroGuard · Tanger – Lagouira")


@st.cache_data(ttl=235, show_spinner=False)
def snapshot():
    response = requests.get(API, params=BOUNDS, timeout=15)
    response.raise_for_status()
    payload = response.json()
    return payload["time"], normalize(payload)


@st.fragment(run_every=240)
def traffic():
    try:
        stamp, rows = snapshot()
    except (requests.RequestException, ValueError, KeyError):
        st.warning("OpenSky indisponible ou quota atteint. Nouvelle tentative dans 4 min.")
        return
    now = time.time()
    rows = [dict(row, source="opensky") for row in rows if 0 <= now - row["event_ts"] <= 600]
    date = datetime.fromtimestamp(stamp, timezone.utc)
    st.subheader(f"{len(rows)} appareils · {date:%d/%m/%Y à %H:%M:%S} UTC")
    st.caption("OpenSky Network · Actualisation toutes les 4 min · Positions de moins de 10 min "
               "dans le périmètre terrestre · Couverture partielle, usage analytique.")
    if now - stamp > 600:
        st.warning("Relevé périmé. Aucune position récente vérifiable.")
    choice = st.session_state.get("direct_map") or {}
    radar(outline=OUTLINE, points=[marker(r) for r in rows], lines=[], mode="direct",
          night=False, key="direct_map", selected=choice.get("id"), revision=stamp)
    if rows:
        frame = pd.DataFrame(rows)
        frame["heure_utc"] = pd.to_datetime(frame.event_ts, unit="s", utc=True)
        frame = frame[["callsign", "icao24", "heure_utc", "latitude", "longitude",
                       "altitude_m", "velocity_mps", "on_ground"]].sort_values("callsign")
        st.dataframe(frame, hide_index=True, width="stretch")
        st.download_button("Télécharger le relevé CSV", frame.to_csv(index=False),
                           f"vols-{stamp}.csv", "text/csv")


traffic()
