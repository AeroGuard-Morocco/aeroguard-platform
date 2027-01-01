"""Traffic snapshot and replay controls. Event time is always UTC."""
import os
import time
from datetime import datetime, timedelta, timezone
from functools import partial

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.components.flight import flight_card, marker, radar
from dashboard.components.navigation import header
from dashboard.components.ui import chart, feed, metrics
from dashboard.services import data
from producers.coverage_area import OUTLINE, contains
from dashboard.services.data import MAP, mode, rows, utc, window
from dashboard.services.radar import ALTITUDE, SPEED, aircraft, lines, segments

state = st.session_state
source = mode()
choice = "selected_" + source
maximum = int(os.getenv("LIVE_MAX_AGE_S", "600"))
defaults = {"alt": ALTITUDE, "speed": SPEED, "flagged": False, "weather": False, "age": maximum}


def reset(key):
    state[key] = defaults[key]


def filters():
    st.slider("Altitude (m)", *ALTITUDE, step=100, key="alt")
    st.slider("Vitesse sol (m/s)", *SPEED, key="speed")
    st.checkbox("Signalements uniquement", key="flagged")
    st.checkbox("Météo de surface disponible", key="weather")
    if source == "live":
        st.number_input("Fenêtre en secondes", 1, maximum, key="age")
    st.caption("Les plages complètes conservent les mesures absentes.")


def chips():
    names = {"alt": f"{state.alt[0]} – {state.alt[1]} m", "speed": f"{state.speed[0]} – {state.speed[1]} m/s",
             "weather": "Météo", "flagged": "Anomalies", "age": f"{state.age} s"}
    active = [k for k in names if state[k] != defaults[k] and (k != "age" or source == "live")]
    if active:
        with st.container(horizontal=True, key="chips"):
            for key in active:
                st.button(names[key], icon=":material/close:", on_click=reset, args=(key,), key="clear_"+key)


def seek(ts):
    state.replay_ts = ts
    state.timeline = datetime.fromtimestamp(ts, timezone.utc)
    state.tick = time.monotonic()


def playback():
    query = {"mode": "replay", "event_ts": {"$gt": 0}}
    bounds = [data.db().positions_history.find_one(query, {"event_ts": 1}, sort=[("event_ts", order)],
                                                    max_time_ms=4000) for order in (1, -1)]
    if not all(bounds):
        state.pop("replay_ts", None)
        return None
    first, last = (r["event_ts"] for r in bounds)
    current = max(first, min(last, state.get("replay_ts", last)))
    if last == first:
        state.replay_ts = last
        return last
    playing = state.get("playing", False)
    if "timeline" not in state:
        seek(current)
    elif int(state.timeline.timestamp()) != current:
        seek(max(first, min(last, int(state.timeline.timestamp()))))
    with st.container(horizontal=True, vertical_alignment="center", key="transport"):
        for step, icon, label in [(-1, "skip_previous", "Observation précédente"),
                                  (0, "pause" if playing else "play_arrow", "Pause" if playing else "Lecture"),
                                  (1, "skip_next", "Observation suivante")]:
            if st.button(label if not step else "", icon=f":material/{icon}:", help=label,
                         disabled=(step < 0 and current == first) or (step > 0 and current == last)):
                if step:
                    bound = "$lt" if step < 0 else "$gt"
                    point = data.db().positions_history.find_one(
                        {"mode": "replay", "event_ts": {bound: current}}, {"event_ts": 1},
                        sort=[("event_ts", step)], max_time_ms=4000)
                    if point:
                        seek(point["event_ts"])
                    state.playing = False
                else:
                    seek(first if current == last else current)
                    state.playing = not playing
                st.rerun()
        speed = st.select_slider("Vitesse", [1, 2, 4], format_func=lambda n: f"×{n}", width=112)
        if playing:
            advance = int((time.monotonic()-state.tick)*speed)
            state.tick += advance / speed
            state.timeline = datetime.fromtimestamp(min(last, state.replay_ts + advance), timezone.utc)
        cursor = st.slider("Instant UTC", datetime.fromtimestamp(first, timezone.utc),
                           datetime.fromtimestamp(last, timezone.utc), step=timedelta(seconds=1),
                           format="DD/MM HH:mm:ss", key="timeline")
        state.replay_ts = int(cursor.timestamp())
        if playing and state.replay_ts >= last:
            state.playing = False
            st.rerun()
    return last


def select_marker():
    event = state.get("map_"+source)
    if event and event.get("revision") == state.get("map_revision") and event["id"] in state.get("map_ids", ()):
        state[choice] = event["id"]


def select_row(key, ids):
    picked = state[key].selection.rows
    if picked and 0 <= picked[0] < len(ids):
        state[choice] = ids[picked[0]]


def close():
    state[choice] = None


def flight_list(planes):
    frame = pd.DataFrame(planes.values(), columns=MAP.split())
    frame["État"] = frame.alert_flag.eq(True).map({True: "Signalé", False: "Observé"})
    frame["UTC"] = frame.event_ts.map(utc)
    with st.expander("Liste des vols", icon=":material/list_alt:"):
        term = st.text_input("Rechercher dans la liste", placeholder="Indicatif, ICAO24, source…")
        mask = frame[["icao24", "callsign", "source"]].fillna("").agg(" ".join, axis=1).str.contains(term, case=False, regex=False)
        subset = frame[mask]
        ids = list(planes)
        labels = {"callsign":"Indicatif", "icao24":"ICAO24", "État":"État", "UTC":"Observation UTC",
                  "altitude_m":"Altitude (m)", "velocity_mps":"Vitesse (m/s)", "heading_deg":"Route (°)",
                  "vertical_rate_mps":"Taux vertical (m/s)", "latitude":"Latitude (°)", "longitude":"Longitude (°)",
                  "source":"Source", "weather_upper_match":"Météo altitude", "model_status":"Modèle"}
        # A sorted or filtered refresh must not leave an unrelated row highlighted.
        row_ids = tuple(ids[i] for i in subset.index)
        table_key = f"flight_list_{source}_{hash((row_ids, state.get(choice)))}"
        st.dataframe(subset[[*labels, "event_ts"]], column_config={**labels, "event_ts":None}, key=table_key,
                     hide_index=True, width="stretch", selection_mode="single-row", on_select=partial(select_row, table_key, row_ids))
        if not subset.empty:
            chart(px.scatter(subset, x="velocity_mps", y="altitude_m", color="État",
                             hover_name="icao24", hover_data=["callsign","UTC"],
                             labels={"altitude_m":"Altitude (m)", "velocity_mps":"Vitesse sol (m/s)", "callsign":"Indicatif"},
                             title="Dernières positions de la liste", height=260))


@feed(playback=True)
def render():
    if source != mode():
        state.mode_changed = False
        st.rerun()
    for k, v in defaults.items():
        state.setdefault(k, v)
    bar = st.container()
    summary = st.container(key="summary")
    with st.container(horizontal=True, key="workspace"):
        left = st.container(key="geography")
        right = st.container(key="details", width=370)
    with left:
        canvas = st.container()
        end = playback() if source == "replay" else None
    query = window()
    historical = end is not None and state.replay_ts < end
    if historical:
        query["event_ts"]["$gte"] = state.replay_ts - maximum
    if source == "live":
        state.map_read_utc = query["event_ts"]["$lte"]
        query["event_ts"]["$gte"] = state.map_read_utc - state.age
    records = rows("positions_history" if historical else "positions_current", query, MAP, 6000 if historical else (0 if source == "live" else 1200))
    if end and not historical and not records:
        records = rows("positions_history", query, MAP, 6000)
    if source == "live":
        records = [r for r in records if contains(r.get("latitude"), r.get("longitude"))]
    planes = aircraft(records, state.alt, state.speed, state.flagged, state.weather)
    if source != "live":
        planes = dict(list(planes.items())[:1200])
    last = records[0]["event_ts"] if records else None
    if not last and source == "live":
        last = data.latest({**query, "event_ts":{"$lte":state.map_read_utc}})
    with bar:
        header(planes, filters, last)
        chips()
    selected = planes.get(state.get(choice))
    with summary:
        if state.get(choice) and not selected:
            st.warning("Sélection hors fenêtre ou exclue par les filtres.")
            st.button("Effacer la sélection", on_click=close)
        if not records:
            st.warning(f"RETARDÉ · Dernière observation {utc(last)} UTC" if last else "AUCUNE DONNÉE · Aucune position disponible.")
        elif not planes:
            st.info("Aucune position valide pour ces filtres.")
        else:
            alerts, predictions = [data.db()[name].count_documents(query, maxTimeMS=4000) for name in ("alerts", "predictions")]
            coverage = sum(bool(r.get("weather_upper_match")) for r in planes.values()) / len(planes)
            metrics([("Avions affichés", len(planes)), ("Alertes enregistrées", alerts),
                     ("Prédictions disponibles", predictions), ("Météo en altitude", f"{coverage:.1%}")])
    parts = []
    if selected:
        history = dict(query, icao24=selected["icao24"], source=selected.get("source"))
        if selected.get("segment_id"):
            history["segment_id"] = selected["segment_id"]
        gap = 300 if history["source"] == "adsb.lol" else 180
        history["event_ts"] = {**query.get("event_ts", {}), "$lte": selected["event_ts"]}
        points = rows("positions_history", history, "event_ts latitude longitude altitude_m velocity_mps vertical_rate_mps weather_upper_match weather_surface_match", 100)
        if not points or points[0]["event_ts"] != selected["event_ts"]:
            points.insert(0, selected)
        parts = segments(points[:100], gap)
        with right:
            flight_card(selected, parts, close, gap)
    state.map_revision = state.get("map_revision", 0) + 1
    state.map_ids = set(planes)
    with canvas:
        radar(outline=OUTLINE, points=[marker(r) for r in planes.values()], selected=state.get(choice) if selected else None,
              lines=lines(parts), mode=source, night=state.night, key="map_"+source,
              revision=state.map_revision, on_change=select_marker)
    with left:
        if source == "live":
            st.caption("Tanger – Lagouira · Positions reçues dans le périmètre terrestre. "
                       "FlyItalyADSB parcourt trois zones en environ 30 s par défaut. Couverture variable.")
        st.caption("[FlyItalyADSB](https://flyitalyadsb.com/) · [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/) · [adsb.lol](https://www.adsb.lol/) · [ODbL 1.0](https://opendatacommons.org/licenses/odbl/1-0/) · ADS-B Exchange · [Open-Meteo](https://open-meteo.com/)")
        with st.expander("Sources et limites", icon=":material/info:"):
            st.write("Couverture partielle, usage analytique uniquement. Les vols et la couverture météo suivent les filtres. Alertes et prévisions comptent les événements de la fenêtre avant filtrage. Hors direct, 1 200 appareils maximum. Les disques indiquent une direction inconnue.")
            st.write(f"Rejeu sur {maximum} s et 6 000 observations maximum. En fin de rejeu, dernière position par appareil et totaux cumulés. Direct actualisé toutes les 10 s.")
    if planes:
        flight_list(planes)


render()
