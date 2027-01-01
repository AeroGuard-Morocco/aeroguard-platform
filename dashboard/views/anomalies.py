from datetime import datetime, timezone

import pandas as pd
import streamlit as st

from dashboard.components.ui import chart, download, feed, heading
from dashboard.services.analysis import codes, explain
from dashboard.services.data import ALERT, LIMIT, mode, rows, utc, window

heading("Détection d’anomalies", "Un signalement est une invitation à analyser les mesures. Il ne prouve aucun incident.", "troubleshoot")
day = st.date_input("Historique · date UTC facultative", value=None, key="day_"+mode())
if day:
    st.caption("Historique de la journée sélectionnée, y compris les observations hors fenêtre récente.")
order = st.toggle("Du plus ancien au plus récent")


@feed
def render():
    query = window()
    if day:
        start = int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp())
        query["event_ts"] = {"$gte": start, "$lt": start + 86400,
                             "$lte": query.get("event_ts", {}).get("$lte", start + 86400)}
    records = rows("alerts", query, ALERT)
    if not records:
        st.info("Aucun signalement pour cette période. Une collection vide ne garantit pas la disponibilité du flux.")
        return
    st.caption(f"Filtres sur les {LIMIT} derniers signalements au maximum.")
    left, right = st.columns(2)
    rules = left.multiselect("Règles", sorted({c for r in records for c in codes(r)}), format_func=lambda c: explain(c)[0], placeholder="Toutes les règles")
    planes = right.multiselect("ICAO24", sorted({r["icao24"] for r in records}), placeholder="Tous les avions")
    selected = [r for r in records if (not rules or set(rules).intersection(codes(r)))
                and (not planes or r["icao24"] in planes)]
    if not selected:
        st.info("Aucun événement pour ces critères.")
        return
    if len(selected) > 1:
        import plotly.express as px

        reasons = pd.Series([explain(c)[0] for r in selected for c in codes(r)]).value_counts()
        if not reasons.empty:
            fig = px.bar(reasons.rename_axis("Motif").reset_index(name="Occurrences"),
                         x="Occurrences", y="Motif", orientation="h", height=280,
                         title="Motifs enregistrés · plusieurs motifs possibles par événement")
            fig.update_layout(margin=dict(l=5, r=15, t=50, b=10), yaxis_title=None)
            chart(fig, width="stretch")
    if order:
        selected.reverse()
    events = {r["event_id"]: r for r in selected}
    event = st.selectbox("Signalement à examiner", list(events),
        format_func=lambda k: f"{utc(events[k]['event_ts'])} UTC · {events[k]['icao24']} · {explain(events[k].get('alert_type') or '—')[0]}")
    row = events[event]
    with st.container(border=True):
        st.markdown("#### Pourquoi cet événement a-t-il été signalé ?")
        for code in codes(row):
            title, condition = explain(code)
            st.markdown(f"**{title}** · {condition}")
        if not codes(row):
            st.info("Aucun motif enregistré.")
        values = {"Altitude (m)": "altitude_m", "Vitesse (m/s)": "velocity_mps", "Au sol": "on_ground",
                  "Vertical déclaré (m/s)": "vertical_rate_mps", "Montée observée (m/s)": "climb_rate_obs_mps",
                  "Rotation (°/s)": "turn_rate_dps", "Âge source (s)": "position_age_s",
                  "Score IF": "anomaly_score", "Seuil IF": "anomaly_threshold"}
        st.dataframe([{label: row.get(field) for label, field in values.items()}], hide_index=True, width="stretch")
        st.caption(f"Modèle {row.get('model_version') or 'non renseigné'} · Variante IF {row.get('model_variant') or '—'} · "
                   f"Météo sol {'oui' if row.get('weather_surface_match') else 'non'} · Altitude {'oui' if row.get('weather_upper_match') else 'non'}")
        st.caption("Seuils des règles du code actuel. Le seuil statistique est affiché uniquement si enregistré avec cet événement.")
    table = pd.DataFrame([{**r, "UTC": utc(r["event_ts"]), "Motifs": " · ".join(explain(c)[0] for c in codes(r))}
                          for r in selected])
    st.dataframe(table, column_order=["UTC", "source", "icao24", "Motifs", "anomaly_score", "model_version", "weather_upper_match"],
                 hide_index=True, width="stretch")
    if "source" in table and table.source.eq("adsb.lol").any():
        table.loc[table.source.eq("adsb.lol"), "attribution"] = (
            "© contributeurs adsb.lol https://www.adsb.lol/ · ODbL 1.0 "
            "https://opendatacommons.org/licenses/odbl/1-0/")
    if "source" in table:
        table.loc[table.source.eq("flyitalyadsb"), "attribution"] = (
            "FlyItalyADSB https://flyitalyadsb.com/ · CC BY-SA 4.0")
    download(table, f"alertes_{mode()}")


render()
