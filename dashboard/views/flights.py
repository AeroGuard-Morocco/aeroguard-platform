import os
import time

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dashboard.components.ui import feed, metrics
from dashboard.services.data import MAP, db, latest, mode, rows, utc, window

with st.sidebar.expander("Filtres de la carte", icon=":material/tune:"):
    altitude = st.slider("Altitude (m)", -1000, 30000, (-1000, 30000), 100)
    speed = st.slider("Vitesse (m/s)", 0, 600, (0, 600))
    flagged = st.checkbox("Signalements uniquement")
    weather = st.checkbox("Météo de surface disponible")
    age = None
    if mode() == "live":
        maximum = int(os.getenv("LIVE_MAX_AGE_S", "600"))
        age = st.number_input("Âge maximal (s)", 1, maximum, maximum)
    st.caption("Les plages complètes conservent les mesures absentes. Les autres plages les excluent.")


def value(r, field, unit=""):
    x = r.get(field)
    return f"{x:,.2f} {unit}" if isinstance(x, (float, int)) else "—"


@feed
def render():
    query = window()
    if age:
        query["event_ts"]["$gte"] = query["event_ts"]["$lte"] - age
        st.session_state["map_read_utc"] = query["event_ts"]["$lte"]
    records = rows("positions_current", query, MAP, 1200)
    alerts = db().alerts.count_documents(query, maxTimeMS=4000)
    predictions = db().predictions.count_documents(query, maxTimeMS=4000)
    coverage = sum(bool(r.get("weather_upper_match")) for r in records)
    metrics([("Avions affichés", len(records)), ("Alertes enregistrées", alerts),
             ("Prédictions disponibles", predictions),
             ("Météo en altitude", f"{coverage/len(records):.1%}" if records else "—")])
    if not records:
        last = latest({"mode": "live", "source": {"$in": ["opensky", "adsb.lol"]}, "event_ts": {"$lte": int(time.time())}}) if age else None
        st.warning(f"RETARDÉ · Dernière observation {utc(last)} UTC, hors fenêtre." if last else "AUCUNE DONNÉE · Aucune position disponible.")
        return
    st.caption(f"Dernière observation {utc(records[0]['event_ts'])} UTC · KPI avant filtres métier · 1 200 avions maximum")
    st.caption("Sources · " + ", ".join(sorted({r.get("source") or mode() for r in records})))
    by_id = {r["icao24"]: r for r in records}
    key = "aircraft_" + mode()
    if st.session_state.get(key) not in by_id:
        st.session_state[key] = None
    selected = st.selectbox("Rechercher par ICAO24 ou indicatif", [None, *sorted(by_id)],
                            format_func=lambda k: f"{k} · {by_id[k].get('callsign') or 'Sans indicatif'}" if k else "Tous les avions",
                            key=key, label_visibility="collapsed", placeholder="Tous les avions · Rechercher par ICAO24 ou indicatif")
    filtered = records
    for field, limits, full in [("altitude_m", altitude, (-1000, 30000)), ("velocity_mps", speed, (0, 600))]:
        if limits != full:
            filtered = [r for r in filtered if r.get(field) is not None and limits[0] <= r[field] <= limits[1]]
    filtered = [r for r in filtered if (not selected or selected == r["icao24"])
                and (not flagged or r.get("alert_flag")) and (not weather or r.get("weather_surface_match"))]
    if not filtered:
        st.info("Aucun avion ne correspond à ces filtres.")
        return
    frame = pd.DataFrame(filtered, columns=MAP.split())
    frame["État"] = frame.alert_flag.eq(True).map({True: "Signalé", False: "Observé"})
    frame["UTC"] = frame.event_ts.map(utc)
    points = frame.dropna(subset=["latitude", "longitude"])
    if not points.empty:
        fig = go.Figure(layout=dict(height=460, showlegend=True,
            map=dict(style="carto-positron", center=dict(lat=34, lon=-7), zoom=5.4)))
        fields = ["icao24", "callsign", "UTC", "altitude_m", "velocity_mps", "heading_deg"]
        for label, color in [("Observé", "#007D83"), ("Signalé", "#C83B33")]:
            group = points[points["État"] == label]
            if group.empty:
                continue
            fig.add_trace(go.Scattermap(name=label, lat=group.latitude, lon=group.longitude,
                mode="markers", marker=dict(size=14, color=color),
                customdata=group[fields].fillna("—").to_numpy(),
                hovertemplate=("<b>%{customdata[0]} · %{customdata[1]}</b><br>%{customdata[2]} UTC"
                               "<br>%{lat:.4f}°, %{lon:.4f}°<br>Altitude %{customdata[3]} m"
                               "<br>Vitesse %{customdata[4]} m/s · Cap %{customdata[5]}°<extra></extra>")))
        if selected:
            history = dict(query, icao24=selected)
            if age:
                history["source"] = by_id[selected]["source"]
            gap = 300 if history.get("source") == "adsb.lol" else 180
            trail = rows("positions_history", history, "latitude longitude event_ts", 100)
            trail.reverse()
            segments = []
            for point in trail:
                if not segments or point["event_ts"] - segments[-1][-1]["event_ts"] > gap:
                    segments.append([])
                segments[-1].append(point)
            for segment in segments:
                if len(segment) > 1:
                    fig.add_trace(go.Scattermap(lat=[p.get("latitude") for p in segment],
                        lon=[p.get("longitude") for p in segment], mode="lines+markers",
                        line=dict(color="#235387", width=3), text=[utc(p["event_ts"]) for p in segment],
                        hovertemplate="%{text} UTC<extra></extra>", showlegend=False))
            st.caption(f"Trajectoire · 100 dernières positions maximum, coupure après {gap} s sans mesure.")
        fig.update_layout(margin=dict(l=0, r=0, t=0, b=0), legend_orientation="h",
                          uirevision=selected or mode())
        st.plotly_chart(fig, key="traffic_map", width="stretch")
    else:
        st.info("Coordonnées indisponibles.")
    if selected:
        r = by_id[selected]
        with st.container(border=True):
            st.markdown("**Fiche avion**")
            st.text(f"{selected}  /  {r.get('callsign') or '—'}    {utc(r['event_ts'])} UTC")
            if age:
                st.caption(f"Âge de la mesure · {int(time.time())-r['event_ts']} s")
            a, b, c = st.columns(3)
            a.write(f"Latitude {r.get('latitude')} · Longitude {r.get('longitude')}")
            a.write(f"Altitude {value(r,'altitude_m','m')} · Vitesse {value(r,'velocity_mps','m/s')}")
            a.write(f"Cap {value(r,'heading_deg','°')} · Taux vertical {value(r,'vertical_rate_mps','m/s')}")
            b.write("Météo de surface " + ("disponible" if r.get("weather_surface_match") else "absente"))
            b.write(f"Température {value(r,'temperature_2m','°C')} · Vent {value(r,'wind_speed_10m','m/s')}")
            b.write("Météo 250 hPa " + ("compatible" if r.get("weather_upper_match") else "non associée"))
            c.write(f"ML · {r.get('model_status') or 'indisponible'}")
            c.write("Signalement · " + (r.get("alert_type") or "aucun"))
            c.write(f"Prévision +{r.get('prediction_horizon_s') or '—'} s · {value(r,'predicted_altitude_m','m')} / {value(r,'predicted_velocity_mps','m/s')}")
    st.caption(f"{len(frame)} avions après filtrage · Zone pilote 32–36° N / 9–5° O · Altitude barométrique")
    st.dataframe(frame.reindex(columns=["source", "icao24", "callsign", "event_ts", "UTC", "État", "latitude", "longitude", "altitude_m",
                       "velocity_mps", "heading_deg", "weather_upper_match", "model_status"]),
                 column_config={"event_ts": None}, hide_index=True, width="stretch")


render()
