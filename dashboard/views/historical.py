import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.components.ui import chart, download, heading, metrics, number
from dashboard.services.data import demo, gold, mode, utc

heading("Analyses historiques", "Iceberg Gold · " + ("Simulation" if demo() else "ADS-B Exchange et Open-Meteo") +
        " · Volumes échantillonnés, couverture nationale non exhaustive.", "query_stats")
try:
    frame = gold()
except (OSError, ValueError, KeyError):
    st.warning("Export Gold incomplet ou inaccessible. Vérifiez le contrôle gate-gold.")
    st.stop()
if mode() == "replay" and "replay_ts" in st.session_state:
    st.caption(f"Échantillons Gold arrêtés au {utc(st.session_state.replay_ts)} UTC, selon le curseur du radar.")
if frame.empty:
    st.info("Aucun export Gold disponible pour cet environnement.")
    st.stop()
if frame.attrs.get("partial"):
    st.warning("Export volumineux · Analyse limitée aux 300 000 premières positions du fichier Gold.")
frame["event_date"] = pd.to_datetime(frame.event_date).dt.date
first, last = frame.event_date.min(), frame.event_date.max()
period = st.date_input("Période observée (UTC)", (first, last), min_value=first, max_value=last)
if len(period) != 2:
    st.info("Sélectionnez la fin de la période.")
    st.stop()
data = frame[frame.event_date.between(*period)]
if data.empty:
    st.info("Aucun échantillon sur cette période. Le trafic réel est inconnu.")
    st.stop()
days = data.event_date.nunique()
gaps = (period[1] - period[0]).days + 1 - days
metrics([("Positions échantillonnées", number(len(data))), ("Journées échantillonnées", days),
         ("Couverture météo au sol", f"{data.weather_surface_match.fillna(False).mean():.1%}"),
         ("Couverture en altitude", f"{data.weather_upper_match.fillna(False).mean():.1%}")])
st.caption(f"Du {data.event_date.min()} au {data.event_date.max()} · {gaps} jours sans mesure dans la sélection · "
           f"{number(data.icao24.nunique())} avions distincts sur la période")
st.subheader("Rythme du trafic")
st.caption("Appareils distincts par jour de semaine et heure UTC sur la période choisie · Case vide = aucune observation.")
hours = data.dropna(subset=["icao24", "hour_utc"]).groupby(
    [pd.to_datetime(data.event_date).dt.dayofweek, "hour_utc"]).icao24.nunique()
if not hours.empty:
    matrix = hours.unstack().reindex(index=range(7), columns=range(24))
    matrix.index = ["Lun", "Mar", "Mer", "Jeu", "Ven", "Sam", "Dim"]
    heat = px.imshow(matrix, aspect="auto", height=320, color_continuous_scale=["#cdf7f1", "#00a99d", "#123861"],
                     labels={"x": "Heure UTC", "y": "", "color": "Appareils"})
    heat.update_traces(hoverongaps=False)
    heat.update_layout(margin=dict(t=20,b=15))
    chart(heat, width="stretch", theme=None)
kinematics = data.dropna(subset=["altitude_m", "velocity_mps"])
if not kinematics.empty:
    sample = kinematics.sample(min(len(kinematics), 5000), random_state=42).copy()
    status = sample.get("on_ground", pd.Series(index=sample.index, dtype="object"))
    sample["Statut"] = status.map({True: "Au sol", False: "En vol"}).fillna("Inconnu")
    chart(px.scatter(sample, x="altitude_m", y="velocity_mps", color="Statut",
                    hover_data=["icao24", "event_date", "hour_utc"], opacity=.55,
                    labels={"altitude_m": "Altitude (m)", "velocity_mps": "Vitesse sol (m/s)"},
                    title=f"Altitude et vitesse · {number(len(sample))} positions échantillonnées"),
                    width="stretch")
if {"latitude", "longitude"} <= set(data):
    geo = data.loc[data.latitude.between(-90, 90) & data.longitude.between(-180, 180), ["latitude", "longitude"]]
    if not geo.empty:
        from dashboard.components.flight import radar
        cells = geo.round(1).value_counts().head(2000)
        st.markdown("#### Densité géographique")
        st.caption("Nombre de positions par maille de 0,1° · 2 000 mailles les plus observées au maximum · Zones vides sans mesure.")
        from producers.coverage_area import OUTLINE
        radar(outline=OUTLINE, mode="gold", night=st.session_state.night, density=[dict(xy=list(xy), count=int(n)) for xy, n in cells.items()], key="gold_map")
daily = data.groupby("event_date").agg(positions=("icao24", "size"), avions=("icao24", "nunique"),
    température_moyenne_C=("temperature_2m", "mean"), vent_moyen_ms=("wind_speed_10m", "mean")).reset_index()
metric = st.radio("Trafic journalier", ["Appareils distincts", "Positions"], horizontal=True, key="traffic_series")
field = "positions" if metric == "Positions" else "avions"
traffic = px.line(daily, x="event_date", y=field, markers=True,
                  labels={"event_date":"Date UTC", field:metric or "Appareils distincts"})
traffic.update_layout(hovermode="x unified", xaxis_rangeslider_visible=True, height=355)
chart(traffic)
st.caption("Une mesure par date échantillonnée. Les intervalles entre dates ne représentent pas une collecte continue.")
a, b = st.columns(2)
for col, field, title in [(a, "hour_utc", "Heure UTC"), (b, "grid_id", "Cellule géographique")]:
    counts = data.groupby(field).size().reset_index(name="Positions")
    chart(px.bar(counts, x=field, y="Positions", title=title, labels={field: title}), host=col, width="stretch")
    with col.expander("Tableau · " + title):
        st.dataframe(counts, hide_index=True, column_config={field:title})
        download(counts, field)
st.markdown("#### Météo de surface et qualité")
st.dataframe(daily, hide_index=True, width="stretch", column_config={"event_date":"Date UTC", "température_moyenne_C":"Température moyenne (°C)", "vent_moyen_ms":"Vent moyen (m/s)"})
download(daily, "jours_gold")
st.caption("Taux de valeurs manquantes · Calcul sur les positions de la période sélectionnée")
names = dict(event_date="Date", hour_utc="Heure UTC", icao24="ICAO24", grid_id="Cellule",
             weather_surface_match="Météo au sol", weather_upper_match="Météo en altitude",
             altitude_m="Altitude", velocity_mps="Vitesse", temperature_2m="Température à 2 m",
             wind_speed_10m="Vent à 10 m", latitude="Latitude", longitude="Longitude",
             on_ground="Au sol", event_ts="Horodatage")
st.dataframe((data.rename(columns=names).isna().mean()*100).round(2).rename("Manquant (%)").rename_axis("Mesure").reset_index(), hide_index=True)
if days > 1:
    st.markdown("#### Comparer deux journées")
    st.caption("Comparaison descriptive des mêmes heures et cellules observées. La fréquence d’échantillonnage peut différer.")
    choices = daily.event_date.tolist()
    left, right = st.columns(2)
    d1 = left.selectbox("Jour de référence", choices)
    d2 = right.selectbox("Jour comparé", choices, index=len(choices)-1)
    keys = ["grid_id", "hour_utc"]
    groups = [data[data.event_date == day].set_index(keys) for day in (d1, d2)]
    common = groups[0].index.intersection(groups[1].index)
    if common.empty or d1 == d2:
        st.info("Choisissez deux journées différentes avec une couverture commune.")
    else:
        comparison = []
        for subset in groups:
            shared = subset[subset.index.isin(common)]
            comparison.append({"Date": shared.event_date.iloc[0], "Cellules-heures": len(common),
                               "Positions": len(shared), "Avions distincts": shared.icao24.nunique(),
                               "Couverture sol (%)": 100 * shared.weather_surface_match.fillna(False).mean()})
        st.dataframe(comparison, hide_index=True)
        download(pd.DataFrame(comparison), "comparaison")
