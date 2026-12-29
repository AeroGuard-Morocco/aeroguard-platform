import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.components.ui import download, heading, metrics, number
from dashboard.services.data import demo, gold

heading("Historical Analytics", "Iceberg Gold · " + ("Simulation" if demo() else "ADS-B Exchange et Open-Meteo") +
        " · Volumes échantillonnés, couverture nationale non exhaustive.", "query_stats")
try:
    frame = gold()
except (OSError, ValueError, KeyError):
    st.warning("Export Gold incomplet ou inaccessible. Vérifiez le contrôle gate-gold.")
    st.stop()
if frame.empty:
    st.info("Aucun export Gold disponible pour cet environnement.")
    st.stop()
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
daily = data.groupby("event_date").agg(positions=("icao24", "size"), avions=("icao24", "nunique"),
    température_moyenne_C=("temperature_2m", "mean"), vent_moyen_ms=("wind_speed_10m", "mean")).reset_index()
st.plotly_chart(px.bar(daily, x="event_date", y="positions", title="Positions par date échantillonnée",
                       labels={"event_date": "Date UTC"}), width="stretch")
a, b = st.columns(2)
for col, field, title in [(a, "hour_utc", "Heure UTC"), (b, "grid_id", "Cellule géographique")]:
    counts = data.groupby(field).size().reset_index(name="Positions")
    col.plotly_chart(px.bar(counts, x=field, y="Positions", title=title, labels={field: title}), width="stretch")
    with col.expander("Tableau · " + title):
        st.dataframe(counts, hide_index=True)
        download(counts, field)
st.markdown("#### Météo de surface et qualité")
st.dataframe(daily, hide_index=True, width="stretch")
download(daily, "jours_gold")
st.caption("Taux de valeurs manquantes · Calcul sur les positions de la période sélectionnée")
st.dataframe((data.isna().mean()*100).round(2).rename("Manquant (%)").reset_index(), hide_index=True)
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
