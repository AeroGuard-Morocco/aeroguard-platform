import streamlit as st
from dashboard.components.ui import heading

heading("Architecture et méthode", "ENSIAS · Business Intelligence & Analytics", "account_tree")
for col, title, source, steps in zip(st.columns(2), ["Flux opérationnel", "Études historiques"],
        ["adsb.lol / OpenSky + Open-Meteo", "ADS-B Exchange + Open-Meteo"],
        ["Kafka → Flink → règles et ML → MongoDB → Streamlit",
         "Spark → Iceberg Bronze / Silver / Gold → entraînement et test chronologique"]):
    with col.container(border=True):
        st.markdown("**" + title + "**")
        st.write(source)
        st.write(steps)
st.write("Airflow orchestre les contrôles et les traitements bornés. La zone pilote couvre 32–36° N et 9–5° O. La météo est associée par cellule de 1° et heure UTC. Une correspondance en altitude exige un écart maximal de 1 000 m avec la surface 250 hPa.")
st.write("La trajectoire reprend des positions observées. Une interruption supérieure à 300 s pour adsb.lol ou à 180 s pour les autres sources coupe le segment. Le modèle A utilise la cinématique, B ajoute la météo. Les variations à 60 s sont évaluées sur les dernières journées, séparées de l’entraînement et de la validation.")
st.subheader("Repères")
st.markdown("""
- **ICAO24** désigne l’adresse de l’appareil. Le **callsign** est l’indicatif transmis.
- **MAE** mesure l’erreur absolue moyenne. **RMSE** donne plus de poids aux grands écarts. **R²** compare à une prédiction constante égale à la moyenne.
- **Persistance** conserve la dernière valeur. **Isolation Forest** signale des observations atypiques sans estimer une probabilité d’incident.
- Les lacunes de couverture, le vent modélisé et la fréquence variable des observations limitent les conclusions.
""")
