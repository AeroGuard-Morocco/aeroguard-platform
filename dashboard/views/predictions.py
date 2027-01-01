import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.components.ui import chart, feed, heading
from dashboard.services.analysis import prediction_table, target_time
from dashboard.services.data import PRED, demo, report, rows, utc, window

heading("Prédictions ML", "Les valeurs futures sont estimées. Les mesures reçues à l’échéance sont indiquées séparément.", "model_training")


@feed
def stream():
    st.markdown("#### Prévisions du flux")
    query = window()
    predictions = rows("predictions", query, PRED, 200)
    if not predictions:
        st.info("Aucune prédiction disponible. Vérifiez le bundle et les mesures de deux positions successives espacées de 300 s au maximum pour adsb.lol ou de 180 s pour les autres sources.")
        return
    pairs = [{"source": p.get("source"), "icao24": p["icao24"], "event_ts": target_time(p)} for p in predictions if target_time(p)]
    observed = rows("positions_history", {**query, "$or": pairs}, "source icao24 event_ts altitude_m velocity_mps", 200) if pairs else []
    table = pd.DataFrame(prediction_table(predictions, observed))
    table["Observation UTC"] = table.event_ts.map(utc)
    table["Échéance UTC"] = table.target_ts.map(lambda t: utc(t) if pd.notna(t) else "—")
    aircraft = st.multiselect("Filtrer les prévisions par ICAO24", sorted(table.icao24.unique()), placeholder="Tous les avions")
    if aircraft:
        table = table[table.icao24.isin(aircraft)]
    st.caption("200 dernières prédictions maximum · Erreur = prévision − mesure au même instant UTC, sans interpolation.")
    if not observed:
        st.info("Aucune mesure à l’échéance exacte. Une collecte espacée de plus de 60 s peut manquer la cible à 60 s.")
    for field, label, variant in [("altitude_m", "Altitude (m)", "altitude_variant"), ("velocity_mps", "Vitesse (m/s)", "velocity_variant")]:
        selected = table.reindex(columns=["Observation UTC", "source", "icao24", field, "predicted_"+field, "Échéance UTC",
                                          "future_observed_"+field, "error_"+field, "prediction_horizon_s",
                                          variant, "model_version", "scored_at", "weather_upper_match", "missing_features"])
        selected.columns = ["Observation UTC", "Source", "ICAO24", "Mesure initiale", "Prévision", "Échéance UTC",
                            "Mesure future", "Erreur", "Horizon (s)", "Variante RF", "Version", "Générée (UTC)",
                            "Météo altitude", "Variables absentes"]
        st.markdown("**" + label + "**")
        fmt = {k: st.column_config.NumberColumn(format="%.2f") for k in
               ("Mesure initiale", "Prévision", "Mesure future", "Erreur") if selected[k].notna().any()}
        st.dataframe(selected, hide_index=True, width="stretch", height=200, column_config=fmt)
        compared = selected.dropna(subset=["Mesure future", "Prévision"])
        if not compared.empty:
            chart(px.scatter(compared, x="Mesure future", y="Prévision", hover_name="ICAO24",
                                       title=label + " · Comparaison à échéance exacte"), width="stretch")
    st.caption("Une variante vide indique une information non enregistrée. Le choix du modèle d’anomalie ne détermine pas celui de la régression.")


stream()
st.divider()
st.subheader("Évaluation hors ligne · Gold")
prefix = "demo_" if demo() else ""
evaluation = report(prefix + "ml_holdout_evaluation.json")
training = report(prefix + ("ml_metrics.json" if demo() else "iceberg_ml_metrics.json"))
if not evaluation or not training:
    st.info("Rapports d’entraînement ou de test absents. Exécutez les étapes train et evaluate du pipeline.")
elif training.get("model_version") != evaluation.get("model_version"):
    st.warning("Les versions des rapports diffèrent. Comparaison suspendue.")
else:
    dates = evaluation.get("test_dates", [])
    st.write(evaluation.get("model_version"))
    if dates:
        st.caption(f"Test du {min(dates)} au {max(dates)} · {len(dates)} jours observés · {evaluation['common_test_rows']} lignes communes")
    st.json(training["common_cohort"], expanded=False)
    st.caption("A · cinématique seule　 B · cinématique et météo　 Persistance · variation nulle")
    for task, variants in evaluation["regression"].items():
        results = []
        for name, detail in variants.items():
            if detail.get("status") == "evaluated":
                results.append({"Modèle": name, "N": detail["n"], **detail["prediction_delta"],
                                "RMSE persistance": detail["persistence_delta"]["rmse"],
                                "Gain (%)": detail.get("rmse_gain_vs_persistence_pct")})
        st.markdown("#### Variation à 60 s · " + ("Altitude (m)" if task == "altitude" else "Vitesse (m/s)"))
        if len(results) != 2 or results[0]["N"] != results[1]["N"]:
            st.warning("Comparaison A/B indisponible sur une cohorte commune.")
            continue
        data = pd.DataFrame(results).rename(columns={"mae": "MAE", "rmse": "RMSE", "r2": "R²"})
        st.dataframe(data, hide_index=True, width="stretch")
        for col, metric in zip(st.columns(3), ["RMSE", "MAE", "Gain (%)"]):
            fig = px.bar(data, x="Modèle", y=metric, color="Modèle", text_auto=".3f", height=260)
            fig.update_layout(showlegend=False, margin=dict(t=25, b=10))
            chart(fig, host=col, key=task+metric, width="stretch")
    st.markdown("#### Isolation Forest")
    st.caption("Seuil au 99e percentile de validation. Sans incidents étiquetés, le taux de signalement ne mesure pas la précision.")
    st.dataframe([{"Variante": k, **v} for k, v in evaluation["anomaly"].items() if isinstance(v, dict)], hide_index=True)
