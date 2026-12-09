"""AeroGuard Morocco - M3.4 : tableau de bord Streamlit.

Lancer :   streamlit run dashboard/app.py
Entrees :  data/gold/positions_scored.parquet et reports/ml_metrics.json,
           produits par `python ml/train.py`.
"""
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.express as px
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from ml.features import (  # noqa: E402
    CRUISE_MIN_ALTITUDE_M, RULES, RULES_VERSION, SCORED_PATH, THRESHOLDS, WEATHER_FEATURES,
)

METRICS_PATH = ROOT / "reports" / "ml_metrics.json"
ALERT_SOURCES = {"Règles": "rule_alert", "Isolation Forest A": "if_A_alert",
                 "Isolation Forest B": "if_B_alert"}
COLORS = {"Normal": "#8395a7", "Signalé": "#e63946"}
ZONE_CENTER = {"lat": 34.0, "lon": -7.0}   # zone pilote 32-36°N, 9-5°W

st.set_page_config(page_title="AeroGuard Morocco", page_icon="✈️", layout="wide")


@st.cache_data(show_spinner="Chargement des positions ...")
def load_positions():
    return pd.read_parquet(SCORED_PATH)


def rounded(d, n=3):
    """Arrondit les colonnes numeriques seulement (pas les dates)."""
    return d.round({c: n for c in d.select_dtypes("number").columns})


@st.cache_data
def load_metrics():
    return json.loads(METRICS_PATH.read_text(encoding="utf-8"))


# ----------------------------------------------------------------- etat sans donnees
if not SCORED_PATH.exists() or not METRICS_PATH.exists():
    st.title("✈️ AeroGuard Morocco")
    st.warning("Aucune donnée analysée pour l'instant. Lancez d'abord : `python ml/train.py`")
    st.stop()

df = load_positions()
metrics = load_metrics()

# ----------------------------------------------------------------- barre laterale
st.sidebar.title("✈️ AeroGuard Morocco")
mode = st.sidebar.radio("Mode", ["Rejeu (historique)", "Direct"])
if mode == "Direct":
    st.title("Mode direct")
    st.info("Aucune donnée en direct pour l'instant. Ce mode lira MongoDB "
            "(`positions_current`, `alerts`, `kpi_latest`) quand le flux "
            "Kafka → Spark (M1/M2) sera branché.")
    st.stop()

months = sorted(df["month"].unique())
start, end = st.sidebar.select_slider("Période (fenêtres mensuelles)", options=months,
                                      value=(months[0], months[-1]))
sources = st.sidebar.multiselect("Sources de signalement", list(ALERT_SOURCES),
                                 default=["Règles", "Isolation Forest A"])
st.sidebar.caption(f"Règles : `{RULES_VERSION}` · Modèle : `{df['model_version'].iloc[0]}`")
st.sidebar.caption("Une fenêtre = environ 1 h (12:00-13:00 UTC) le 1er du mois, "
                   "selon les archives publiques ADS-B Exchange.")

view = df[(df["month"] >= start) & (df["month"] <= end)].copy()
view["alert"] = view[[ALERT_SOURCES[s] for s in sources]].any(axis=1) if sources else False
view["statut"] = np.where(view["alert"], "Signalé", "Normal")
expected = pd.period_range(start, end, freq="M").astype(str)

# ----------------------------------------------------------------- en-tete et KPI
st.title("AeroGuard Morocco — trafic, météo et signalements")
now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")
if view.empty:
    st.warning("Aucune position sur cette période.")
    st.stop()
st.caption(f"Données du {view['ts'].min():%Y-%m-%d %H:%M} au {view['ts'].max():%Y-%m-%d %H:%M} UTC · "
           f"mode rejeu · zone pilote 32-36°N / 9-5°W · heure de traitement {now} UTC")

k = st.columns(6)
k[0].metric("Positions", f"{len(view):,}")
k[1].metric("Avions distincts", f"{view['icao24'].nunique():,}")
k[2].metric("Fenêtres présentes", f"{view['month'].nunique()} / {len(expected)}")
k[3].metric("Météo surface", f"{view['weather_surface_match'].mean():.0%}")
k[4].metric("Météo 250 hPa", f"{view['wind_speed_250hPa'].notna().mean():.0%}")
k[5].metric("Positions signalées", f"{int(view['alert'].sum()):,}",
            help="Selon les sources choisies dans la barre latérale")

tabs = st.tabs(["🗺️ Carte", "📈 Trafic", "🚨 Alertes", "🛩️ Trajectoire",
                "🌦️ Qualité & météo", "🤖 Modèles"])

# ----------------------------------------------------------------- carte
with tabs[0]:
    month_sel = st.selectbox("Fenêtre affichée", sorted(view["month"].unique(), reverse=True))
    m = view[view["month"] == month_sel].sort_values("alert")
    st.caption(f"{len(m):,} positions, {m['icao24'].nunique()} avions, "
               f"{int(m['alert'].sum())} signalées · météo : {m['weather_model'].iloc[0]}")
    fig = px.scatter_map(
        m, lat="latitude", lon="longitude", color="statut", color_discrete_map=COLORS,
        hover_name="callsign", center=ZONE_CENTER, zoom=6, height=620,
        map_style="carto-positron",
        hover_data={"ts": "|%H:%M:%S", "altitude_m": ":.0f", "velocity_mps": ":.0f",
                    "rules_triggered": True, "if_A_score": ":.3f",
                    "latitude": False, "longitude": False, "statut": False})
    fig.update_traces(marker={"size": 7})
    fig.update_layout(margin={"l": 0, "r": 0, "t": 0, "b": 0}, legend_title_text="")
    st.plotly_chart(fig)

# ----------------------------------------------------------------- trafic
with tabs[1]:
    pm = (view.groupby("month")
              .agg(positions=("event_id", "size"), avions=("icao24", "nunique"),
                   signalees=("alert", "sum"))
              .reindex(expected).rename_axis("mois").reset_index())
    missing = pm.loc[pm["positions"].isna(), "mois"].tolist()
    if missing:
        st.warning(f"Fenêtres absentes (aucune archive, pas zéro trafic) : {', '.join(missing)}")
    c1, c2 = st.columns(2)
    c1.plotly_chart(px.bar(pm, x="mois", y="positions", title="Positions par fenêtre"))
    c2.plotly_chart(px.bar(pm, x="mois", y="avions", title="Avions distincts par fenêtre"))
    c3, c4 = st.columns(2)
    airlines = (view.drop_duplicates(["month", "icao24"])["callsign"].str[:3]
                .value_counts().head(12).rename_axis("préfixe").reset_index(name="avions"))
    c3.plotly_chart(px.bar(airlines, x="avions", y="préfixe", orientation="h",
                           title="Préfixes d'indicatif les plus observés (≈ compagnie)")
                    .update_yaxes(autorange="reversed"))
    c4.plotly_chart(px.histogram(view, x=view["altitude_m"].clip(-100, 14000), nbins=60,
                                 title="Distribution des altitudes (m)")
                    .update_layout(xaxis_title="altitude_m"))

# ----------------------------------------------------------------- alertes
with tabs[2]:
    a = view[view["alert"]]
    if not sources:
        st.info("Choisissez au moins une source de signalement dans la barre latérale.")
    elif a.empty:
        st.success("Aucun signalement pour ces filtres : c'est un résultat valide, pas une erreur.")
    else:
        counts = pd.Series({**{r: int(view[r].sum()) for r in RULES},
                            "Isolation Forest A": int(view["if_A_alert"].sum()),
                            "Isolation Forest B": int(view["if_B_alert"].sum())})
        st.plotly_chart(px.bar(counts.rename_axis("source").reset_index(name="positions"),
                               x="positions", y="source", orientation="h", height=320,
                               title="Signalements par règle / modèle (période choisie)"))
        cols = ["ts", "callsign", "icao24", "altitude_m", "velocity_mps", "vertical_rate_mps",
                "rules_triggered", "if_A_score", "if_A_reason", "if_B_score",
                "temperature_2m", "wind_speed_10m", "cloud_cover", "wind_speed_250hPa",
                "weather_model", "segment_id"]
        table = a[cols].sort_values("if_A_score", ascending=False)
        st.dataframe(rounded(table), hide_index=True, height=420)
        st.download_button("Télécharger les signalements (CSV)",
                           table.to_csv(index=False).encode("utf-8"),
                           file_name=f"signalements_{start}_{end}.csv")
    with st.expander("Définition des règles et des scores"):
        st.dataframe(pd.DataFrame([{"règle": r, **v, "champs": ", ".join(v["champs"])}
                                   for r, v in RULES.items()]), hide_index=True)
        st.json(THRESHOLDS)
        st.markdown(f"**Isolation Forest** : score = `-score_samples` (plus haut = plus atypique), "
                    f"positions en vol à partir de {CRUISE_MIN_ALTITUDE_M} m. Ce score n'est pas "
                    "une probabilité d'accident. `if_A_reason` donne les deux caractéristiques "
                    "les plus éloignées de la médiane d'entraînement.")

# ----------------------------------------------------------------- trajectoire
with tabs[3]:
    flagged = view[view["alert"]]
    if flagged.empty:
        st.info("Aucun segment signalé sur cette période.")
    else:
        segs = (flagged.groupby("segment_id")
                       .agg(callsign=("callsign", "first"), mois=("month", "first"),
                            n=("alert", "sum"), score=("if_A_score", "max"))
                       .sort_values(["score", "n"], ascending=False, na_position="last"))
        seg_id = st.selectbox(
            "Segment signalé", segs.index,
            help="Tri : score Isolation Forest A le plus élevé d'abord.",
            format_func=lambda s: f"{segs.loc[s, 'callsign']} · {segs.loc[s, 'mois']} · "
                                  f"{segs.loc[s, 'n']} signalement(s) · score max "
                                  f"{segs.loc[s, 'score']:.3f}")
        t = view[view["segment_id"] == seg_id].sort_values("ts")
        c1, c2 = st.columns([1, 1])
        center = {"lat": t["latitude"].mean(), "lon": t["longitude"].mean()}
        fig = px.line_map(t, lat="latitude", lon="longitude", center=center, zoom=7,
                          height=420, map_style="carto-positron")
        pts = px.scatter_map(t, lat="latitude", lon="longitude", color="statut",
                             color_discrete_map=COLORS, hover_data=["ts", "altitude_m"])
        for tr in pts.data:
            fig.add_trace(tr.update(marker={"size": 9}))
        fig.update_layout(margin={"l": 0, "r": 0, "t": 0, "b": 0})
        c1.plotly_chart(fig)
        long = t.melt(id_vars=["ts", "statut"], value_vars=["altitude_m", "velocity_mps"])
        prof = px.line(long, x="ts", y="value", facet_row="variable", height=420)
        prof.update_traces(line={"color": "#cfd8e3"}, showlegend=False)
        prof.add_traces(px.scatter(long, x="ts", y="value", color="statut", facet_row="variable",
                                   color_discrete_map=COLORS).data)
        prof.update_yaxes(matches=None, title="")
        prof.for_each_annotation(lambda an: an.update(text=an.text.split("=")[-1]))
        c2.plotly_chart(prof)
        st.markdown("**Positions signalées du segment et contexte météo**  \n"
                    "_Surface = cellule de 1° au sol ; 250 hPa ≈ 10,5 km. "
                    "Le vent de surface n'est pas le vent en croisière._")
        st.dataframe(t[t["alert"]][["ts", "altitude_m", "velocity_mps", "rules_triggered",
                                    "if_A_score", "if_A_reason", "wind_speed_10m",
                                    "wind_speed_250hPa", "temperature_250hPa",
                                    "weather_upper_match"]].pipe(rounded), hide_index=True)

# ----------------------------------------------------------------- qualite & meteo
with tabs[4]:
    cov = (view.groupby("month")
               .agg(surface=("weather_surface_match", "mean"),
                    hpa_250=("wind_speed_250hPa", lambda s: s.notna().mean()),
                    a_l_altitude=("weather_upper_match", "mean"))
               .reindex(expected).mul(100).rename_axis("mois").reset_index()
               .melt(id_vars="mois", var_name="météo", value_name="% des positions"))
    fig = px.line(cov, x="mois", y="% des positions", color="météo", markers=True,
                  title="Couverture météo par fenêtre (pas de ligne sur les mois absents)")
    st.plotly_chart(fig)
    st.caption("250 hPa : disponible à partir de 2021 (GFS historique). "
               "« a_l_altitude » : écart altitude / hauteur 250 hPa ≤ 1 000 m.")
    c1, c2 = st.columns(2)
    fields = ["altitude_m", "geo_altitude_m", "velocity_mps", "vertical_rate_mps",
              "heading_deg", "on_ground"] + WEATHER_FEATURES
    c1.markdown("**Valeurs manquantes (%)**")
    c1.dataframe((view[fields].isna().mean() * 100).round(1).rename("% manquant"))
    c2.markdown("**Règles de qualité et d'atypicité**")
    c2.dataframe(pd.DataFrame({"type": [RULES[r]["type"] for r in RULES],
                               "positions": [int(view[r].sum()) for r in RULES]},
                              index=list(RULES)))

# ----------------------------------------------------------------- modeles
with tabs[5]:
    ifr, ov, rf = metrics["isolation_forest"], metrics["overlap_test"], metrics["random_forest"]
    st.markdown("Question : **l'ajout de la météo améliore-t-il la détection ou la prédiction ?** "
                "Même cohorte pour A et B ; train 2021-2023, validation 2024, test 2025-2026. "
                "Résultats calculés sur toute la période, indépendamment des filtres.")
    st.subheader("1. Isolation Forest — A (cinématique) vs B (cinématique + météo)")
    st.dataframe(pd.DataFrame([{
        "modèle": n, "nb caractéristiques": len(r["features"]),
        "taux test": f"{r['flag_rate']['test']:.2%}",
        "taux mensuel test": f"{r['test_monthly_flag_rate_mean']:.2%} ± "
                             f"{r['test_monthly_flag_rate_std']:.2%}",
        "détection synthétique": f"{r['synthetic_detection_mean']:.0%}"}
        for n, r in ifr.items()]), hide_index=True)
    synth = pd.DataFrame({n: r["synthetic_detection"] for n, r in ifr.items()})
    synth = synth.rename_axis("cas").reset_index().melt(id_vars="cas", var_name="modèle",
                                                        value_name="détection")
    st.plotly_chart(px.bar(synth, x="détection", y="cas", color="modèle", barmode="group",
                           orientation="h", height=330,
                           title="Cas synthétiques (test, isolés des résultats réels)")
                    .update_xaxes(tickformat=".0%"))
    st.caption(f"Recouvrement des signalements réels sur le test : Jaccard = {ov['jaccard']:.2f} "
               f"(les deux {ov['both']}, seulement A {ov['only_A']}, seulement B {ov['only_B']}).")

    st.subheader("2. Random Forest — position suivante (≈ 60 s)")
    c1, c2 = st.columns(2)
    for col, (target, res) in zip((c1, c2), rf["targets"].items()):
        rows = pd.DataFrame([{"modèle": k, **v} for k, v in res.items()
                             if k != "importances_rf_B"])
        col.plotly_chart(px.bar(rows, x="modèle", y="MAE", text_auto=".2f",
                                title=f"MAE — {target} (plus bas = mieux)"))
        imp = pd.Series(res["importances_rf_B"]).head(10).rename_axis("variable") \
            .reset_index(name="importance")
        imp["groupe"] = np.where(imp["variable"].isin(WEATHER_FEATURES), "météo", "cinématique")
        col.plotly_chart(px.bar(imp, x="importance", y="variable", color="groupe",
                                orientation="h", height=330,
                                title="Importance des variables (RF B, avec météo)")
                         .update_yaxes(autorange="reversed"))

    alt = rf["targets"]["altitude_next_delta_m"]
    st.success(
        f"**Conclusion.** Isolation Forest A détecte {ifr['A']['synthetic_detection_mean']:.0%} "
        f"des cas synthétiques contre {ifr['B']['synthetic_detection_mean']:.0%} pour B : les "
        f"variables météo diluent la détection. Pour la prédiction, la MAE d'altitude passe de "
        f"{alt['rf_A']['MAE']:.1f} m (sans météo) à {alt['rf_B']['MAE']:.1f} m (avec météo). "
        "À cette résolution (cellule 1°, heure, 1 h par mois), la météo n'apporte pas de gain "
        "mesurable. **Modèle retenu pour les alertes : Isolation Forest A + règles.**")
    with st.expander("Cohortes"):
        st.json(metrics["cohort"])
