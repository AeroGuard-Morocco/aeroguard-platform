"""AeroGuard Morocco - M3 : entrainement et comparaison des modeles.

Question : l'ajout de la meteo ameliore-t-il la detection / la prediction ?

  1. Isolation Forest A (cinematique seule)  vs  B (cinematique + meteo),
     phase en route (altitude >= 7 000 m)
  2. Random Forest : prediction de l'altitude et de la vitesse a la position
     suivante (~60 s), sans meteo (A) vs avec meteo (B), face a des baselines.

Meme cohorte pour A et B, decoupage temporel :
  train = 2021-2023, validation = 2024, test = 2025-2026.

Usage :  python ml/train.py
Sorties :
  data/gold/positions_scored.parquet     positions + regles + scores (pour le dashboard)
  ml/models/*.joblib, model_card.json     modeles et empreintes (non versionnes)
  reports/ml_metrics.json, ml_report.md   rapport d'experience
"""
import hashlib
import json
import platform
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
import sklearn
from sklearn.ensemble import IsolationForest, RandomForestRegressor
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ml.features import (  # noqa: E402
    CRUISE_MIN_ALTITUDE_M,
    KINEMATIC_FEATURES as KIN,
    RULES,
    RULES_VERSION,
    ROOT,
    SCORED_PATH,
    SIGNED_KINEMATIC_FEATURES as SIGNED_KIN,
    THRESHOLDS,
    WEATHER_FEATURES as WX,
    build_dataset,
    explain,
)

SEED = 42
ALERT_QUANTILE = 0.99          # seuil = 99e centile des scores de VALIDATION
MODEL_VERSION = "isoforest-v1"
MODEL_DIR = ROOT / "ml" / "models"
REPORT_DIR = ROOT / "reports"
SPLITS = ("train", "validation", "test")
FEATURE_SETS = {"A": KIN, "B": KIN + WX}                    # Isolation Forest
RF_FEATURE_SETS = {"A": SIGNED_KIN, "B": SIGNED_KIN + WX}   # Random Forest


def split_of(ts):
    year = ts.dt.year
    return np.select([year <= 2023, year == 2024], ["train", "validation"], "test")


def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def reg_metrics(y, p):
    return {"MAE": float(mean_absolute_error(y, p)),
            "RMSE": float(mean_squared_error(y, p) ** 0.5),
            "R2": float(r2_score(y, p))}


def synthetic_anomalies(test, n=100):
    """Cas de TEST injectes (jamais melanges aux resultats reels)."""
    rng = np.random.default_rng(SEED)
    cruise = test[test["altitude_m"] > 9000]
    a = cruise.sample(n, random_state=SEED).copy()
    a["abs_vertical_rate_mps"] = 15.0
    a["abs_climb_rate_obs_mps"] = 15.0
    a["cas"] = "montée/descente de 15 m/s en croisière"
    b = cruise.sample(n, random_state=SEED + 1).copy()
    new_speed = b["velocity_mps"] * 0.7
    b["abs_accel_mps2"] = (b["velocity_mps"] - new_speed) / 60
    b["velocity_mps"] = new_speed
    b["cas"] = "chute de vitesse de 30 % en 60 s"
    c = cruise.sample(n, random_state=SEED + 2).copy()
    c["abs_turn_rate_dps"] = 2.0
    c["cas"] = "virage de 2°/s en croisière"
    d = cruise.sample(n, random_state=SEED + 3).copy()
    d["abs_turn_rate_dps"] = 4.0
    d["cas"] = "virage de 4°/s en croisière"
    return pd.concat([a, b, c, d])


def md_table(rows, headers):
    out = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    out += ["| " + " | ".join(str(v) for v in r) + " |" for r in rows]
    return "\n".join(out)


def main():
    t0 = time.time()
    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    SCORED_PATH.parent.mkdir(parents=True, exist_ok=True)

    print("1/5 Lecture, segments, caracteristiques et regles ...")
    df = build_dataset()
    df["split"] = split_of(df["ts"])
    seg = df.groupby("segment_id", sort=False)
    df["horizon_s"] = -seg["event_ts"].diff(-1)
    df["altitude_next_delta_m"] = seg["altitude_m"].shift(-1) - df["altitude_m"]
    df["speed_next_delta_mps"] = seg["velocity_mps"].shift(-1) - df["velocity_mps"]

    airborne = df["on_ground"] == 0
    has_kin = df[KIN].notna().all(axis=1)
    has_wx = df[WX].notna().all(axis=1)
    cruise = df["altitude_m"] >= CRUISE_MIN_ALTITUDE_M
    cohort = df[airborne & has_kin & has_wx]           # cohorte Random Forest
    if_cohort = cohort[cruise.loc[cohort.index]]       # cohorte Isolation Forest
    tr, va, te = (if_cohort[if_cohort["split"] == s] for s in SPLITS)
    funnel = {
        "positions": len(df),
        "en_vol": int(airborne.sum()),
        "en_vol_cinematique_complete": int((airborne & has_kin).sum()),
        "cohorte_meteo_complete (Random Forest)": len(cohort),
        f"phase en route >= {CRUISE_MIN_ALTITUDE_M} m (Isolation Forest)": len(if_cohort),
    }
    cohort_info = {
        "funnel": funnel,
        "par_split": {s: int((if_cohort["split"] == s).sum()) for s in SPLITS},
        "par_split_rf": {s: int((cohort["split"] == s).sum()) for s in SPLITS},
        "periode": {s: [cohort.loc[cohort["split"] == s, "month"].min(),
                        cohort.loc[cohort["split"] == s, "month"].max()] for s in SPLITS},
    }
    print("   ", funnel)

    # ------------------------------------------------------------------ IF
    print("2/5 Isolation Forest A (cinematique) et B (cinematique + meteo) ...")
    synth = synthetic_anomalies(te)
    iforest, if_results, flags_test = {}, {}, {}
    for name, feats in FEATURE_SETS.items():
        m = IsolationForest(n_estimators=200, max_samples=2048, random_state=SEED,
                            n_jobs=-1).fit(tr[feats])
        threshold = float(np.quantile(-m.score_samples(va[feats]), ALERT_QUANTILE))
        rates = {}
        for s, d in zip(SPLITS, (tr, va, te)):
            rates[s] = float((-m.score_samples(d[feats]) > threshold).mean())
        flags_test[name] = pd.Series(-m.score_samples(te[feats]) > threshold, index=te.index)
        monthly = flags_test[name].groupby(te["month"]).mean()
        synth_flag = pd.Series(-m.score_samples(synth[feats]) > threshold, index=synth.index)
        detection = synth_flag.groupby(synth["cas"]).mean()
        iforest[name] = (m, threshold, feats)
        if_results[name] = {
            "features": feats,
            "threshold": threshold,
            "flag_rate": rates,
            "test_monthly_flag_rate_mean": float(monthly.mean()),
            "test_monthly_flag_rate_std": float(monthly.std()),
            "synthetic_detection": {k: float(v) for k, v in detection.items()},
            "synthetic_detection_mean": float(synth_flag.mean()),
        }
        print(f"    {name}: seuil={threshold:.4f} taux test={rates['test']:.2%} "
              f"detection synthetique={synth_flag.mean():.0%}")
    a, b = flags_test["A"], flags_test["B"]
    overlap = {
        "jaccard": float((a & b).sum() / max((a | b).sum(), 1)),
        "both": int((a & b).sum()), "only_A": int((a & ~b).sum()), "only_B": int((b & ~a).sum()),
    }
    only_b = te[b & ~a]
    overlap["only_B_weather_median"] = {c: float(only_b[c].median()) for c in WX} if len(only_b) else {}
    overlap["test_weather_median"] = {c: float(te[c].median()) for c in WX}

    # ------------------------------------------------------------------ RF
    print("3/5 Random Forest : altitude et vitesse a la position suivante ...")
    rf_cohort = cohort[cohort["horizon_s"].between(45, 75)
                       & cohort["altitude_next_delta_m"].notna()
                       & cohort["speed_next_delta_mps"].notna()]
    glitch = (rf_cohort["altitude_next_delta_m"] / rf_cohort["horizon_s"]).abs() \
        > THRESHOLDS["max_abs_climb_obs_mps"]
    rf_cohort = rf_cohort[~glitch]
    rf_tr, rf_te = rf_cohort[rf_cohort["split"] == "train"], rf_cohort[rf_cohort["split"] == "test"]
    rf_results = {"rows_train": len(rf_tr), "rows_test": len(rf_te),
                  "excluded_altitude_glitches": int(glitch.sum()), "targets": {}}
    targets = {"altitude_next_delta_m": "altitude", "speed_next_delta_mps": "vitesse"}
    for target, label in targets.items():
        y = rf_te[target]
        res = {"baseline_persistance": reg_metrics(y, np.zeros(len(y)))}
        if target == "altitude_next_delta_m":
            res["baseline_physique_vz_x_dt"] = reg_metrics(
                y, rf_te["vertical_rate_mps"] * rf_te["horizon_s"])
        for name, feats in RF_FEATURE_SETS.items():
            cols = feats + ["horizon_s"]
            m = RandomForestRegressor(n_estimators=100, min_samples_leaf=5,
                                      n_jobs=-1, random_state=SEED).fit(rf_tr[cols], rf_tr[target])
            res[f"rf_{name}"] = reg_metrics(y, m.predict(rf_te[cols]))
            if name == "B":
                imp = pd.Series(m.feature_importances_, index=cols).sort_values(ascending=False)
                res["importances_rf_B"] = {k: float(v) for k, v in imp.items()}
            joblib.dump(m, MODEL_DIR / f"rf_{label}_{name}.joblib", compress=3)
        rf_results["targets"][target] = res
        print(f"    {label}: MAE A={res['rf_A']['MAE']:.2f}  B={res['rf_B']['MAE']:.2f}  "
              f"persistance={res['baseline_persistance']['MAE']:.2f}")

    # ------------------------------------------------------------------ scoring
    print("4/5 Scores sur toutes les positions et sauvegarde des modeles ...")
    card = {"version": MODEL_VERSION, "rules_version": RULES_VERSION,
            "created_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "recommended_for_alerts": "A",
            "train_period": cohort_info["periode"]["train"],
            "threshold_rule": f"quantile {ALERT_QUANTILE} des scores de validation",
            "score": "-score_samples ; plus haut = plus atypique ; ce n'est pas une probabilite",
            "scope": f"positions en vol, altitude_m >= {CRUISE_MIN_ALTITUDE_M}",
            "missing_values": "position non scoree si une caracteristique manque (pas d'imputation)",
            "hyperparameters": {"n_estimators": 200, "max_samples": 2048, "random_state": SEED},
            "preprocessing": "aucun (Isolation Forest est insensible a l'echelle)",
            "environment": {"python": platform.python_version(), "scikit-learn": sklearn.__version__,
                            "numpy": np.__version__, "pandas": pd.__version__,
                            "note": "charger le .joblib avec la meme version de scikit-learn"},
            "models": {}}
    for name, (m, threshold, feats) in iforest.items():
        center = tr[feats].median()
        scale = (tr[feats].quantile(0.75) - tr[feats].quantile(0.25)).replace(0, np.nan)
        scale = scale.fillna(tr[feats].std())
        ok = airborne & cruise & df[feats].notna().all(axis=1)
        score_col, alert_col, reason_col = f"if_{name}_score", f"if_{name}_alert", f"if_{name}_reason"
        df[score_col] = np.nan
        df.loc[ok, score_col] = -m.score_samples(df.loc[ok, feats])
        df[alert_col] = df[score_col] > threshold
        df[reason_col] = None
        flagged = df[alert_col]
        df.loc[flagged, reason_col] = explain(df.loc[flagged, feats], center, scale)
        path = MODEL_DIR / f"isoforest_{name}.joblib"
        joblib.dump(m, path)
        card["models"][name] = {"file": f"ml/models/{path.name}", "sha256": sha256(path),
                                "features": feats, "threshold": threshold}
    df["model_version"] = MODEL_VERSION
    (MODEL_DIR / "model_card.json").write_text(json.dumps(card, indent=2), encoding="utf-8")
    df.to_parquet(SCORED_PATH, index=False)

    # ------------------------------------------------------------------ report
    print("5/5 Rapport d'experience ...")
    metrics = {"generated_utc": card["created_utc"], "cohort": cohort_info,
               "isolation_forest": if_results, "overlap_test": overlap,
               "random_forest": rf_results,
               "rules_counts": {r: int(df[r].sum()) for r in RULES},
               "model_card": card}
    (REPORT_DIR / "ml_metrics.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    (REPORT_DIR / "ml_report.md").write_text(render_report(metrics), encoding="utf-8")
    print(f"Termine en {time.time() - t0:.0f} s -> {SCORED_PATH.relative_to(ROOT)}, "
          f"reports/ml_report.md")


def render_report(m):
    pct = lambda v: f"{v:.2%}"  # noqa: E731
    c, ifr, ov, rf = m["cohort"], m["isolation_forest"], m["overlap_test"], m["random_forest"]
    lines = [
        "# Rapport d'expérience ML — AeroGuard Morocco (M3)",
        "",
        f"Généré automatiquement par `python ml/train.py` le {m['generated_utc']} (UTC).",
        "",
        "## 1. Cohortes (identiques pour les modèles A et B d'une même expérience)",
        "",
        md_table([[k, v] for k, v in c["funnel"].items()], ["Étape", "Positions"]),
        "",
        md_table([[s, f"{c['periode'][s][0]} -> {c['periode'][s][1]}", c["par_split"][s],
                   c["par_split_rf"][s]] for s in SPLITS],
                 ["Split", "Mois", "Isolation Forest", "Random Forest"]),
        "",
        "Les variables à 250 hPa n'existent qu'à partir de 2021 : les cohortes commencent donc "
        "en 2021. Isolation Forest : phase en route uniquement (altitude ≥ 7 000 m).",
        "",
        "## 2. Isolation Forest : A (cinématique) vs B (cinématique + météo)",
        "",
        f"Seuil = 99e centile des scores de validation (2024). Sans étiquettes réelles, on compare "
        f"le taux de signalement, sa stabilité mensuelle et la détection de cas synthétiques.",
        "",
        md_table([[n, pct(r["flag_rate"]["train"]), pct(r["flag_rate"]["validation"]),
                   pct(r["flag_rate"]["test"]),
                   f"{r['test_monthly_flag_rate_mean']:.2%} ± {r['test_monthly_flag_rate_std']:.2%}",
                   pct(r["synthetic_detection_mean"])] for n, r in ifr.items()],
                 ["Modèle", "Taux train", "Taux validation", "Taux test",
                  "Taux mensuel test (moy ± écart-type)", "Détection synthétique"]),
        "",
        md_table([[cas, pct(ifr["A"]["synthetic_detection"][cas]),
                   pct(ifr["B"]["synthetic_detection"][cas])]
                  for cas in ifr["A"]["synthetic_detection"]],
                 ["Cas synthétique (test, 100 chacun)", "A", "B"]),
        "",
        f"Recouvrement des signalements sur le test : Jaccard = {ov['jaccard']:.2f} "
        f"(les deux : {ov['both']}, seulement A : {ov['only_A']}, seulement B : {ov['only_B']}).",
        "",
    ]
    if ov.get("only_B_weather_median"):
        lines += ["Météo médiane des positions signalées **seulement par B** vs ensemble du test :",
                  "",
                  md_table([[k, f"{v:.1f}", f"{ov['test_weather_median'][k]:.1f}"]
                            for k, v in ov["only_B_weather_median"].items()],
                           ["Variable", "Seulement B", "Tout le test"]),
                  ""]
    lines += [
        "## 3. Random Forest : position suivante (≈ 60 s)",
        "",
        f"Entraînement {rf['rows_train']} lignes, test {rf['rows_test']} lignes ; "
        f"{rf['excluded_altitude_glitches']} sauts d'altitude improbables exclus de la cible. "
        "Pas de réglage d'hyperparamètres (valeurs fixes).",
        "",
    ]
    for target, res in rf["targets"].items():
        rows = [[k, f"{v['MAE']:.3f}", f"{v['RMSE']:.3f}", f"{v['R2']:.3f}"]
                for k, v in res.items() if k != "importances_rf_B"]
        lines += [f"**Cible : {target}**", "", md_table(rows, ["Modèle", "MAE", "RMSE", "R²"]), ""]
        top = list(res["importances_rf_B"].items())[:8]
        lines += ["Importances (RF B) : " + ", ".join(f"{k} {v:.3f}" for k, v in top), ""]
    alt = rf["targets"]["altitude_next_delta_m"]
    gain = (alt["rf_A"]["MAE"] - alt["rf_B"]["MAE"]) / alt["rf_A"]["MAE"]
    lines += [
        "## 4. Lecture",
        "",
        f"- Ajouter la météo change la MAE d'altitude de {gain:+.1%} (positif = amélioration).",
        f"- Isolation Forest : A signale {pct(ifr['A']['flag_rate']['test'])} du test, "
        f"B {pct(ifr['B']['flag_rate']['test'])} ; détection synthétique A "
        f"{pct(ifr['A']['synthetic_detection_mean'])} vs B {pct(ifr['B']['synthetic_detection_mean'])}.",
        "- Les résultats mesurent une association sur des fenêtres d'une heure par mois ; "
        "ils ne démontrent ni causalité météorologique ni prédiction d'accident.",
        "",
    ]
    return "\n".join(lines)


if __name__ == "__main__":
    main()
