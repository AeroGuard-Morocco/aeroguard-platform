"""Independent, chronological held-out evaluation of Iceberg Gold ML models.

Re-reads the Gold Parquet export using the same deterministic sample and split.
Scores are experimental; no incident labels are available. We therefore do
NOT report anomaly 'accuracy', 'recall' or casualty risk probabilities.

python -m ml.evaluate_iceberg
"""
from __future__ import annotations

import argparse
import json
import hashlib
from datetime import datetime, timezone
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score

from ml.features import KINEMATIC_FEATURES, SIGNED_KINEMATIC_FEATURES, WEATHER_FEATURES
from ml.train_iceberg import ROOT, chronological_split, keep_complete, load_gold


def metrics(y, predicted) -> dict:
    actual = np.asarray(y, dtype=float)
    guess = np.asarray(predicted, dtype=float)
    return {
        "mae": float(mean_absolute_error(actual, guess)),
        "rmse": float(np.sqrt(mean_squared_error(actual, guess))),
        "r2": float(r2_score(actual, guess)) if len(actual) >= 2 else None,
    }


def evaluate(input_path: Path, model_dir: Path, max_rows: int) -> dict:
    manifest_path = model_dir / "model_bundle.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    df, total = load_gold(input_path, max_rows)
    shared = list(dict.fromkeys(KINEMATIC_FEATURES + SIGNED_KINEMATIC_FEATURES + WEATHER_FEATURES))
    cohort = keep_complete(df[(df["on_ground"] == False) & (df["altitude_m"] >= 7000) &
                              (df["weather_upper_match"] == True)], shared)
    _, _, test = chronological_split(cohort)
    if test.empty:
        raise ValueError("Cohorte test vide")
    loaded = {}
    for name, info in manifest.get("models", {}).items():
        p = model_dir / Path(info["file"]).name
        actual_hash = hashlib.sha256(p.read_bytes()).hexdigest()
        if actual_hash != info["sha256"]:
            raise ValueError(f"Modele {name}: SHA256 incompatible")
        loaded[name] = joblib.load(p)
    output = {
        "model_version": manifest.get("model_version"),
        "evaluated_at_utc": datetime.now(timezone.utc).isoformat(),
        "missing_sample": df.isna().sum().to_dict(),
        "horizon_s": 60,
        "gold_rows": total, "common_test_rows": len(test),
        "test_dates": sorted(map(str, test["event_date"].unique())),
        "anomaly": {}, "regression": {},
        "caution": "Scores non supervises sans labels reels d'incident; ce ne sont pas des probabilites de danger.",
    }
    anomaly_predictions = {}
    for letter in ("A", "B"):
        key = f"isoforest_{letter}"
        info = manifest["models"][key]
        scores = -loaded[key].score_samples(test[info["features"]])
        flags = scores > info["threshold"]
        anomaly_predictions[letter] = flags
        output["anomaly"][letter] = {
            "n": int(len(flags)), "flag_count": int(flags.sum()),
            "flag_rate": float(flags.mean()),
            "score_p50": float(np.quantile(scores, .50)),
            "score_p95": float(np.quantile(scores, .95)),
            "threshold_validation": float(info["threshold"]),
        }
    output["anomaly"]["agreement_ab"] = float(
        np.mean(anomaly_predictions["A"] == anomaly_predictions["B"]))
    for target_type, target in {"altitude": "altitude_next_delta_m",
                                "velocity": "speed_next_delta_mps"}.items():
        output["regression"][target_type] = {}
        for letter in ("A", "B"):
            model_key = f"rf_{target_type}_{letter}"
            if model_key not in loaded:
                output["regression"][target_type][letter] = {"status": "not_trained"}
                continue
            info = manifest["models"][model_key]
            valid = keep_complete(test[test["horizon_s"].eq(60)], info["features"] + [target])
            if len(valid) < 2:
                output["regression"][target_type][letter] = {"status": "insufficient_test_rows"}
                continue
            pred = loaded[model_key].predict(valid[info["features"]])
            reference = np.zeros(len(valid), dtype=float)
            observed = valid[target].to_numpy(dtype=float)
            model_metrics = metrics(observed, pred)
            reference_metrics = metrics(observed, reference)
            baseline_rmse = reference_metrics["rmse"]
            output["regression"][target_type][letter] = {
                "status": "evaluated", "n": len(valid),
                "prediction_delta": model_metrics,
                "persistence_delta": reference_metrics,
                "rmse_gain_vs_persistence_pct": 100*(baseline_rmse-model_metrics["rmse"])/baseline_rmse
                    if baseline_rmse > 1e-9 else None,
                "top_features": sorted(
                    zip(info["features"], map(float, loaded[model_key].feature_importances_)),
                    key=lambda x: x[1], reverse=True)[:8],
            }
    return output


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", type=Path, default=ROOT / "data/gold_exports/ml_features")
    p.add_argument("--models", type=Path, default=ROOT / "ml/models")
    p.add_argument("--output", type=Path, default=ROOT / "reports/ml_holdout_evaluation.json")
    p.add_argument("--max-rows", type=int, default=250000)
    args = p.parse_args()
    result = evaluate(args.input, args.models, args.max_rows)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
    if args.models.resolve() == (ROOT / "ml/models").resolve():
        final = ROOT / "reports/ml_evaluation_final"
        final.with_suffix(".json").write_bytes(args.output.read_bytes())
        lines = ["# Évaluation à 60 s", "", result["model_version"], "",
                 f"{result['gold_rows']} lignes Gold, {result['common_test_rows']} observations dans la cohorte test commune.",
                 "Les erreurs portent sur les variations à 60 s. La persistance prédit une variation nulle.",
                 "", "| Variation | Variante | Effectif | MAE | RMSE | R² | RMSE persistance | Gain RMSE |",
                 "|---|---|---:|---:|---:|---:|---:|---:|"]
        for target, variants in result["regression"].items():
            unit = "m" if target == "altitude" else "m/s"
            for letter, details in variants.items():
                if details["status"] != "evaluated":
                    lines.append(f"| {target} | {letter} | {details['status']} |")
                    continue
                metric = details["prediction_delta"]
                baseline = details["persistence_delta"]["rmse"]
                gain = details["rmse_gain_vs_persistence_pct"]
                gain_text = f"{gain:.2f} %" if gain is not None else "indéfini"
                lines.append(f"| {target} ({unit}) | {letter} | {details['n']} | {metric['mae']:.3f} | "
                             f"{metric['rmse']:.3f} | {metric['r2']:.3f} | {baseline:.3f} | {gain_text} |")
        lines.extend(["", "## Isolation Forest", "", result["caution"], ""])
        for variant in ("A", "B"):
            stat = result["anomaly"][variant]
            lines.append(f"- {variant} signale {stat['flag_count']} observations sur {stat['n']} ({stat['flag_rate']:.2%}).")
        lines.extend(["", "## Valeurs absentes dans l’échantillon Gold", ""])
        lines.extend(f"- {key} — {count}" for key, count in result["missing_sample"].items() if count)
        final.with_suffix(".md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("EVALUATION_HOLDOUT_OK:", args.output)
    for typ, v in result["regression"].items():
        for variant, details in v.items():
            print(f"{typ} model {variant}:", details.get("prediction_delta", details.get("status")))

if __name__ == "__main__":
    main()
