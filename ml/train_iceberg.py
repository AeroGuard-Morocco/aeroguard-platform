"""Train on Iceberg Gold's exported features (not the old Python-enriched JSONL).

Model A: aviation only. Model B: aviation+weather. Same training/testing rows.
Isolation Forest scores are NOT accident probabilities. RandomForest predicts
altitude/speed deltas at 60 seconds; never use target columns as
features. Date-based splits prevent neighboring samples leaking to test.

Run after: python -m lakehouse.medallion --step all
           python -m ml.train_iceberg
"""
from __future__ import annotations

import argparse
import hashlib
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest, RandomForestRegressor
from sklearn.metrics import mean_absolute_error, mean_squared_error

from ml.features import KINEMATIC_FEATURES, SIGNED_KINEMATIC_FEATURES, WEATHER_FEATURES

ROOT = Path(__file__).resolve().parents[1]
OUTPUT_MODELS = ROOT / "ml/models"
OUTPUT_REPORT = ROOT / "reports/iceberg_ml_metrics.json"


def load_gold(path: Path, max_rows: int, seed=42):
    """Stratified approximate uniform sampling of parquet row groups for local ML.

    Full Iceberg Gold remains stored in Spark; this bounds memory for sklearn.
    """
    import pyarrow.dataset as ds

    source = ds.dataset(str(path), format="parquet")
    total = source.count_rows()
    if not total:
        raise ValueError("Gold ML vide. Chargez les archives et verifiez Silver.")
    fraction = min(1.0, max_rows / total)
    rng = np.random.default_rng(seed)
    pieces = []
    cols = set(source.schema.names)
    expected = {"event_ts", "on_ground", "weather_upper_match", "altitude_m", "horizon_s", "altitude_next_delta_m", "speed_next_delta_mps"}
    expected |= set(KINEMATIC_FEATURES + SIGNED_KINEMATIC_FEATURES + WEATHER_FEATURES)
    if not expected <= cols:
        raise ValueError(f"Colonnes manquantes en Gold: {sorted(expected-cols)}")
    for batch in source.scanner(columns=sorted(expected), batch_size=5000).to_batches():
        n = batch.num_rows
        take = rng.random(n) < fraction
        if take.any():
            pieces.append(batch.to_pandas().loc[take])
    if not pieces:
        raise ValueError("Aucune ligne apres echantillonnage")
    df = pd.concat(pieces, ignore_index=True)
    if len(df) > max_rows:
        df = df.sample(n=max_rows, random_state=seed).copy()
    df["event_date"] = pd.to_datetime(df["event_ts"], unit="s", utc=True).dt.date
    return df, total


def chronological_split(data: pd.DataFrame):
    days = sorted(data["event_date"].dropna().unique())
    if len(days) < 3:
        raise ValueError("Il faut >=3 journees historiques avec une meteo compatible pour train/validation/test.")
    train_end = max(1, int(len(days) * .6))
    val_end = min(len(days) - 1, max(train_end + 1, int(len(days) * .8)))
    train, val, test = days[:train_end], days[train_end:val_end], days[val_end:]
    parts = [data[data["event_date"].isin(d)].copy() for d in (train, val, test)]
    for part in parts:
        if "horizon_s" in part:
            crosses_midnight = part.event_ts.mod(86400) + part.horizon_s >= 86400
            part.loc[crosses_midnight, "horizon_s"] = np.nan
    return parts


def metrics(y, pred):
    return {"mae": float(mean_absolute_error(y, pred)),
            "rmse": float(np.sqrt(mean_squared_error(y, pred)))}


def keep_complete(df, columns):
    mask = df[columns].notna().all(axis=1)
    mask &= np.isfinite(df[columns].to_numpy(dtype=float)).all(axis=1)
    return df.loc[mask].copy()


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", type=Path, default=ROOT / "data/gold_exports/ml_features")
    p.add_argument("--models", type=Path, default=OUTPUT_MODELS)
    p.add_argument("--report", type=Path, default=OUTPUT_REPORT)
    p.add_argument("--max-rows", type=int, default=250000)
    p.add_argument("--min-train", type=int, default=100)
    a = p.parse_args(argv)
    df, total = load_gold(a.input, a.max_rows)
    # Common cohort: same rows for A and B (a credible meteorology comparison).
    shared = list(dict.fromkeys(KINEMATIC_FEATURES + SIGNED_KINEMATIC_FEATURES + WEATHER_FEATURES))
    data = keep_complete(df[(df["on_ground"] == False) & (df["altitude_m"] >= 7000) &
                            (df["weather_upper_match"] == True)], shared)
    tr, va, te = chronological_split(data)
    if len(tr) < a.min_train or len(va) < 10 or len(te) < 10:
        raise ValueError(f"Cohorte insuffisante: train={len(tr)}, val={len(va)}, test={len(te)}. "
                         "Telechargez plus de journees avec meteo en altitude.")
    a.models.mkdir(parents=True, exist_ok=True)
    a.report.parent.mkdir(parents=True, exist_ok=True)
    version = datetime.now(timezone.utc).strftime("iceberg-ml-%Y%m%dT%H%M%SZ")
    import sklearn
    bundle = {"sklearn_version": sklearn.__version__, "horizon_s": 60, "model_version": version, "created_at": datetime.now(timezone.utc).isoformat(),
              "model_type": "experimental_anomaly_and_next_position",
              "note": "scores non probabilities; data available only on sample days",
              "models": {}, "weather_features": WEATHER_FEATURES}
    report = {"model_version": version, "rows_in_gold": total, "sample_rows": len(df),
              "common_cohort": {"train": len(tr), "validation": len(va), "test": len(te)},
              "splits_days": {"train": sorted(map(str, tr["event_date"].unique())),
                              "validation": sorted(map(str, va["event_date"].unique())),
                              "test": sorted(map(str, te["event_date"].unique()))},
              "isolation_forest": {}, "regression": {}}
    for model_name, features in {"A": KINEMATIC_FEATURES,
                                 "B": KINEMATIC_FEATURES + WEATHER_FEATURES}.items():
        model = IsolationForest(n_estimators=150, contamination="auto", random_state=42, n_jobs=-1)
        model.fit(tr[features])
        threshold = float(np.quantile(-model.score_samples(va[features]), .99))
        score = -model.score_samples(te[features])
        filename = f"isoforest_{model_name}.joblib"
        joblib.dump(model, a.models / filename, compress=3)
        bundle["models"][f"isoforest_{model_name}"] = {"file": filename, "features": features,
            "threshold": threshold, "sha256": hashlib.sha256((a.models/filename).read_bytes()).hexdigest()}
        report["isolation_forest"][model_name] = {
            "test_flag_rate": float(np.mean(score > threshold)), "threshold": threshold,
            "score_median": float(np.median(score)),
        }
    # Regression only on rows with a real next observation within 60s.
    targets = {"altitude": "altitude_next_delta_m", "velocity": "speed_next_delta_mps"}
    for task, target in targets.items():
        report["regression"][task] = {}
        for name, feature_set in {"A": SIGNED_KINEMATIC_FEATURES,
                                  "B": SIGNED_KINEMATIC_FEATURES + WEATHER_FEATURES}.items():
            features = feature_set + ["horizon_s"]
            groups = [keep_complete(d[d["horizon_s"].eq(60)], features + [target])
                      for d in (tr, va, te)]
            train, valid, test = groups
            if len(train) < a.min_train or len(test) < 10:
                report["regression"][task][name] = {"status": "insufficient_rows"}
                continue
            model = RandomForestRegressor(n_estimators=90, min_samples_leaf=3,
                                          random_state=42, n_jobs=-1)
            model.fit(train[features], train[target])
            baseline = np.zeros(len(test))
            pred = model.predict(test[features])
            filename = f"rf_{task}_{name}.joblib"
            joblib.dump(model, a.models / filename, compress=3)
            bundle["models"][f"rf_{task}_{name}"] = {
                "file": filename, "features": features,
                "sha256": hashlib.sha256((a.models/filename).read_bytes()).hexdigest(),
            }
            report["regression"][task][name] = {
                "rows_train": len(train), "rows_validation": len(valid), "rows_test": len(test),
                "validation_delta": metrics(valid[target], model.predict(valid[features])) if len(valid) else None,
                "metrics_delta": metrics(test[target], pred),
                "baseline_persistence_delta": metrics(test[target], baseline),
            }
    (a.models / "model_bundle.json").write_text(json.dumps(bundle, indent=2), encoding="utf-8")
    a.report.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print("Modeles dans", a.models)
    print("Rapport", a.report)
    print("Important : seuil non supervise, anomalies non validees comme incidents.")


if __name__ == "__main__":
    main()
