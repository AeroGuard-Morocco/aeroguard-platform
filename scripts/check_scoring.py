"""Verify streaming inference against held-out Gold rows, without publishing events."""
import argparse
import json
import math
from pathlib import Path

import pyarrow.dataset as ds

from streaming.scoring_core import ModelBundle, score_flight


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--models", type=Path, default=Path("ml/models"))
    parser.add_argument("--evaluation", type=Path, default=Path("reports/ml_evaluation_final.json"))
    parser.add_argument("--output", type=Path, default=Path("reports/scoring_check.json"))
    args = parser.parse_args(argv)
    bundle = ModelBundle(args.models)
    if not bundle.config:
        parser.error(f"Manifeste de modèles absent dans {args.models}")
    report = json.loads(args.evaluation.read_text())
    if bundle.config["model_version"] != report["model_version"]:
        raise ValueError("Version de modèle incohérente")
    test_dates = set(report["test_dates"])
    previous = {}
    checked = {}
    gold = ds.dataset("data/gold_exports/ml_features", format="parquet")
    rows = gold.to_table().sort_by([("event_ts", "ascending")])
    for batch in rows.to_batches(max_chunksize=1024):
        for row in batch.to_pylist():
            if str(row["event_date"]) not in test_dates:
                continue
            key = row["icao24"]
            prior = previous.get(key)
            previous[key] = row
            variant = "B" if row["weather_upper_match"] else "A"
            if not prior or variant in checked or row["horizon_s"] != 60 or row["dt_prev_s"] is None:
                continue
            inputs = {k: row[k] for k in ("event_ts", "altitude_m", "velocity_mps", "heading_deg",
                      "vertical_rate_mps", "on_ground", "weather_upper_match", *bundle.config["weather_features"])}
            output = score_flight(inputs, prior, bundle)
            if output.get("model_variant") != variant:
                continue
            for field in ("climb_rate_obs_mps", "turn_rate_dps", "accel_mps2"):
                if not math.isclose(output[field], row[field], abs_tol=1e-8):
                    raise ValueError(field)
            fields = ("predicted_altitude_m", "predicted_velocity_mps", "anomaly_score")
            if all(output.get(k) is not None and math.isfinite(output[k]) for k in fields):
                checked[variant] = {k: output[k] for k in fields}
            if len(checked) == 2:
                evidence = {"mode": "historical_holdout", "version": report["model_version"], "results": checked}
                args.output.parent.mkdir(parents=True, exist_ok=True)
                args.output.write_text(json.dumps(evidence, indent=2))
                print(evidence)
                return
    raise SystemExit("Prédictions A/B incomplètes")


if __name__ == "__main__":
    main()
