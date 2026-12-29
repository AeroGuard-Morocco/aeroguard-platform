"""Verify every trained model integrity, feature contract and ML metrics."""
from __future__ import annotations

import argparse
import hashlib
import json
import math
from datetime import datetime, timezone
from pathlib import Path


def validate(models: Path, metrics: Path, evaluation: Path | None = None) -> dict:
    manifest = models / "model_bundle.json"
    if not manifest.is_file() or not metrics.is_file():
        raise FileNotFoundError("Model bundle ou rapport ML introuvable: entrainement requis")
    bundle = json.loads(manifest.read_text(encoding="utf-8"))
    results = json.loads(metrics.read_text(encoding="utf-8"))
    if not bundle.get("model_version") or results.get("model_version") != bundle["model_version"]:
        raise ValueError("Rapport et modèles de versions différentes")
    details = {}
    expected = {"isoforest_A", "isoforest_B", "rf_altitude_A", "rf_altitude_B", "rf_velocity_A", "rf_velocity_B"}
    available = set(bundle.get("models", {}))
    if not expected <= available:
        raise ValueError(f"Modeles manquants: {sorted(expected - available)}. Cohorte insuffisante?")
    from ml.features import KINEMATIC_FEATURES, SIGNED_KINEMATIC_FEATURES, WEATHER_FEATURES
    import sklearn
    if bundle.get("sklearn_version") != sklearn.__version__ or bundle.get("horizon_s") != 60:
        raise ValueError("Version scikit-learn ou horizon incompatible")
    for name, item in bundle["models"].items():
        regression = name.startswith("rf_")
        features = list(SIGNED_KINEMATIC_FEATURES if regression else KINEMATIC_FEATURES)
        if name.endswith("_B"):
            features.extend(WEATHER_FEATURES)
        if regression:
            features.append("horizon_s")
        if item["features"] != features:
            raise ValueError(f"Variables inattendues: {name}")
        filename = item["file"]
        if Path(filename).name != filename:
            raise ValueError(f"Nom de modele non canonique: {name}")
        full = models / filename
        digest = hashlib.sha256(full.read_bytes()).hexdigest()
        if digest != item.get("sha256"):
            raise ValueError(f"Empreinte SHA256 differente: {name}")
        if not item.get("features") or len(set(item["features"])) != len(item["features"]):
            raise ValueError(f"Contrat de features invalide: {name}")
        if "threshold" in item and not math.isfinite(float(item["threshold"])):
            raise ValueError(f"Seuil anormal: {name}")
        details[name] = {"sha256": digest, "features_count": len(item["features"])}
    cohort = results.get("common_cohort", {})
    if min(int(cohort.get(k, 0)) for k in ("train", "validation", "test")) <= 0:
        raise ValueError("Une cohorte temporelle ML est vide")
    if evaluation is not None:
        if not evaluation.is_file():
            raise FileNotFoundError(f"Rapport de test hors echantillon absent: {evaluation}")
        evaluation_data = json.loads(evaluation.read_text(encoding="utf-8"))
        if evaluation_data.get("model_version") != bundle.get("model_version"):
            raise ValueError("Version du modele differente entre le bundle et l'evaluation")
        if int(evaluation_data.get("common_test_rows", 0)) < 10:
            raise ValueError("Cohorte holdout insuffisante")
    return {"passed": True, "model_version": bundle.get("model_version"),
            "validated_utc": datetime.now(timezone.utc).isoformat(),
            "train_validation_test": cohort, "models": details}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--models", required=True, type=Path)
    p.add_argument("--metrics", required=True, type=Path)
    p.add_argument("--evaluation", type=Path)
    p.add_argument("--report", required=True, type=Path)
    args = p.parse_args()
    result = validate(args.models, args.metrics, args.evaluation)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
