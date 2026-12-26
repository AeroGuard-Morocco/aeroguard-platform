"""Build transparent pipeline lineage manifest after all quality gates passed."""
from __future__ import annotations
import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path


def build_manifest(warehouse: Path, exports: Path, models: Path, metrics: Path,
                   quality: Path, mode: str, report_root: Path, evaluation: Path | None = None) -> dict:
    prefix = "demo_" if mode == "demo" else ""
    gate_names = ["bronze", "silver", "gold", "models"]
    files = [report_root / f"{prefix}gate_{g}.json" for g in gate_names]
    gates = {}
    for name, path in zip(gate_names, files):
        if not path.is_file():
            raise FileNotFoundError(f"Validation absente: {path}")
        record = json.loads(path.read_text(encoding="utf-8"))
        if record.get("passed") is not True:
            raise ValueError(f"Etape non validee: {name}")
        gates[name] = record
    for f in (metrics, quality, models / "model_bundle.json", evaluation):
        if f is None:
            continue
        if not f.is_file():
            raise FileNotFoundError(f"Artefact absent: {f}")
    artifact = models / "model_bundle.json"
    return {
        "project": "AeroGuard Morocco",
        "state": "validated_local_pipeline_stages",
        "mode": mode,
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "warehouse": str(warehouse),
        "gold_export": str(exports),
        "model_version": json.loads(artifact.read_text(encoding="utf-8")).get("model_version"),
        "model_manifest_sha256": hashlib.sha256(artifact.read_bytes()).hexdigest(),
        "quality_gates": gates,
        "model_metrics_file": str(metrics),
        "model_holdout_evaluation_file": str(evaluation) if evaluation else None,
        "flink_reload_required_after_new_model": True,
        "quality_report_file": str(quality),
        "note": "Resultats representatifs des fichiers presents, pas couverture exhaustive ni validation ATC."
    }


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("warehouse", "exports", "models", "metrics", "quality", "output"):
        p.add_argument(f"--{name}", required=True, type=Path)
    p.add_argument("--evaluation", type=Path)
    p.add_argument("--mode", required=True, choices=("demo", "real"))
    args = p.parse_args()
    result = build_manifest(args.warehouse, args.exports, args.models, args.metrics,
                            args.quality, args.mode, args.output.parent, args.evaluation)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
    print("MANIFEST_OK:", args.output)

if __name__ == "__main__":
    main()
