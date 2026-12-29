"""Single entrypoint for Airflow and local reproducible batch execution.

python -m scripts.pipeline run-all
python -m scripts.pipeline {collect,preflight,bronze,silver,gold,
                            gate-bronze,gate-silver,gate-gold,
                            train,gate-models,publish,replay-weather,replay-flights}

The source collection stage is opt-in: no uncontrolled downloads. All Spark
steps use one consistent warehouse, including demo mode. Continuous services
(Flink, Kafka consumers, API producers) are supervised by Docker, NOT Airflow.
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def truthy(name: str) -> bool:
    return os.getenv(name, "0").lower() in {"1", "true", "yes", "on"}


def is_demo() -> bool:
    return truthy("AEROGUARD_DEMO")


def paths() -> dict[str, Path]:
    if is_demo():
        return {
            "raw": ROOT / "data/demo_inputs/history",
            "flights": ROOT / "data/demo_inputs/history_normalized.jsonl",
            "cache": ROOT / "data/demo_inputs/weather/cache_v2",
            "weather": ROOT / "data/demo_inputs/weather/replay.jsonl",
            "warehouse": ROOT / "data/demo_iceberg_warehouse",
            "exports": ROOT / "data/demo_gold_exports",
            "models": ROOT / "ml/demo_models",
            "quality": ROOT / "reports/demo_iceberg_quality.json",
            "metrics": ROOT / "reports/demo_ml_metrics.json",
            "manifest": ROOT / "reports/demo_pipeline_manifest.json",
            "evaluation": ROOT / "reports/demo_ml_holdout_evaluation.json",
        }
    return {
        "raw": ROOT / "data/raw/history",
        "flights": ROOT / "data/raw/history_normalized.jsonl",
        "cache": ROOT / "data/weather/cache_v2",
        "weather": ROOT / "data/weather/replay.jsonl",
        "warehouse": ROOT / "data/iceberg_warehouse",
        "exports": ROOT / "data/gold_exports",
        "models": ROOT / "ml/models",
        "quality": ROOT / "reports/iceberg_quality.json",
        "metrics": ROOT / "reports/iceberg_ml_metrics.json",
        "manifest": ROOT / "reports/pipeline_manifest.json",
        "evaluation": ROOT / "reports/ml_holdout_evaluation.json",
    }


def execute(module: str, *args: str) -> None:
    command = [sys.executable, "-m", module, *map(str, args)]
    print("COMMAND:", " ".join(command), flush=True)
    subprocess.run(command, cwd=ROOT, check=True)


def preflight() -> None:
    p = paths()
    for typ, root, normalized, suffix in (
        ("aviation", p["raw"], p["flights"], ".json.gz"),
        ("weather", p["cache"], p["weather"], ".json"),
    ):
        preference = os.getenv(f"AEROGUARD_{typ.upper()}_SOURCE", "auto")
        first_raw = next(root.rglob(f"*{suffix}"), None) if root.is_dir() and preference != "normalized" else None
        if preference == "raw" and first_raw is None:
            raise FileNotFoundError(f"Archives absentes: {root}")
        raw = first_raw is not None
        chosen = first_raw if raw else normalized
        if not chosen.is_file():
            raise FileNotFoundError(f"Aucune source {typ}: {root} ou {normalized}")
        files = root.rglob(f"*{suffix}") if raw else [chosen]
        for item in files:
            # Read small files and the first record. LFS pointers are tiny.
            if item != chosen and item.stat().st_size > 1024:
                continue
            with item.open("rb") as source_file:
                head = source_file.read(90)
            if not head.strip():
                raise ValueError(f"Source vide: {item}")
            if head.startswith(b"version https://git-lfs.github.com/spec/v1"):
                raise ValueError(f"{item} est un pointeur LFS : lancer git lfs pull")
        print(f"{typ}: {'RAW' if raw else 'JSONL normalized fallback'}", flush=True)
    p["warehouse"].parent.mkdir(parents=True, exist_ok=True)
    print("PREFLIGHT_OK mode:", "DEMO synthetic" if is_demo() else "REAL samples")


def collect() -> None:
    if is_demo():
        print("Demo: generation explicite -> python -m scripts.make_demo_inputs")
        return
    if not truthy("AEROGUARD_AUTO_COLLECT"):
        print("COLLECT_SKIPPED: existing downloaded files; AEROGUARD_AUTO_COLLECT=0")
        return
    if not truthy("AEROGUARD_PROVIDER_AUTHORIZED"):
        raise RuntimeError("Collecte auto refusee: definir AEROGUARD_PROVIDER_AUTHORIZED=1 apres verification des droits")
    start = os.getenv("AEROGUARD_HISTORY_START", "")
    end = os.getenv("AEROGUARD_HISTORY_END", "")
    if not start or not end:
        raise ValueError("Renseigner AEROGUARD_HISTORY_START et AEROGUARD_HISTORY_END (YYYY-MM)")
    count = int(os.getenv("AEROGUARD_HISTORY_COUNT", "5"))
    step = int(os.getenv("AEROGUARD_HISTORY_STEP", "60"))
    hour = int(os.getenv("AEROGUARD_HISTORY_HOUR", "12"))
    if not (1 <= count <= 60 and 0 <= hour <= 23 and step in {5, 10, 30, 60, 300}):
        raise ValueError("COUNT/HOUR/STEP invalides")
    print("Collecte ADS-B soumise aux quotas et droits du fournisseur", flush=True)
    execute("producers.collect_history", "--start", start, "--end", end,
            "--hours", str(hour), "--count", str(count), "--step", str(step),
            "--authorized-bulk")
    if truthy("AEROGUARD_AUTO_WEATHER"):
        execute("producers.download_weather_history", "--start", start, "--end", end)
    else:
        print("Meteo auto desactivee; reutilisation de la cache ou du JSONL existant")


def medallion(stage: str) -> None:
    p = paths()
    execute("lakehouse.medallion", "--step", stage,
            "--aviation-source", os.getenv("AEROGUARD_AVIATION_SOURCE", "auto"),
            "--weather-source", os.getenv("AEROGUARD_WEATHER_SOURCE", "auto"),
            "--aviation-root", str(p["raw"]), "--aviation-jsonl", str(p["flights"]),
            "--weather-cache", str(p["cache"]), "--weather-jsonl", str(p["weather"]),
            "--warehouse", str(p["warehouse"]), "--export-root", str(p["exports"]),
            "--quality-report", str(p["quality"]))


def gate(stage: str) -> None:
    p = paths()
    execute("scripts.quality_gates", "--stage", stage,
            "--warehouse", str(p["warehouse"]),
            "--exports", str(p["exports"]),
            "--report", str(ROOT / "reports" / f"{'demo_' if is_demo() else ''}gate_{stage}.json"))


def train() -> None:
    p = paths()
    execute("ml.train_iceberg", "--input", str(p["exports"] / "ml_features"),
            "--models", str(p["models"]), "--report", str(p["metrics"]),
            "--max-rows", os.getenv("AEROGUARD_TRAIN_MAX_ROWS", "250000"),
            "--min-train", os.getenv("AEROGUARD_TRAIN_MIN_ROWS", "100"))


def evaluate() -> None:
    p = paths()
    execute("ml.evaluate_iceberg", "--input", str(p["exports"] / "ml_features"),
            "--models", str(p["models"]), "--output", str(p["evaluation"]),
            "--max-rows", os.getenv("AEROGUARD_TRAIN_MAX_ROWS", "250000"))


def gate_models() -> None:
    p = paths()
    execute("scripts.validate_models", "--models", str(p["models"]),
            "--metrics", str(p["metrics"]), "--evaluation", str(p["evaluation"]),
            "--report", str(ROOT / "reports" / f"{'demo_' if is_demo() else ''}gate_models.json"))


def publish() -> None:
    p = paths()
    execute("scripts.publish_manifest", "--warehouse", str(p["warehouse"]),
            "--exports", str(p["exports"]), "--models", str(p["models"]),
            "--metrics", str(p["metrics"]), "--evaluation", str(p["evaluation"]), "--quality", str(p["quality"]),
            "--output", str(p["manifest"]),
            "--mode", "demo" if is_demo() else "real")


def replay(task: str) -> None:
    day_string = os.getenv("AEROGUARD_REPLAY_DATE", "2024-06-01")
    day = date.fromisoformat(day_string)  # validate before subprocess
    p = paths()
    if task == "replay-weather":
        execute("producers.weather_replay_producer", "--file", str(p["weather"]), "--date", day.isoformat())
    else:
        speed = float(os.getenv("AEROGUARD_REPLAY_SPEED", "60"))
        limit = int(os.getenv("AEROGUARD_REPLAY_LIMIT", "600"))
        if speed <= 0 or limit < 0:
            raise ValueError("REPLAY_SPEED >0 et REPLAY_LIMIT >=0 requis")
        execute("replay.producer", "--file", str(p["flights"]), "--date", day.isoformat(),
                "--speed", str(speed), "--limit", str(limit))


STAGES = ("collect", "preflight", "bronze", "gate-bronze", "silver", "gate-silver",
          "gold", "gate-gold", "train", "evaluate", "gate-models", "publish")


def run(stage: str) -> None:
    if stage == "collect": collect()
    elif stage == "preflight": preflight()
    elif stage in {"bronze", "silver", "gold"}: medallion(stage)
    elif stage.startswith("gate-") and stage != "gate-models": gate(stage[5:])
    elif stage == "train": train()
    elif stage == "evaluate": evaluate()
    elif stage == "gate-models": gate_models()
    elif stage == "publish": publish()
    elif stage in {"replay-weather", "replay-flights"}: replay(stage)
    else: raise ValueError(stage)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("task", choices=(*STAGES, "run-all", "replay-weather", "replay-flights"))
    args = cli.parse_args()
    if args.task == "run-all":
        for stage in STAGES:
            print(f"\n===== STAGE {stage} =====", flush=True)
            run(stage)
    else:
        run(args.task)


if __name__ == "__main__":
    main()
