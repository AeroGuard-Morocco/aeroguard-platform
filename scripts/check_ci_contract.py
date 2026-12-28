"""Validate ship-ready workflow assets without accessing private LFS data."""
from __future__ import annotations
from pathlib import Path
import yaml

ROOT = Path(__file__).resolve().parents[1]
REQUIRED = (
    ".github/workflows/ci.yml", ".github/workflows/publish-ghcr.yml",
    ".github/workflows/deploy-demo.yml", ".github/workflows/deploy-full-experimental.yml", "dashboard/Dockerfile",
    "docker-compose.demo.yml", "docs/DEPLOIEMENT_GITHUB_ACTIONS.md",
    "airflow/dags/aeroguard_iceberg.py", "lakehouse/medallion.py",
    "streaming/flink_job.py", "ml/train_iceberg.py",
)


def validate(root=ROOT):
    absent = [p for p in REQUIRED if not (root / p).is_file()]
    if absent:
        raise ValueError("Fichiers manquants: " + ", ".join(absent))
    for p in [root / "docker-compose.yml", root / "docker-compose.demo.yml",
              *(root / "configs").rglob("*.yaml"),
              *(root / ".github/workflows").glob("*.yml")]:
        # yaml.safe_load considers key 'on' boolean under YAML 1.1; this is
        # only syntax validation, the GitHub Actions runner owns evaluation.
        if yaml.safe_load(p.read_text(encoding="utf-8")) is None:
            raise ValueError(f"YAML vide: {p}")
    topics = yaml.safe_load((root / "configs/topics.yaml").read_text(encoding="utf-8"))["topics"]
    live = [t["name"] for t in topics if t.get("observed_context") == "live"]
    replay = sorted((t["replay_dataset"], t["name"], t.get("proposed_key"))
                    for t in topics if "replay_dataset" in t)
    if live != ["aviation.flights.raw"] or replay != [
        ("aviation", "aviation.flights.replay", "icao24"),
        ("weather", "weather.hourly.raw", "grid_id"),
    ]:
        raise ValueError("Routage Kafka incompatible avec replay.simulator ou streaming.bronze")
    for p in ["data/raw/history_normalized.jsonl", "data/weather/replay.jsonl", "data/processed/history_enriched.jsonl"]:
        file = root / p
        if file.exists() and file.stat().st_size < 200:
            if file.read_text(encoding="utf-8").startswith("version https://git-lfs.github.com/spec/v1"):
                print("Pointeur LFS attendu dans archive/CI: ", p)
    print("CI contracts: OK")


if __name__ == "__main__":
    validate()
