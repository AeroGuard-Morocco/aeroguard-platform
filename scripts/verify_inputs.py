"""Verify local provider files, LFS content, and Gold outputs before running.

python -m scripts.verify_inputs
"""
import argparse
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
PATHS = {
    "ADS-B raw archives": ROOT / "data/raw/history",
    "Flights JSONL fallback": ROOT / "data/raw/history_normalized.jsonl",
    "Open-Meteo raw cache": ROOT / "data/weather/cache_v2",
    "Weather JSONL fallback": ROOT / "data/weather/replay.jsonl",
    "Old enriched Python reference": ROOT / "data/processed/history_enriched.jsonl",
    "Iceberg Gold export": ROOT / "data/gold_exports/ml_features",
    "Trained ML bundle": ROOT / "ml/models/model_bundle.json",
}


def main(argv=None):
    from scripts.pipeline import paths, preflight
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--require-ready", action="store_true", help="Also require Gold and the ML manifest")
    args = parser.parse_args(argv)
    preflight()
    if args.require_ready:
        p = paths()
        manifest = p["models"] / "model_bundle.json"
        if not manifest.is_file() or not manifest.stat().st_size:
            parser.error(f"Missing ML bundle: {manifest}")
        if not any(f.stat().st_size for f in (p["exports"] / "ml_features").glob("*.parquet")):
            parser.error("Missing Gold ml_features export")
    for name, path in PATHS.items():
        if path.is_file():
            with path.open("rb") as f:
                first = f.read(80)
            state = "LFS POINTER - git lfs pull" if first.startswith(b"version https://git-lfs.github.com/spec/v1") else f"FILE {path.stat().st_size:,} bytes"
        elif path.is_dir():
            state = f"DIR {sum(1 for _ in path.rglob('*') if _.is_file())} files"
        else:
            state = "NOT PRESENT"
        print(f"{name:35} {state}")
    print("\nSpark Bronze raw requires real provider archives and Open-Meteo cache files.")
    print("If raw is absent, --aviation-source normalized --weather-source normalized uses JSONL fallback.")


if __name__ == "__main__":
    main()
