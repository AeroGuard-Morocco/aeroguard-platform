"""Pure integration-contract tests: no Airflow/Spark cluster or Kafka required."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from scripts import pipeline
from scripts.publish_manifest import build_manifest
from scripts.validate_models import validate


def test_stage_graph_complete():
    assert pipeline.STAGES == (
        "collect", "preflight", "bronze", "gate-bronze", "silver",
        "gate-silver", "gold", "gate-gold", "train", "evaluate",
        "gate-models", "publish",
    )
    dag = (Path(__file__).resolve().parents[1] / "airflow/dags/aeroguard_iceberg.py").read_text()
    assert "12_publication_manifest_et_rapports" in dag
    assert "10_evaluation_independante_holdout" in dag
    assert "collect >> preflight >> bronze" in dag
    assert "train >> eval_holdout >> qa_models >> publish" in dag


def test_demo_paths_are_separate(monkeypatch):
    monkeypatch.setenv("AEROGUARD_DEMO", "1")
    demo = pipeline.paths()
    assert "demo" in str(demo["warehouse"])
    assert "demo" in str(demo["models"])
    monkeypatch.setenv("AEROGUARD_DEMO", "0")
    real = pipeline.paths()
    assert demo["exports"] != real["exports"]
    assert demo["models"] != real["models"]


def test_no_api_collection_without_permission(monkeypatch):
    monkeypatch.setenv("AEROGUARD_DEMO", "0")
    monkeypatch.setenv("AEROGUARD_AUTO_COLLECT", "1")
    monkeypatch.setenv("AEROGUARD_PROVIDER_AUTHORIZED", "0")
    with pytest.raises(RuntimeError, match="permission|droits"):
        pipeline.collect()


def test_lfs_pointer_rejected(monkeypatch, tmp_path):
    monkeypatch.setenv("AEROGUARD_AVIATION_SOURCE", "normalized")
    flight = tmp_path / "flights.jsonl"
    flight.write_text("version https://git-lfs.github.com/spec/v1\n", encoding="utf-8")
    weather = tmp_path / "weather.jsonl"
    weather.write_text('{"mode":"replay"}\n', encoding="utf-8")
    p = {"raw": tmp_path / "missing_flights", "flights": flight,
         "cache": tmp_path / "missing_weather", "weather": weather,
         "warehouse": tmp_path / "warehouse"}
    monkeypatch.setattr(pipeline, "paths", lambda: p)
    with pytest.raises(ValueError, match="pointeur LFS"):
        pipeline.preflight()


def test_publish_requires_every_stage(tmp_path):
    quality = tmp_path / "quality.json"
    metrics = tmp_path / "metrics.json"
    models = tmp_path / "models"
    models.mkdir()
    (models / "model_bundle.json").write_text('{"model_version":"test"}', encoding="utf-8")
    quality.write_text("{}", encoding="utf-8")
    metrics.write_text("{}", encoding="utf-8")
    for stage in ("bronze", "silver", "gold"):
        (tmp_path / f"demo_gate_{stage}.json").write_text('{"passed":true}', encoding="utf-8")
    with pytest.raises(FileNotFoundError):
        build_manifest(tmp_path, tmp_path, models, metrics, quality, "demo", tmp_path)
    (tmp_path / "demo_gate_models.json").write_text('{"passed":true}', encoding="utf-8")
    info = build_manifest(tmp_path, tmp_path, models, metrics, quality, "demo", tmp_path)
    assert info["mode"] == "demo"
    assert info["flink_reload_required_after_new_model"] is True
    assert len(info["quality_gates"]) == 4


def test_eval_metrics_correct():
    from ml.evaluate_iceberg import metrics
    result = metrics([2, 4, 6], [2, 5, 4])
    assert result["mae"] == pytest.approx(1.0)
    assert result["rmse"] == pytest.approx((5 / 3)**0.5)


def test_train_eval_models_on_dataframe(monkeypatch, tmp_path):
    """Executes real scikit-learn training/holdout without Spark/Parquet."""
    import numpy as np
    import pandas as pd
    from datetime import datetime, timezone
    from ml import train_iceberg, evaluate_iceberg
    from ml.features import KINEMATIC_FEATURES, SIGNED_KINEMATIC_FEATURES, WEATHER_FEATURES

    rng = np.random.default_rng(81)
    rows = []
    days = ["2023-06-01", "2024-06-01", "2025-06-01", "2026-06-01"]
    for day in days:
        base = int(datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp())
        for n in range(150):
            obs = {
                "event_ts": base + n*60, "on_ground": False, "altitude_m": 10480+rng.normal(0,100),
                "weather_upper_match": True,
                "horizon_s": 60,
                "altitude_next_delta_m": 4+rng.normal(0, 3),
                "speed_next_delta_mps": rng.normal(0, 2),
            }
            for f in set(KINEMATIC_FEATURES + SIGNED_KINEMATIC_FEATURES + WEATHER_FEATURES):
                obs.setdefault(f, float(rng.normal(0,1)))
            obs["velocity_mps"] = 220 + rng.normal(0,5)
            obs["altitude_m"] = 10480+rng.normal(0, 80)
            rows.append(obs)
    df = pd.DataFrame(rows)
    df["event_date"] = pd.to_datetime(df["event_ts"], unit="s", utc=True).dt.date
    monkeypatch.setattr(train_iceberg, "load_gold", lambda *args, **kwargs: (df.copy(), len(df)))
    monkeypatch.setattr(evaluate_iceberg, "load_gold", lambda *args, **kwargs: (df.copy(), len(df)))
    models = tmp_path / "models"
    report = tmp_path / "train.json"
    train_iceberg.main(["--input", str(tmp_path), "--models", str(models),
                        "--report", str(report), "--min-train", "50"])
    manifest = json.loads((models / "model_bundle.json").read_text())
    assert {"isoforest_A", "isoforest_B", "rf_altitude_A", "rf_altitude_B"} <= set(manifest["models"])
    from streaming.scoring_core import ModelBundle
    bundle = ModelBundle(models)
    prediction = bundle.infer(rows[-1].copy())
    assert np.isfinite(prediction["predicted_velocity_mps"])
    assert np.isfinite(prediction["predicted_altitude_m"])
    validation = evaluate_iceberg.evaluate(tmp_path, models, max_rows=1000)
    assert validation["common_test_rows"] == 150
    assert validation["regression"]["altitude"]["A"]["status"] == "evaluated"
    holdout_path = tmp_path / "evaluation.json"
    holdout_path.write_text(json.dumps(validation), encoding="utf-8")
    assert validate(models, report, holdout_path)["passed"] is True


def test_raw_lfs_pointer_rejected(monkeypatch, tmp_path):
    """A ZIP exported from GitHub can contain pointers even for raw .json.gz files."""
    monkeypatch.setenv("AEROGUARD_AVIATION_SOURCE", "raw")
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "120000Z.json.gz").write_text(
        "version https://git-lfs.github.com/spec/v1\noid sha256:example\n", encoding="utf-8"
    )
    wx = tmp_path / "weather.jsonl"
    wx.write_text('{"mode":"replay"}\n', encoding="utf-8")
    monkeypatch.setattr(pipeline, "paths", lambda: {
        "raw": raw, "flights": tmp_path / "missing_flights.jsonl",
        "cache": tmp_path / "missing_weather", "weather": wx,
        "warehouse": tmp_path / "warehouse",
    })
    with pytest.raises(ValueError, match="pointeur LFS"):
        pipeline.preflight()
