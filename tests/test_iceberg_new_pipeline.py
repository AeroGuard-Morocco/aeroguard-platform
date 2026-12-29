"""Pure tests run without Spark/Flink/Docker."""
import gzip
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
from streaming.scoring_core import grid_id, utc_hour, enrich_event, kinematics, score_flight, rule_flags, ModelBundle
from scripts.make_demo_inputs import generate
from scripts.verify_inputs import ROOT


def flight(**overrides):
    row = dict(event_id="a", icao24="abc123", event_ts=1717243200,
               latitude=33.57, longitude=-7.59, altitude_m=10668,
               geo_altitude_m=10680, velocity_mps=220.0, vertical_rate_mps=2.0,
               heading_deg=350.0, on_ground=False, position_age_s=1.0, mode="replay")
    return {**row, **overrides}


def weather():
    return {"temperature_2m": 22, "wind_speed_250hPa": 30, "temperature_250hPa": -50,
            "relative_humidity_250hPa": 40, "wind_direction_250hPa": 270,
            "geopotential_height_250hPa": 10420, "weather_model": "era5+gfs_seamless"}


def test_grid_negative_coordinates_and_utc():
    assert grid_id(33.57, -7.59) == "33:-8"
    assert utc_hour(1717243200) == "2024-06-01T12"


def test_spatio_temporal_vertical_weather():
    r = enrich_event(flight(), weather())
    assert r["weather_upper_match"] is True
    assert r["wind_at_altitude"] == 30
    assert r["weather_surface_match"] is True
    other = enrich_event(flight(geo_altitude_m=2000), weather())
    assert other["weather_upper_match"] is False
    assert other["wind_at_altitude"] is None


def test_heading_wrap_and_kinematics():
    old = flight(event_ts=1717243140, heading_deg=350, velocity_mps=220)
    cur = flight(event_ts=1717243200, heading_deg=10, velocity_mps=226)
    r = kinematics(cur, old)
    assert r["dt_prev_s"] == 60
    assert r["turn_rate_dps"] == pytest.approx(20/60)
    assert r["accel_mps2"] == pytest.approx(.1)


def test_month_gap_resets_and_anomaly_rules():
    r = kinematics(flight(event_ts=1717243200), flight(event_ts=1))
    assert r["dt_prev_s"] is None
    out = score_flight(flight(vertical_rate_mps=25))
    assert out["alert_flag"] is True
    assert "VERTICAL_RATE_REVIEW" in out["rules_triggered"]
    assert out["anomaly_score"] is None
    assert out["model_status"] == "not_trained"


def test_synthetic_provider_archives(tmp_path):
    n = generate(tmp_path)
    assert n == 240
    archives = list((tmp_path / "history").rglob("*.json.gz"))
    assert len(archives) == 240
    payload = json.loads(gzip.decompress(archives[0].read_bytes()))
    assert len(payload["aircraft"]) == 12
    cache = list((tmp_path / "weather" / "cache_v2").rglob("*.json"))
    assert len(cache) == 8


def test_untrained_bundle_not_crash(tmp_path):
    models = ModelBundle(tmp_path)
    result = score_flight(enrich_event(flight(), weather()), None, models)
    assert result["model_status"] == "not_trained"
    assert result["model_version"] is None


def test_model_inference_with_dummy_estimators(tmp_path):
    class DummyIF:
        def score_samples(self, frame):
            return [-0.9]
    class DummyRF:
        def predict(self, frame):
            return [40.0]
    model = ModelBundle(tmp_path)
    model.config = {"horizon_s": 60, "model_version": "unit-test", "models": {
        "isoforest_A": {"features": ["altitude_m", "abs_vertical_rate_mps"], "threshold": .5},
        "rf_altitude_A": {"features": ["altitude_m", "horizon_s"]},
        "isoforest_B": {"features": ["altitude_m", "abs_vertical_rate_mps", "wind_speed_250hPa"], "threshold": .1},
    }}
    model.models = {"isoforest_A": DummyIF(), "isoforest_B": DummyIF(), "rf_altitude_A": DummyRF()}
    obs = enrich_event(flight(geo_altitude_m=3000), weather())
    r = score_flight(obs, flight(event_ts=1717243140), model)
    assert r["model_variant"] == "A"  # altitude incompatible with 250 hPa
    assert r["altitude_variant"] == "A"
    assert r["velocity_variant"] is None
    assert r["anomaly_threshold"] == .5
    assert r["anomaly_flag"] is True
    assert r["predicted_altitude_m"] == 10708.0
    assert r["alert_type"] == "ML_STATISTICAL_OUTLIER"
    assert r["model_version"] == "unit-test"
