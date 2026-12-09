"""Tests M3 : segments, derivees et regles (sans fichier de donnees)."""
import numpy as np
import pandas as pd

from ml.features import THRESHOLDS, add_kinematics, add_segments, apply_rules, explain

ONE_MONTH_S = 31 * 24 * 3600


def positions(*rows):
    base = {"icao24": "abc123", "on_ground": 0.0, "altitude_m": 10000.0,
            "velocity_mps": 230.0, "vertical_rate_mps": 0.0, "heading_deg": 90.0,
            "position_age_s": 0.5}
    return pd.DataFrame([{**base, **r} for r in rows])


def prepared(*rows):
    return apply_rules(add_kinematics(add_segments(positions(*rows))))


def test_new_segment_after_gap():
    df = add_segments(positions({"event_ts": 0}, {"event_ts": 60}, {"event_ts": ONE_MONTH_S}))
    assert df["segment_id"].nunique() == 2


def test_no_derivative_across_months():
    df = prepared({"event_ts": 0, "velocity_mps": 230.0},
                  {"event_ts": ONE_MONTH_S, "velocity_mps": 100.0})
    assert df["accel_mps2"].isna().all()


def test_turn_rate_wraps_around_north():
    df = prepared({"event_ts": 0, "heading_deg": 350.0}, {"event_ts": 60, "heading_deg": 10.0})
    assert np.isclose(df["turn_rate_dps"].iloc[1], 20 / 60)


def test_rules_fire_on_clear_cases_only():
    df = prepared(
        {"event_ts": 0},                                                  # normal
        {"event_ts": 60, "icao24": "b", "on_ground": 1.0, "altitude_m": np.nan},  # au sol a 230 m/s
        {"event_ts": 120, "icao24": "c", "vertical_rate_mps": 25.0},      # taux vertical
        {"event_ts": 180, "icao24": "d", "velocity_mps": np.nan},         # valeur manquante
    )
    assert not df.loc[df["icao24"] == "abc123", "rule_alert"].item()
    assert df.loc[df["icao24"] == "b", "R1_sol_incoherent"].item()
    assert df.loc[df["icao24"] == "c", "R2_taux_vertical_extreme"].item()
    assert not df.loc[df["icao24"] == "d", "rule_alert"].item()


def test_altitude_jump_rule():
    jump = (THRESHOLDS["max_abs_climb_obs_mps"] + 10) * 60
    df = prepared({"event_ts": 0}, {"event_ts": 60, "altitude_m": 10000.0 + jump})
    assert df["R3_saut_altitude"].iloc[1]


def test_explain_names_most_extreme_feature():
    X = pd.DataFrame({"a": [0.0, 50.0], "b": [1.0, 1.0]})
    reasons = explain(X, center=pd.Series({"a": 0.0, "b": 1.0}),
                      scale=pd.Series({"a": 1.0, "b": 1.0}), top_n=1)
    assert reasons[1].startswith("a = 50.00")
