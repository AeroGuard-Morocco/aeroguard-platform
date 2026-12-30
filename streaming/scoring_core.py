"""Transformations et inference pures partagees avec PyFlink et les tests.

Une absence de modele n'est pas masquee : les regles restent disponibles,
mais le flag model_status indique clairement le besoin d'entrainement.
"""
from __future__ import annotations

import hashlib
import json
import math
from datetime import datetime, timezone
from pathlib import Path

FIELDS = (
    "temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m",
    "wind_direction_10m", "pressure_msl", "cloud_cover", "visibility",
    "temperature_250hPa", "wind_speed_250hPa", "wind_direction_250hPa",
    "relative_humidity_250hPa", "geopotential_height_250hPa",
)


def valid_number(v):
    return isinstance(v, (float, int)) and not isinstance(v, bool) and math.isfinite(v)


def grid_id(lat, lon):
    return f"{math.floor(float(lat))}:{math.floor(float(lon))}"


def utc_hour(ts):
    return datetime.fromtimestamp(int(ts), timezone.utc).strftime("%Y-%m-%dT%H")


def enrich_event(flight: dict, weather: dict | None, tolerance=1000):
    data = dict(flight)
    data["grid_id"] = grid_id(data["latitude"], data["longitude"])
    data["weather_hour"] = utc_hour(data["event_ts"])
    weather = weather or {}
    for field in FIELDS:
        data[field] = weather.get(field)
    data["weather_model"] = weather.get("weather_model")
    data["weather_surface_match"] = valid_number(weather.get("temperature_2m"))
    alt, pressure_level = data.get("geo_altitude_m"), weather.get("geopotential_height_250hPa")
    gap = abs(alt - pressure_level) if valid_number(alt) and valid_number(pressure_level) else None
    upper = (data.get("on_ground") is False and gap is not None and gap <= tolerance
             and valid_number(weather.get("wind_speed_250hPa"))
             and valid_number(weather.get("temperature_250hPa")))
    data["weather_altitude_gap_m"] = gap
    data["weather_upper_match"] = upper
    for target, source in (
        ("wind_at_altitude", "wind_speed_250hPa"),
        ("temperature_at_altitude", "temperature_250hPa"),
        ("humidity_at_altitude", "relative_humidity_250hPa"),
        ("wind_direction_at_altitude", "wind_direction_250hPa"),
    ):
        data[target] = weather.get(source) if upper else None
    return data


def kinematics(event, previous):
    r = dict(event)
    delta_t = (r["event_ts"] - previous["event_ts"]) if previous else None
    # Allow one 240 s poll plus observation jitter, never bridge providers.
    live = r.get("mode") == "live"
    max_gap = 300 if live and r.get("source") == "adsb.lol" else 180
    if (delta_t is None or not 0 < delta_t <= max_gap
            or (live and previous.get("source") != r.get("source"))):
        delta_t, previous = None, None
    r["dt_prev_s"] = delta_t
    for name, field in (("climb_rate_obs_mps", "altitude_m"),
                        ("accel_mps2", "velocity_mps")):
        a = r.get(field)
        b = previous.get(field) if previous else None
        r[name] = (a - b) / delta_t if delta_t and valid_number(a) and valid_number(b) else None
    a, b = r.get("heading_deg"), previous.get("heading_deg") if previous else None
    r["turn_rate_dps"] = (((a - b + 180) % 360 - 180) / delta_t
                           if delta_t and valid_number(a) and valid_number(b) else None)
    for col in ("vertical_rate_mps", "climb_rate_obs_mps", "accel_mps2", "turn_rate_dps"):
        value = r.get(col)
        r[f"abs_{col}"] = abs(value) if valid_number(value) else None
    return r


def rule_flags(r):
    rules = []
    if r.get("on_ground") is True and ((valid_number(r.get("altitude_m")) and r["altitude_m"] > 500)
        or (valid_number(r.get("velocity_mps")) and r["velocity_mps"] > 100)):
        rules.append("GROUND_INCONSISTENT")
    if valid_number(r.get("vertical_rate_mps")) and abs(r["vertical_rate_mps"]) > 20:
        rules.append("VERTICAL_RATE_REVIEW")
    if valid_number(r.get("climb_rate_obs_mps")) and abs(r["climb_rate_obs_mps"]) > 60:
        rules.append("ALTITUDE_JUMP_REVIEW")
    if valid_number(r.get("velocity_mps")) and r.get("on_ground") is False:
        if r["velocity_mps"] > 300 or (valid_number(r.get("altitude_m"))
                                            and r["altitude_m"] > 3000 and r["velocity_mps"] < 60):
            rules.append("SPEED_REVIEW")
    if valid_number(r.get("turn_rate_dps")) and r.get("on_ground") is False and abs(r["turn_rate_dps"]) > 6:
        rules.append("TURN_RATE_REVIEW")
    if valid_number(r.get("position_age_s")) and r["position_age_s"] > 30:
        rules.append("STALE_POSITION")
    return rules


class ModelBundle:
    def __init__(self, model_dir):
        self.directory = Path(model_dir)
        self.config = {}
        self.models = {}
        manifest = self.directory / "model_bundle.json"
        if not manifest.is_file():
            return
        import joblib
        self.config = json.loads(manifest.read_text(encoding="utf-8"))
        import sklearn
        if self.config.get("sklearn_version") != sklearn.__version__:
            raise ValueError("Version scikit-learn incompatible")
        for name, record in self.config.get("models", {}).items():
            path = self.directory / Path(record["file"]).name
            actual = hashlib.sha256(path.read_bytes()).hexdigest()
            if actual != record.get("sha256"):
                raise ValueError(f"Signature SHA-256 du modele incoherente: {name}")
            # Ne jamais charger un joblib provenant d'un depot non fiable.
            model = joblib.load(path)
            if list(model.feature_names_in_) != record["features"]:
                raise ValueError(f"Features incompatibles: {name}")
            self.models[name] = model

    def infer(self, r, horizon_s=60):
        if self.models and horizon_s != self.config["horizon_s"]:
            raise ValueError("Horizon incompatible")
        r["model_version"] = self.config.get("model_version")
        r["model_status"] = "ready" if self.models else "not_trained"
        r["anomaly_score"] = None
        r["anomaly_flag"] = False
        r["model_variant"] = None
        r["predicted_altitude_m"] = None
        r["predicted_velocity_mps"] = None
        r["prediction_horizon_s"] = horizon_s
        r["altitude_variant"] = r["velocity_variant"] = None
        r["anomaly_threshold"] = None
        r["missing_features"] = sorted({
            field for info in self.config.get("models", {}).values()
            for field in info["features"] if field != "horizon_s" and not valid_number(r.get(field))
        })
        def usable(features):
            return all(valid_number(r.get(k)) for k in features)
        # Model B if all meteo features exist, A otherwise.
        for letter in ("B", "A"):
            info = self.config.get("models", {}).get(f"isoforest_{letter}")
            if info and usable(info["features"]) and (letter == "A" or r.get("weather_upper_match") is True):
                import pandas as pd
                frame = pd.DataFrame([{c: r[c] for c in info["features"]}])
                score = float(-self.models[f"isoforest_{letter}"].score_samples(frame)[0])
                r["anomaly_score"] = score
                r["anomaly_flag"] = bool(score > info["threshold"])
                r["anomaly_threshold"] = info["threshold"]
                r["model_variant"] = letter
                break
        for kind, value_field, target_field in (("altitude", "altitude_m", "predicted_altitude_m"),
                                                ("velocity", "velocity_mps", "predicted_velocity_mps")):
            for letter in ("B", "A"):
                name = f"rf_{kind}_{letter}"
                info = self.config.get("models", {}).get(name)
                with_horizon = dict(r, horizon_s=horizon_s)
                if info and all(valid_number(with_horizon.get(c)) for c in info["features"]) and (letter == "A" or r.get("weather_upper_match") is True):
                    # The trained regressor expects horizon_s along with kinematics.
                    import pandas as pd
                    pred = float(self.models[name].predict(
                        pd.DataFrame([{c: with_horizon[c] for c in info["features"]}]))[0])
                    r[target_field] = float(r[value_field] + pred)
                    r[kind + "_variant"] = letter
                    break
        return r


def score_flight(flight, previous=None, models=None, horizon_s=60):
    r = kinematics(flight, previous)
    rules = rule_flags(r)
    r["rules_triggered"] = rules
    r["rule_alert"] = bool(rules)
    if models is not None:
        r = models.infer(r, horizon_s)
    else:
        r.update(model_status="not_trained", model_version=None, anomaly_score=None,
                 anomaly_flag=False, model_variant=None,
                 predicted_altitude_m=None, predicted_velocity_mps=None,
                 prediction_horizon_s=horizon_s)
    r["alert_flag"] = bool(r["rule_alert"] or r["anomaly_flag"])
    r["alert_type"] = (rules[0] if rules else "ML_STATISTICAL_OUTLIER" if r["anomaly_flag"] else None)
    r["scored_at"] = datetime.now(timezone.utc).isoformat()
    return r
