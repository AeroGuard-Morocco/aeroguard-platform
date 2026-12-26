"""Generate bounded, reproducible synthetic aircraft samples for UI smoke tests.

These events DO NOT come from any aviation API. Never mix with live/replay.
"""
from __future__ import annotations
from datetime import datetime, timezone
from hashlib import sha256
import math
import random


def make_sample(now_ts: int | None = None, aircraft: int = 28) -> dict[str, list[dict]]:
    if not 1 <= aircraft <= 250:
        raise ValueError("aircraft doit etre compris entre 1 et 250")
    now_ts = int(now_ts if now_ts is not None else datetime.now(timezone.utc).timestamp())
    rng = random.Random(2027)
    positions, alerts, predictions, history = [], [], [], []
    for index in range(aircraft):
        ident = f"a{index+1:05x}"
        lat0 = 32.45 + (index % 7)*0.43
        lon0 = -8.72 + (index // 7)*1.00
        is_alert = index % 9 == 0
        speed = 238.0 - (index % 7)*5.5
        for n in range(5):
            ts = now_ts - (4 - n)*60
            lat = lat0 + 0.025 * n
            lon = lon0 + 0.031 * n
            id_ = sha256(f"demo|{ident}|{ts}".encode()).hexdigest()
            value = {
                "_id": f"demo:{id_}", "event_id": id_, "event_ts": ts,
                "icao24": ident, "callsign": f"DEMO{index+1:03d}",
                "latitude": round(lat, 5), "longitude": round(lon, 5),
                "altitude_m": float(9400 + index*55 + n*30),
                "geo_altitude_m": float(9460 + index*55 + n*30),
                "velocity_mps": speed + n * 0.4,
                "vertical_rate_mps": 25.0 if is_alert and n == 4 else 2.0,
                "heading_deg": (75 + index * 4) % 360,
                "on_ground": False,
                "mode": "demo", "source": "synthetic_demo_only",
                "weather_surface_match": True, "weather_upper_match": index % 3 != 0,
                "wind_speed_250hPa": 30.0 + index % 7,
                "temperature_250hPa": -51.0,
                "model_status": "synthetic_preview_not_trained",
                "model_version": None,
                "predicted_altitude_m": float(9400 + index*55 + (n+2)*30),
                "predicted_velocity_mps": speed + (n+2)*0.4,
                "prediction_horizon_s": 120,
                "alert_flag": is_alert and n == 4,
                "alert_type": "DEMO_VERTICAL_RATE" if is_alert and n == 4 else None,
                "rules_triggered": ["DEMO_VERTICAL_RATE"] if is_alert and n == 4 else [],
                "anomaly_score": None, "model_variant": None,
            }
            history.append(value)
            if n == 4:
                positions.append({**value, "_id": f"demo:{ident}"})
                if is_alert:
                    alerts.append(value)
                if index % 2 == 0:
                    predictions.append(value)
    return {"positions_current": positions, "positions_history": history,
            "alerts": alerts, "predictions": predictions}
