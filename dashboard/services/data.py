"""Bounded read-only queries. The time window always precedes sorting and limits."""
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow.dataset as ds
import streamlit as st
from pymongo import MongoClient

from dashboard.freshness import selection

ROOT = Path(__file__).resolve().parents[2]
BASE = "source event_id icao24 callsign event_ts altitude_m velocity_mps weather_surface_match weather_upper_match"
MAP = BASE + " segment_id latitude longitude heading_deg vertical_rate_mps on_ground alert_flag alert_type rules_triggered anomaly_score anomaly_flag model_status model_version temperature_2m wind_speed_10m temperature_250hPa wind_speed_250hPa weather_model predicted_altitude_m predicted_velocity_mps prediction_horizon_s written_at"
ALERT = BASE + " alert_type rules_triggered anomaly_score anomaly_flag anomaly_threshold model_version model_variant vertical_rate_mps climb_rate_obs_mps turn_rate_dps on_ground position_age_s"
PRED = BASE + " predicted_altitude_m predicted_velocity_mps prediction_horizon_s model_version scored_at altitude_variant velocity_variant missing_features"
LIMIT = 500


def demo() -> bool:
    return os.getenv("AEROGUARD_DEMO") == "1"


def utc(ts):
    return datetime.fromtimestamp(int(ts), timezone.utc).strftime("%Y-%m-%d %H:%M:%S") if ts is not None else "—"


def mode() -> str:
    return st.session_state["traffic_mode"]


def window():
    query = selection(mode(), int(time.time()))
    if mode() == "replay" and "replay_ts" in st.session_state:
        query["event_ts"] = {"$lte": st.session_state["replay_ts"]}
    return query


@st.cache_resource
def connection(uri, database):
    return MongoClient(uri, serverSelectionTimeoutMS=2200, connectTimeoutMS=2000,
                       socketTimeoutMS=5000, maxPoolSize=12)[database]


def db():
    return connection(os.getenv("MONGO_URI", "mongodb://localhost:27018"),
                      os.getenv("MONGO_DATABASE", "aeroguard_morocco"))


def rows(name, query, fields, limit=LIMIT):
    projection = {key: 1 for key in fields.split()}
    projection["_id"] = 0
    cursor = db()[name].find(query, projection).sort("event_ts", -1).limit(limit).max_time_ms(4000)
    return list(cursor)


def latest(query):
    data = rows("positions_current", query, "event_ts", 1)
    return data[0]["event_ts"] if data else None


def freshness(source, now, last, threshold):
    if last is None:
        return "AUCUNE DONNÉE"
    if source != "live":
        return source.upper()
    return "LIVE" if 0 <= now - last <= threshold else "RETARDÉ"


def summary(source, now):
    query = window() if source == "replay" else selection(source, now)
    if source == "replay" and "event_ts" in query:
        from dashboard.services.radar import aircraft

        snapshot = list(aircraft(rows("positions_history", query, MAP, 6000)).values())[:1200]
        counts = {name: db()[name].count_documents(query, maxTimeMS=4000)
                  for name in ("positions_history", "alerts", "predictions")}
        counts["positions_current"] = len(snapshot)
        for kind in ("surface", "upper"):
            counts[kind] = sum(bool(r.get(f"weather_{kind}_match")) for r in snapshot)
        last = snapshot[0]["event_ts"] if snapshot else None
        return freshness(source, now, last, 0), last, counts
    all_times = {**query, "event_ts": {"$lte": now}} if source == "live" else query
    last = latest(all_times)
    status = freshness(source, now, last, int(os.getenv("LIVE_MAX_AGE_S", "600")))
    counts = {name: db()[name].count_documents(query, maxTimeMS=4000)
              for name in ("positions_current", "positions_history", "alerts", "predictions")}
    for kind in ("surface", "upper"):
        counts[kind] = db().positions_current.count_documents(
            {**query, f"weather_{kind}_match": True}, maxTimeMS=4000)
    return status, last, counts


def report(name):
    if name == "live_e2e.json" and (ROOT / "reports/ec2_live_e2e.json").is_file():
        name = "ec2_live_e2e.json"
    try:
        obj = json.loads((ROOT / "reports" / name).read_text(encoding="utf-8"))
        return obj if isinstance(obj, dict) else {}
    except (ValueError, OSError):
        return {}


def gold_path():
    return ROOT / "data" / ("demo_gold_exports" if demo() else "gold_exports") / "ml_features"


@st.cache_data(max_entries=2, show_spinner=False)
def gold_cached(path, signature):
    columns = "event_date hour_utc icao24 grid_id weather_surface_match weather_upper_match altitude_m velocity_mps temperature_2m wind_speed_10m".split()
    dataset = ds.dataset(path, format="parquet", exclude_invalid_files=True)
    columns.extend(k for k in ("latitude", "longitude", "on_ground", "event_ts") if k in dataset.schema.names)
    # Bound decoded data and cache size even when a larger export is mounted.
    table = dataset.head(300001, columns=columns, batch_size=16384, use_threads=False)
    frame = table.slice(0, 300000).to_pandas()
    frame.attrs["partial"] = len(table) > len(frame)
    return frame


def gold():
    path = gold_path()
    signature = sorted((p.name, p.stat().st_mtime_ns, p.stat().st_size) for p in path.glob("*.parquet"))
    frame = gold_cached(path, signature) if signature else pd.DataFrame()
    if mode() == "replay" and "replay_ts" in st.session_state and not frame.empty:
        if "event_ts" not in frame:
            raise ValueError("Horodatage absent du fichier Gold")
        frame = frame[frame.event_ts <= st.session_state["replay_ts"]].copy()
    return frame

