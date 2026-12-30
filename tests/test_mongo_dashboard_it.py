"""Optional component test with historical ADS-B, isolated from the Flink sink."""
import json
import os
from pathlib import Path

import pytest


@pytest.mark.skipif(os.getenv("RUN_MONGO_IT") != "1", reason="requires local historical files and Mongo")
def test_history_dashboard(monkeypatch):
    from pymongo import MongoClient
    from streamlit.testing.v1 import AppTest
    from scripts.check_replay import inspect
    from streaming.mongo_sink import store_record
    from streaming.scoring_core import enrich_event, grid_id, score_flight, utc_hour

    monkeypatch.setenv("MONGO_DATABASE", "aeroguard_test_replay")
    monkeypatch.setenv("AEROGUARD_DEMO", "0")
    with Path("data/weather/replay.jsonl").open() as stream:
        weather = {(x["grid_id"], x["weather_hour"][:13]): x for x in map(json.loads, stream)}
    with Path("data/raw/history_normalized.jsonl").open() as stream:
        rows = [json.loads(next(stream)) for _ in range(100)]
    with MongoClient(os.environ["MONGO_URI"], serverSelectionTimeoutMS=5000) as client:
        db = client.aeroguard_test_replay
        for _ in range(2):
            previous = {}
            for x in rows:
                key = grid_id(x["latitude"], x["longitude"]), utc_hour(x["event_ts"])
                record = score_flight(enrich_event(x, weather.get(key)), previous.get(x["icao24"]))
                previous[x["icao24"]] = x
                store_record(db, record)
        events = {"replay:" + x["event_id"]: x for x in rows}
        result = inspect(db, events)
        assert result["passed"], result
        assert result["history"] == len(events)
        assert result["weather_matches"] > 0
        app = AppTest.from_file("dashboard/app.py", default_timeout=40).run()
        assert not app.exception and not app.dataframe
        app.radio[0].set_value("replay").run()
        app.switch_page("views/flights.py").run()
        assert not app.exception and app.get("plotly_chart")
        assert set(app.dataframe[0].value.icao24) == set(db.positions_current.distinct("icao24"))
