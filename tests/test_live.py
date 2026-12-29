from dashboard.freshness import selection
from streaming.mongo_sink import store_record
import mongomock
import pytest


def test_live_window():
    db = mongomock.MongoClient().test
    for ts in (399, 400, 1000, 1001):
        db.rows.insert_one(dict(mode="live", source="opensky", event_ts=ts))
    db.rows.insert_one(dict(mode="live", source="synthetic", event_ts=500))
    assert [r["event_ts"] for r in db.rows.find(selection("live", 1000))] == [400, 1000]
    assert selection("replay", 1000) == {"mode": "replay"}


def test_repeated_replay():
    db = mongomock.MongoClient().test
    row = dict(event_ts=1, event_id="x", icao24="abcdef", mode="replay",
               alert_flag=True, predicted_velocity_mps=250)
    for _ in range(2):
        store_record(db, row)
    for name in ("alerts", "predictions", "positions_history", "positions_current"):
        assert db[name].count_documents({}) == 1
    store_record(db, dict(row, event_id="older", event_ts=0))
    assert db.positions_current.find_one()["event_ts"] == 1
    with pytest.raises(ValueError):
        store_record(db, dict(row, mode="live", source="synthetic"))
