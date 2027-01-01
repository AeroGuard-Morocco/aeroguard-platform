from datetime import datetime, timezone

from pathlib import Path

import mongomock
import pytest
from streamlit.testing.v1 import AppTest

from dashboard.components.flight import marker, profile
from dashboard.services import data
from dashboard.services.radar import FT, KT, aircraft, coords, direction, lines, measure, segments


def observation(ts, **fields):
    base = dict(icao24="abc123", source="adsb", event_ts=ts, mode="replay", event_id=str(ts),
                callsign="TEST", latitude=34, longitude=-7, altitude_m=3048, velocity_mps=100)
    return {**base, **fields}


def test_units_gaps_missing():
    assert measure(3048, "ft", FT) == "10 000 ft"
    assert measure(1, "ft/min", FT*60) == "197 ft/min"
    assert measure(100, "kt", KT) == "194 kt"
    assert measure(None) == measure(float("nan")) == "Indisponible"
    assert marker(observation(1))["xy"] == [34, -7]
    assert direction(observation(1, heading_deg=360)) == 0
    assert direction(observation(1)) is None
    assert not coords(observation(1, longitude=181))
    assert not coords(observation(1, latitude=float("nan")))
    parts = segments([observation(i) for i in (200, 1, 5)], 180)
    assert len(parts) == 2 and lines(parts) == [[[34, -7], [34, -7]]]
    chart = profile(parts)
    assert chart.data[0].y[2] is None
    assert chart.data[1].yaxis == "y2" and chart.layout.hovermode == "x unified"
    assert "markers" in profile([[observation(1)]]).data[0].mode


def test_latest_before_filter_and_source_identity():
    records = [observation(1, alert_flag=True), observation(2, altitude_m=None),
               observation(1, source="other", weather_surface_match=True, alert_flag=True)]
    assert len(aircraft(records)) == 2
    assert list(aircraft(records, flagged=True)) == ["other:abc123"]
    assert list(aircraft(records, altitude=(0, 5000))) == ["other:abc123"]
    assert not aircraft(records, speed=(200, 400))
    assert list(aircraft(records, weather=True)) == ["other:abc123"]


@pytest.fixture
def replay(monkeypatch, tmp_path):
    db = mongomock.MongoClient().test
    monkeypatch.setattr(data, "db", lambda: db)
    monkeypatch.setattr(data, "ROOT", tmp_path)
    monkeypatch.setenv("AEROGUARD_DEMO", "0")
    start = 1700000000
    before = observation(start, alert_flag=False)
    future = observation(start+60, alert_flag=True, alert_type="SPEED_REVIEW", predicted_altitude_m=1234)
    db.positions_history.insert_many([before, future])
    for name in ["positions_current", "predictions", "alerts"]:
        db[name].insert_one(future.copy())
    app = AppTest.from_file(str(Path(__file__).resolve().parents[1] / "dashboard/app.py"), default_timeout=30).run()
    app.radio[0].set_value("replay").run()
    app.switch_page("views/flights.py").run()
    assert not app.exception
    return app, db, start


def test_cursor_filters_all_feeds(replay):
    app, db, start = replay
    assert app.metric[1].value == "1"
    app.slider(key="timeline").set_value(datetime.fromtimestamp(start, timezone.utc)).run()
    assert not app.exception
    assert app.metric[1].value == app.metric[2].value == "0"
    assert list(app.dataframe[0].value.event_ts) == [start]
    app.selectbox[0].select("abc123").run()
    assert app.session_state["selected_replay"] == "adsb:abc123"
    for view in ("predictions", "anomalies", "overview"):
        app.switch_page("views/"+view+".py").run()
        assert not app.exception and not app.dataframe
        if view == "overview":
            assert app.metric[2].value == app.metric[3].value == "0"
    app.radio[0].set_value("live").run()
    app.switch_page("views/flights.py").run()
    assert not app.exception and not app.dataframe
    assert not any(s.label == "Instant UTC" for s in app.slider)


def test_selection_never_transfers_to_other_source(replay):
    app, db, start = replay
    app.selectbox[0].select("abc123").run()
    db.positions_current.update_one({}, {"$set": {"source": "other"}})
    app.run()
    assert not app.exception and app.selectbox[0].value is None
    assert any("hors fenêtre" in w.value for w in app.warning)


def test_profile_vertical_and_weather_scope():
    from dashboard.components.flight import coverage
    points = [observation(100, vertical_rate_mps=1, weather_surface_match=True),
              observation(160, vertical_rate_mps=-2, weather_surface_match=False)]
    fig = profile([points])
    assert len(fig.data) == 3
    assert fig.data[2].y[0] == pytest.approx(60 / 0.3048)
    assert fig.layout.hovermode == "x unified"
    assert coverage(points, "surface") == 50
    assert coverage(points, "upper") is None
    assert not profile([[{"event_ts": 100}]]).data


def test_missing_image_fallback(monkeypatch):
    from dashboard.components import flight
    from pathlib import Path
    messages = []
    monkeypatch.setattr(Path, "is_file", lambda _: False)
    monkeypatch.setattr(flight.st, "caption", messages.append)
    flight.illustration()
    assert messages == ["Illustration indisponible"]


def test_replay_step_and_theme_keep_selection(replay):
    app, db, start = replay
    app.selectbox[0].select("abc123").run()
    app.button(key="theme").click().run()
    assert not app.exception and app.session_state["night"]
    assert app.session_state["selected_replay"] == "adsb:abc123"
    next(b for b in app.button if b.help == "Observation précédente").click().run()
    assert app.session_state["replay_ts"] == start
    next(b for b in app.button if b.help == "Observation suivante").click().run()
    assert app.session_state["replay_ts"] == start + 60
    app.button(key="dismiss").click().run()
    assert app.session_state["selected_replay"] is None
    assert app.selectbox[0].value is None


def test_segment_separation():
    from dashboard.services.radar import identity
    assert identity(observation(1, segment_id="A")) != identity(observation(1, segment_id="B"))


def test_gold_follows_cursor(tmp_path, monkeypatch):
    import pandas as pd
    from types import SimpleNamespace

    frame = pd.DataFrame({"event_ts": [1, 2, 3]})
    (tmp_path / "sample.parquet").touch()
    monkeypatch.setattr(data, "gold_path", lambda: tmp_path)
    monkeypatch.setattr(data, "gold_cached", lambda *_: frame)
    monkeypatch.setattr(data, "mode", lambda: "replay")
    monkeypatch.setattr(data, "st", SimpleNamespace(session_state={"replay_ts": 2}))
    assert data.gold().event_ts.tolist() == [1, 2]
    monkeypatch.setattr(data, "mode", lambda: "live")
    assert data.gold().event_ts.tolist() == [1, 2, 3]


def test_legacy_bookmark_returns_to_overview(replay):
    app, _, _ = replay
    app.switch_page("views/about.py").run()
    assert not app.exception
    assert app.metric[0].label == "Avions observés"
    assert "Architecture" not in [link.label for link in app.get("page_link")]
