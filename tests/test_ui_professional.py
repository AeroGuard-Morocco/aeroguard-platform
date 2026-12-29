"""AppTest runs without network access or OpenSky credentials."""
import time

import mongomock
import pytest
from pymongo.errors import ServerSelectionTimeoutError
from streamlit.testing.v1 import AppTest

from dashboard.services import data
from demo.fixtures import make_sample


@pytest.fixture
def db(monkeypatch, tmp_path):
    store = mongomock.MongoClient().test
    monkeypatch.setattr(data, "ROOT", tmp_path)
    monkeypatch.setattr(data, "db", lambda: store)
    monkeypatch.setenv("AEROGUARD_DEMO", "0")
    monkeypatch.setenv("LIVE_MAX_AGE_S", "600")
    for name in ("OPENSKY_CLIENT_ID", "OPENSKY_CLIENT_SECRET"):
        monkeypatch.delenv(name, raising=False)
    return store


def open_app():
    return AppTest.from_file("dashboard/app.py", default_timeout=30).run()


def test_no_data_and_expired(db):
    app = open_app()
    assert not app.exception and app.metric[0].value == "0"
    assert any("AUCUNE DONNÉE" in x.value for x in app.markdown)
    db.positions_current.insert_one({"mode": "live", "event_ts": int(time.time())-700, "source": "opensky"})
    app.run()
    assert app.metric[0].value == "0" and any("RETARDÉ" in x.value for x in app.markdown)
    app.switch_page("views/flights.py").run()
    assert not app.exception and not app.get("plotly_chart")


def test_offline_service(db, monkeypatch):
    def offline():
        raise ServerSelectionTimeoutError("private-error")
    monkeypatch.setattr(data, "db", offline)
    app = open_app()
    assert not app.exception and "SERVICE INDISPONIBLE" in app.error[0].value
    assert "private-error" not in app.error[0].value


def test_recent_no_model_and_filters(db):
    # Synthetic input remains in the in-memory Mongo mock only.
    for i in range(2):
        db.positions_current.insert_one(dict(icao24=f"abcde{i}", callsign=f"TEST{i}", source="opensky",
            event_ts=int(time.time())-30, mode="live", latitude=34, longitude=-7,
            alert_flag=i == 1, model_status="not_trained"))
    app = open_app()
    assert app.metric[0].value == "2"
    app.switch_page("views/flights.py").run()
    assert not app.exception and len(app.dataframe[0].value) == 2
    app.checkbox[0].check().run()
    assert list(app.dataframe[0].value.icao24) == ["abcde1"]
    app.selectbox[0].select("abcde1").run()
    assert not app.exception and app.selectbox[0].value == "abcde1"
    app.run()
    assert app.checkbox[0].value and app.selectbox[0].value == "abcde1"
    app.switch_page("views/predictions.py").run()
    assert not app.exception and any("Aucune prédiction" in x.value for x in app.info)


def test_demo_navigation(db, monkeypatch):
    monkeypatch.setenv("AEROGUARD_DEMO", "1")
    for name, rows in make_sample().items():
        db[name].insert_many(rows)
    app = open_app()
    assert app.radio[0].options == ["DEMO"]
    for view in ("flights", "anomalies", "predictions", "historical", "monitoring", "about", "overview"):
        app.switch_page(f"views/{view}.py").run()
        assert not app.exception, view
        assert any("synthétiques" in w.value for w in app.warning)
        if view == "anomalies":
            assert app.get("download_button") and app.dataframe
        if view == "historical":
            assert app.info

