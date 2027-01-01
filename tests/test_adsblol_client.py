import math
from pathlib import Path

import pytest
import requests

from producers import adsblol_client as api
from streaming.contracts import validate
from streaming.scoring_core import ModelBundle, enrich_event, score_flight

AC = dict(hex="ABC012", flight=" RAM1 ", lat=33.5, lon=-7, seen_pos=2.5,
          alt_baro=30000, alt_geom=31000, gs=360, baro_rate=-1000, track=359)


def rows(**changes):
    return list(api.normalize({"now": 1700000000500, "ac": [dict(AC, **changes)]}))


def test_contract():
    x, = rows()
    validate(x)
    assert set(x) == set("event_id event_ts icao24 callsign latitude longitude altitude_m "
                         "geo_altitude_m velocity_mps vertical_rate_mps heading_deg on_ground mode source".split())
    assert (x["event_ts"], x["icao24"], x["callsign"]) == (1699999998, "abc012", "RAM1")
    assert x["source"] == "adsb.lol"
    assert x["altitude_m"] == 9144
    assert x["geo_altitude_m"] == pytest.approx(9448.8)
    assert x["velocity_mps"] == pytest.approx(185.2)
    assert x["vertical_rate_mps"] == pytest.approx(-5.08)
    assert rows(alt_baro="ground")[0]["on_ground"]
    assert rows(gs=None)[0]["velocity_mps"] is None
    assert rows(lat=32, lon=-5)
    assert api.MIN_INTERVAL * 500 >= 86400


@pytest.mark.parametrize("change", [dict(hex="~abc123"), dict(hex="XYZ"), dict(lat=None),
                                    dict(lon=-9.1), dict(lat=36.1), dict(seen_pos=None),
                                    dict(seen_pos=-1), dict(seen_pos=601)])
def test_invalid(change):
    assert not rows(**change)


@pytest.mark.parametrize("status,minimum", [(403, 86400), (429, 3600), (503, 480)])
def test_backoff(tmp_path, monkeypatch, status, minimum):
    monkeypatch.setenv("ADSB_STATE_DIR", str(tmp_path))
    response = requests.Response()
    response.status_code = status
    response.headers["Retry-After"] = "600"
    monkeypatch.setattr(api.requests, "get", lambda *a, **kw: response)
    start = api.time.time()
    with pytest.raises(requests.HTTPError):
        api.get_flights(once=True)
    assert float((tmp_path / "next").read_text()) >= start + max(600, minimum)
    with pytest.raises(RuntimeError):
        api.get_flights(once=True)


def test_weather_and_rules():
    row = enrich_event(rows(baro_rate=5000)[0], {"temperature_2m": 20})
    assert row["weather_surface_match"]
    assert "VERTICAL_RATE_REVIEW" in score_flight(row)["rules_triggered"]


def test_features():
    row = enrich_event(rows()[0], None)
    previous = dict(row, event_ts=row["event_ts"] - 240)
    assert score_flight(row, previous)["dt_prev_s"] == 240
    assert score_flight(row, dict(previous, source="opensky"))["dt_prev_s"] is None
    assert score_flight(row, dict(previous, event_ts=row["event_ts"] - 480))["dt_prev_s"] is None


@pytest.mark.skipif(not Path("ml/models/model_bundle.json").is_file()
                    or not Path("ml/models/isoforest_A.joblib").is_file()
                    or Path("ml/models/isoforest_A.joblib").stat().st_size < 500,
                    reason="local model artifacts required")
def test_local_models():
    row = enrich_event(rows()[0], None)
    previous = dict(row, event_ts=row["event_ts"] - 240, altitude_m=9000)
    scored = score_flight(row, previous, ModelBundle("ml/models"))
    for key in ("predicted_velocity_mps", "predicted_altitude_m", "anomaly_score"):
        assert math.isfinite(scored[key])


def test_timeout_and_recovery(monkeypatch, tmp_path):
    from types import SimpleNamespace
    clock = [1700000000.]
    monkeypatch.setenv("ADSB_STATE_DIR", str(tmp_path))
    monkeypatch.setattr(api, "time", SimpleNamespace(
        time=lambda: clock[0], sleep=lambda delay: clock.__setitem__(0, clock[0] + delay)))
    times = []

    def fetch(url, **kwargs):
        times.append(clock[0])
        assert not kwargs["allow_redirects"]
        if len(times) == 1:
            raise requests.Timeout
        return SimpleNamespace(status_code=200, json=lambda: {"now": clock[0], "ac": [AC]})

    monkeypatch.setattr(api.requests, "get", fetch)
    assert len(api.get_flights()) == 1
    assert times[1] - times[0] == 360


def test_recent_sources_and_mongo():
    import mongomock
    from streaming.mongo_sink import store_record
    from dashboard.freshness import selection
    db = mongomock.MongoClient().test
    x, = rows()
    record = score_flight(enrich_event(x, None))
    store_record(db, record)
    store_record(db, record)
    assert db.positions_history.count_documents({}) == 1
    assert db.positions_current.find_one(selection("live", x["event_ts"]))["source"] == "adsb.lol"
    for offset in (-1, 601):
        assert not db.positions_current.find_one(selection("live", x["event_ts"] + offset))


@pytest.mark.parametrize("provider", ["adsb.lol", "opensky"])
def test_kafka_routing(provider, monkeypatch):
    import json
    from unittest.mock import Mock
    from producers import flight_producer, opensky_client
    broker = Mock()
    broker.flush.return_value = 0
    monkeypatch.setattr(flight_producer, "Producer", lambda config: broker)
    monkeypatch.setenv("FLIGHT_PROVIDER", provider)
    monkeypatch.setenv("FLIGHT_INTERVAL_S", "240")
    monkeypatch.setattr("sys.argv", ["producer", "--once"])
    client = api if provider == "adsb.lol" else opensky_client
    monkeypatch.setattr(client, "get_flights", lambda *args: rows())
    flight_producer.main()
    call = broker.produce.call_args
    assert call.args == ("aviation.flights.raw",)
    assert call.kwargs["key"] == "abc012"
    assert json.loads(call.kwargs["value"])["source"] == provider


def test_national_coverage():
    from producers.coverage_area import OUTLINE
    from producers.opensky_client import normalize
    for lat, lon in [(35.76, -5.81), (34.68, -1.91), (27.15, -13.2),
                     (23.72, -15.96), (20.84, -17.08), OUTLINE[0]]:
        assert rows(lat=lat, lon=lon)
        state = ["abc123", "RAM1", "", 123, None, lon, lat] + [None] * 10
        assert normalize({"states": [state]})
    for lat, lon in [(28, -15), (23, -8), (34, -7), (35, -1.2)]:
        assert not rows(lat=lat, lon=lon)
    for lat, lon in OUTLINE:
        assert min(math.hypot(60.2 * (lat - y), 56.5 * (lon - x))
                   for y, x in api.CENTERS) < api.RADIUS_NM


def test_sector_rotation(tmp_path, monkeypatch):
    from unittest.mock import Mock
    monkeypatch.setenv("ADSB_STATE_DIR", str(tmp_path))
    response = Mock(status_code=200)
    response.json.return_value = {"now": 1700000000, "ac": [AC]}
    fetch = Mock(return_value=response)
    monkeypatch.setattr(api.requests, "get", fetch)
    for _ in range(4):
        assert api.get_flights(once=True)
        (tmp_path / "next").unlink()
    urls = [call.args[0] for call in fetch.call_args_list]
    assert len(set(urls[:3])) == 3 and urls[0] == urls[3]


def test_flyitaly(tmp_path, monkeypatch):
    from unittest.mock import Mock
    monkeypatch.setenv("ADSB_STATE_DIR", str(tmp_path))
    monkeypatch.setenv("FLYITALYADSB_API_KEY", "test-token")
    response = Mock(status_code=200)
    response.json.return_value = {"now": 1700000000, "ac": [AC]}
    fetch = Mock(return_value=response)
    monkeypatch.setattr(api.requests, "get", fetch)
    row, = api.get_flights(10, once=True, flyitaly=True)
    validate(row)
    assert row["source"] == "flyitalyadsb"
    assert fetch.call_args.args[0] == "https://api.flyitalyadsb.com/v2/lat/32.7/lon/-5/dist/500"
    assert fetch.call_args.kwargs["headers"] == {"X-Api-Key": "test-token"}
    assert not fetch.call_args.kwargs["allow_redirects"]
    assert 31 * 86400 / api.FLY_INTERVAL <= 300000
    with pytest.raises(RuntimeError, match="Quota"):
        api.get_flights(10, once=True, flyitaly=True)
