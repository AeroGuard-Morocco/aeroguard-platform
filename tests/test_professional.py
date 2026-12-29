import json
from types import SimpleNamespace

import pytest

from dashboard.services.analysis import codes, explain, prediction_table
from producers.delivery import Delivery
from scripts.stream_health import topic_activity
from streaming.contracts import validate, valid_input


def test_delivery_failure_even_with_zero_pending():
    producer = SimpleNamespace(flush=lambda _: 0)
    delivery = Delivery(producer)
    delivery.callback(SimpleNamespace(code=lambda: 1), None)
    with pytest.raises(RuntimeError):
        delivery.confirm()


def test_contract_rejects_bad_source_and_incomplete_data():
    flight = dict(mode="live", source="opensky", icao24="abcd12", event_ts=100,
                  event_id="id", latitude=34, longitude=-6)
    validate(flight)
    for bad in ({"mode": "unknown"}, {"latitude": None}, {"event_ts": 0},
                {"velocity_mps": float("inf")}, {"source": "synthetic"}):
        assert not valid_input(json.dumps(dict(flight, **bad)))
    assert not valid_input("bad json")
    assert not valid_input(json.dumps({"mode": "live", "source": "open_meteo"}), True)


def test_topic_counts_exclude_future_stale_and_replay():
    flight = dict(mode="live", source="opensky", event_ts=999)
    topic = "aviation.flights.raw"
    stats = topic_activity({topic: [flight, dict(flight, mode="replay"),
                                    dict(flight, event_ts=1001), dict(flight, event_ts=100)]}, 1000)
    assert stats[topic] == {"sample_count": 2, "latest_ts": 999, "recent": 1}
    assert stats["aviation.flights.scored"]["recent"] == 0


def test_explanations_only_use_recorded_flags():
    assert codes({}) == []
    assert codes({"rules_triggered": ["TURN_RATE_REVIEW"], "anomaly_flag": True}) == [
        "TURN_RATE_REVIEW", "ML_STATISTICAL_OUTLIER"]
    assert "6 °/s" in explain("TURN_RATE_REVIEW")[1]
    assert "non documenté" in explain("unknown")[1]


def test_exact_target_and_same_aircraft():
    p = dict(icao24="a", event_ts=100, prediction_horizon_s=60, predicted_altitude_m=110)
    future = dict(icao24="a", event_ts=160, altitude_m=120)
    assert prediction_table([p], [future])[0]["error_altitude_m"] == -10
    assert prediction_table([p], [dict(future, icao24="b"), dict(future, event_ts=161)])[0]["error_altitude_m"] is None

