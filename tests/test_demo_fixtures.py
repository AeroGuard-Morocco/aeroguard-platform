from demo.fixtures import make_sample


def test_generated_data_is_explicitly_synthetic():
    data = make_sample(now_ts=1760000000, aircraft=18)
    assert len(data["positions_current"]) == 18
    assert len(data["positions_history"]) == 90
    assert len(data["alerts"]) == 2
    for collection, rows in data.items():
        assert len({r["_id"] for r in rows}) == len(rows), collection
        for r in rows:
            assert r["source"] == "synthetic_demo_only"
            assert r["mode"] == "demo"
            assert 32 < r["latitude"] < 36
            assert -9 < r["longitude"] < -5
            assert r["event_ts"] <= 1760000000
            assert r["model_status"] == "synthetic_preview_not_trained"


def test_reject_absurd_aircraft_sizes():
    import pytest
    with pytest.raises(ValueError):
        make_sample(aircraft=0)
    with pytest.raises(ValueError):
        make_sample(aircraft=1000)
