from datetime import datetime, timezone

import pytest

from scripts import check_recovery
from scripts.audit_live_session import reconcile


def test_duplicate_publication_and_kafka_redelivery():
    cycles = [dict(cycle=0, ids=["a"], ts=10), dict(cycle=1, ids=["a", "b"], ts=130)]
    a, b = [dict(event_id=k, icao24="abc123", written_at=datetime.fromtimestamp(t, timezone.utc))
            for k, t in [("a", 11), ("b", 132)]]
    b.update(alert_flag=True, predicted_velocity_mps=0)
    result = reconcile(cycles, [a, a, b], [a, b, b], [a, b], {"b"}, {"b"})
    assert result["passed"] and result["published"] == 3 and result["unique"] == 2
    assert result["publish_to_mongo"]["median_s"] == 1.5
    assert result["by_cycle"][1]["new"] == 1
    broken = reconcile(cycles, [a, b], [b], [b, b], set(), set())
    assert not broken["passed"]
    assert broken["errors"] == dict(missing_raw=0, missing_scored=1, missing_history=1,
                                     duplicate_history=1, prediction_mismatch=1, alert_mismatch=1)
    assert not reconcile([], [], [], [], set(), set())["passed"]


def test_recovery_requires_dedicated_cluster(monkeypatch):
    job = dict(jid="a", name="AeroGuard Kafka-Weather-ML-Flink", state="RUNNING")
    jobs = [job, dict(job, state="FAILED")]
    monkeypatch.setattr(check_recovery, "read", lambda _: {"jobs": jobs})
    assert check_recovery.dedicated_job() == "a"
    jobs.append(dict(job, name="other"))
    with pytest.raises(RuntimeError):
        check_recovery.dedicated_job()


def test_session_cadence_and_weather_rollover(tmp_path, monkeypatch):
    import json
    import sys
    from types import SimpleNamespace
    from scripts import live_session as live

    clock = [3300.0]
    calls = []
    def sleep(seconds):
        clock[0] += seconds

    def flights():
        calls.append(clock[0])
        return [{"icao24": "abcd12", "event_id": str(clock[0])}]

    monkeypatch.setattr(live, "time", SimpleNamespace(
        time=lambda: clock[0], monotonic=lambda: clock[0], sleep=sleep))
    folder = tmp_path / "run"
    monkeypatch.setattr(sys, "argv", ["test", "--folder", str(folder)])
    for name in ("OPENSKY_CLIENT_ID", "OPENSKY_CLIENT_SECRET"):
        monkeypatch.setenv(name, "fake")
    monkeypatch.setattr(live, "Producer", lambda _: None)
    monkeypatch.setattr(live, "Delivery", lambda _: SimpleNamespace(send=lambda *args: None, confirm=lambda: None))
    monkeypatch.setattr(live, "get_flights", flights)
    monkeypatch.setattr(live, "fetch_weather", lambda: [{"grid_id": "32:-7"}])
    live.main()
    assert calls == list(range(3300, 4200, 120))
    assert clock[0] == 4200
    records = [json.loads(line) for line in (folder / "cycles.jsonl").read_text().splitlines()]
    assert [r["ts"] for r in records if "weather" in r] == [3300, 3601]
