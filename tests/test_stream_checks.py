from types import SimpleNamespace

from scripts.check_replay import inspect
from scripts.stream_health import running_aeroguard_jobs


def test_replay_waits_for_sink_and_stops_at_timeout(monkeypatch):
    from scripts import check_replay

    reports = iter([False, True, False])
    delays = []
    monkeypatch.setattr(check_replay, "inspect", lambda *_: {"passed": next(reports)})
    monkeypatch.setattr(check_replay.time, "sleep", delays.append)
    assert check_replay.wait_for_replay(None, {"id": {}}, 10)["passed"]
    assert not check_replay.wait_for_replay(None, {"id": {}}, 0)["passed"]
    assert delays == [2]


def test_only_running_aeroguard_jobs_count():
    job = {"name": "AeroGuard Kafka-Weather-ML-Flink", "state": "RUNNING"}
    other = [dict(job, state="FAILED"), dict(job, name="unrelated")]
    assert not running_aeroguard_jobs(other)
    assert len(running_aeroguard_jobs([job, job, *other])) == 2


class Collection(list):
    def find(self, query):
        return [r for r in self if r["_id"] in query["_id"]["$in"] and r["mode"] == query["mode"]]

    def distinct(self, field, query):
        return [r[field] for r in self.find(query)]


def test_check_replay_detects_stale_current_and_missing_output():
    row = dict(_id="replay:x", mode="replay", icao24="a", event_ts=10,
               alert_flag=True, predicted_velocity_mps=0)
    expected = {row["_id"]: row}
    db = SimpleNamespace(positions_history=Collection([row]),
                         positions_current=Collection([dict(row, _id="replay:a")]),
                         predictions=Collection([row]), alerts=Collection([row]))
    assert inspect(db, expected)["passed"]
    assert not inspect(db, {})["passed"]
    db.positions_current[0]["event_ts"] = 9
    db.predictions.clear()
    db.alerts.clear()
    report = inspect(db, expected)
    assert not report["passed"]
    assert sum(report["errors"].values()) == 3
