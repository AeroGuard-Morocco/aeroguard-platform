import pytest

from scripts import benchmark_replay as bench


def test_benchmark_requires_isolation(monkeypatch):
    monkeypatch.setenv("AEROGUARD_BENCHMARK", "1")
    monkeypatch.setenv("MONGO_DATABASE", "aeroguard_morocco")
    with pytest.raises(SystemExit):
        bench.main()


def test_metrics_include_drain_and_missing_records():
    sent = {"a": 10, "b": 11, "c": 12}
    written = {"a": 11, "b": 14}
    result = bench.metrics(sent, written, started=10, published=12, finished=15)
    assert result == dict(input_s=2, elapsed_s=5, drain_s=3, rows_per_s=0.4,
                          pending_at_flush=2, median_s=2, p95_s=3, max_s=3)


def test_missing_rows_never_pass(monkeypatch):
    from types import SimpleNamespace

    class History:
        def count_documents(self, query):
            return 1

        def find(self, query, fields):
            return []

    db = SimpleNamespace(positions_history=History())
    delivery = SimpleNamespace(send=lambda *args: None, confirm=lambda: None)
    monkeypatch.setattr(bench, "wait_for_replay", lambda *args: {"passed": False})
    with pytest.raises(RuntimeError):
        bench.run_stage(db, delivery, "test", [{"event_id": "a", "icao24": "b"}], 0)
