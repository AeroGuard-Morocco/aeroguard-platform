import json
from types import SimpleNamespace

import pytest

from replay.simulator import events, replay, routes


def test_order_keys_and_versions(tmp_path):
    def obs(hour):
        return dict(source="open_meteo", mode="replay", weather_hour=hour, grid_id="34:-7")

    flight = dict(source="adsbexchange", mode="replay", event_ts=0, event_id="a" * 64,
                  icao24="004abc")
    inputs = {}
    for name, rows in {"aviation": [flight], "weather": [obs("1970-01-01T01"),
                                                         obs("1970-01-01T00")]}.items():
        path = tmp_path / name
        path.write_text("".join(json.dumps(r) + "\n" for r in rows))
        inputs[name] = {"input_path": path, "source": rows[0]["source"]}
    stream = list(events(inputs, routes()))
    assert [(ts, key) for ts, _, key, _ in stream] == [(0, "34:-7"), (0, "004abc"), (3600, "34:-7")]
    assert json.loads(stream[1][3]) == flight
    assert len(json.loads(stream[0][3])["weather_version_id"]) == 64
    assert replay(stream) == {"weather.hourly.raw": 2, "aviation.flights.replay": 1}
    (tmp_path / "aviation").write_text(json.dumps(dict(flight, mode="live")))
    with pytest.raises(ValueError, match="ligne 1"):
        list(events(inputs, routes()))


class Producer:
    def __init__(self, error=None, remaining=0):
        self.error = error
        self.remaining = remaining
        self.full = True

    def produce(self, topic, key, value, on_delivery):
        if self.full:
            self.full = False
            raise BufferError()
        on_delivery(self.error, SimpleNamespace(topic=lambda: topic))

    def poll(self, delay):
        pass

    def flush(self, timeout):
        return self.remaining


def test_speed_and_queue():
    waits = []
    stream = [(ts, "t", "key", b"{}") for ts in (0, 10, 1000)]
    counts = replay(stream, Producer(), speed=10, max_wait=2, clock=lambda: sum(waits),
                    sleep=waits.append)
    assert counts == {"t": 3}
    assert waits == [1, 2]


@pytest.mark.parametrize("producer", [Producer(error="failed"), Producer(remaining=1)])
def test_failed_delivery(producer):
    with pytest.raises(RuntimeError):
        replay([(0, "t", "key", b"{}")], producer)


def test_validation_checks_identity_order_and_content():
    from validate_replay import verify_rows

    def position(event_id, latitude=34):
        return (b"004abc", json.dumps(dict(source="adsbexchange", event_id=event_id,
                                          latitude=latitude)).encode())

    rows = [position("a"), position("b")]
    assert verify_rows("aviation", rows, rows)["distinct"] == 2
    with pytest.raises(ValueError, match="doublons = 1"):
        verify_rows("aviation", rows, [rows[0], position("a", 35)])
    for invalid in [rows[:1], rows[::-1], [rows[0], position("b", 35)]]:
        with pytest.raises(ValueError):
            verify_rows("aviation", rows, invalid)


def test_validation_counts_weather_versions_per_cell():
    from validate_replay import verify_rows

    rows = [(b"34:-7", json.dumps({"weather_version_id": v}).encode()) for v in ("a", "b")]
    assert verify_rows("weather", rows, rows)["duplicates"] == 0
    with pytest.raises(ValueError, match="doublons = 1"):
        verify_rows("weather", rows, [rows[1], rows[1]])
