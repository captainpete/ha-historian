from datetime import datetime, timezone

from ha_historian.config import Settings
from ha_historian.db import number
from ha_historian.ha import chunks, parse_history, parse_statistics


def test_number():
    assert number("21.5") == 21.5
    assert number("-3") == -3.0
    assert number("unavailable") is None
    assert number("on") is None
    assert number("nan") is None
    assert number("inf") is None


def test_include_exclude():
    s = Settings("http://ha", "t", include=["sensor.*", "binary_sensor.door_*"], exclude=["sensor.*_battery"])
    assert s.wanted("sensor.kitchen_temperature")
    assert not s.wanted("sensor.kitchen_battery")
    assert s.wanted("binary_sensor.door_front")
    assert not s.wanted("light.kitchen")


def test_from_env_defaults():
    s = Settings.from_env({"HA_URL": "http://ha:8123/", "HA_TOKEN": "secret"})
    assert s.ha_url == "http://ha:8123"
    assert s.include == ["*"] and s.exclude == []
    assert s.statistics
    assert "secret" not in repr(s)


def test_parse_minimal_history():
    payload = [
        [
            {"entity_id": "sensor.a", "state": "1", "attributes": {}, "last_changed": "2026-01-01T00:00:00+00:00",
             "last_updated": "2026-01-01T00:00:00+00:00"},
            {"state": "2", "last_changed": "2026-01-01T00:05:00.123456+00:00"},
        ],
        [],
        [{"entity_id": "sensor.b", "state": "x", "last_changed": "2026-01-01T01:00:00+00:00"}],
    ]
    rows = parse_history(payload)
    assert [(r.entity_id, r.state) for r in rows] == [("sensor.a", "1"), ("sensor.a", "2"), ("sensor.b", "x")]
    assert rows[1].ts == datetime(2026, 1, 1, 0, 5, 0, 123456, tzinfo=timezone.utc)


def test_parse_statistics():
    rows = parse_statistics({"sensor.a": [{"start": 1704067200000, "end": 1704070800000, "mean": 1.5}]})
    assert rows == [("sensor.a", datetime(2024, 1, 1, tzinfo=timezone.utc), {"start": 1704067200000,
                                                                             "end": 1704070800000, "mean": 1.5})]


def test_chunks():
    assert list(chunks(range(5), 2)) == [[0, 1], [2, 3], [4]]
