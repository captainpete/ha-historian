"""End-to-end against a fake Home Assistant and a real PostgreSQL.

Set HA_HISTORIAN_TEST_DATABASE to a libpq connection string; each test runs in a throwaway schema.
"""

import os
import uuid
from datetime import datetime, timedelta, timezone

import psycopg
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from ha_historian import collector, db
from ha_historian.config import Settings

CONNINFO = os.environ.get("HA_HISTORIAN_TEST_DATABASE")
pytestmark = pytest.mark.skipif(not CONNINFO, reason="HA_HISTORIAN_TEST_DATABASE not set")

NOW = datetime.now(timezone.utc).replace(microsecond=0)
HOUR = timedelta(hours=1)


class FakeHA:
    """Serves /api/states, /api/history/period and the websocket statistics commands from in-memory data."""

    def __init__(self):
        self.states = {"sensor.room_temperature": "°C", "sensor.room_humidity": "%", "light.room": None}
        self.history: list[tuple[str, datetime, str]] = []
        self.stats: dict[str, list[dict]] = {}
        self.down = False
        app = web.Application()
        app.router.add_get("/api/states", self.get_states)
        app.router.add_get("/api/history/period/{start}", self.get_history)
        app.router.add_get("/api/websocket", self.websocket)
        self.server = TestServer(app)

    def check(self, request):
        if self.down:
            raise web.HTTPServiceUnavailable()
        assert request.headers["Authorization"] == "Bearer token"

    async def get_states(self, request):
        self.check(request)
        return web.json_response([
            {"entity_id": e, "state": "1", "attributes": {"unit_of_measurement": u} if u else {}}
            for e, u in self.states.items()
        ])

    async def get_history(self, request):
        """Like Home Assistant's minimal_response history: each series starts with the state at `start`
        (stamped `start`), then only rows whose state differs from the previous one. With skip_initial_state
        it would instead start with the first row in the window, whatever its state; the client must not ask."""
        self.check(request)
        start = datetime.fromisoformat(request.match_info["start"])
        end = datetime.fromisoformat(request.query["end_time"])  # the client must always send it
        assert "minimal_response" in request.query and "skip_initial_state" not in request.query
        out = []
        for eid in request.query["filter_entity_id"].split(","):
            rows = sorted((t, s) for e, t, s in self.history if e == eid)
            before = [s for t, s in rows if t <= start]
            series, prev = [], None
            if before:
                prev = before[-1]
                series.append((start, prev))
            for t, s in rows:
                if start < t <= end and s != prev:
                    series.append((t, s))
                    prev = s
            if series:
                t0, s0 = series[0]
                out.append([{"entity_id": eid, "state": s0, "attributes": {}, "last_changed": t0.isoformat(),
                             "last_updated": t0.isoformat()}]
                           + [{"state": s, "last_changed": t.isoformat()} for t, s in series[1:]])
        return web.json_response(out)

    async def websocket(self, request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.send_json({"type": "auth_required"})
        assert (await ws.receive_json())["access_token"] == "token"
        await ws.send_json({"type": "auth_ok"})
        async for msg in ws:
            m = msg.json()
            if m["type"] == "recorder/list_statistic_ids":
                result = [{"statistic_id": s, "source": "recorder", "has_mean": True, "has_sum": False,
                           "statistics_unit_of_measurement": "°C"} for s in self.stats]
            else:
                start = datetime.fromisoformat(m["start_time"]).timestamp() * 1000
                end = datetime.fromisoformat(m["end_time"]).timestamp() * 1000
                result = {}
                for sid in m["statistic_ids"]:
                    rows = [r for r in self.stats.get(sid, []) if start <= r["start"] < end]
                    if m["period"] == "month":
                        rows = rows[:1]
                    if rows:
                        result[sid] = rows
            await ws.send_json({"id": m["id"], "type": "result", "success": True, "result": result})
        return ws


@pytest.fixture
async def fake():
    ha = FakeHA()
    await ha.server.start_server()
    yield ha
    await ha.server.close()


@pytest.fixture
def schema():
    name = "test_" + uuid.uuid4().hex[:12]
    with psycopg.connect(CONNINFO, autocommit=True) as conn:
        conn.execute(f"CREATE SCHEMA {name}")
        yield name
        conn.execute(f"DROP SCHEMA {name} CASCADE")


def settings(fake, schema, **kw):
    url = str(fake.server.make_url("")).rstrip("/")
    return Settings(url, "token", database=f"{CONNINFO} options='-c search_path={schema}'", **kw)


def query(schema, sql):
    with psycopg.connect(CONNINFO, options=f"-c search_path={schema}") as conn:
        return conn.execute(sql).fetchall()


async def test_backfill_then_resync_is_idempotent(fake, schema):
    for i in range(48):
        fake.history.append(("sensor.room_temperature", NOW - (48 - i) * HOUR, str(20 + i / 10)))
    fake.history.append(("sensor.room_temperature", NOW - 30 * HOUR + timedelta(minutes=30), "unavailable"))
    fake.history.append(("light.room", NOW - 5 * HOUR, "on"))
    s = settings(fake, schema, backfill_days=3)
    await collector.migrate(s)
    await collector.sync_once(s)
    await collector.sync_once(s)  # overlap re-reads rows; none may be stored twice
    assert query(schema, "SELECT count(*), count(value) FROM state") == [(50, 48)]
    assert query(schema, "SELECT state, value FROM states WHERE entity_id = 'light.room'") == [("on", None)]
    assert query(schema, "SELECT unit FROM entity WHERE entity_id = 'sensor.room_temperature'") == [("°C",)]


async def test_gap_after_outage_is_filled(fake, schema):
    s = settings(fake, schema, backfill_days=1, statistics=False)
    await collector.migrate(s)
    await collector.sync_once(s)
    # The collector was away for two days; Home Assistant kept recording.
    with psycopg.connect(s.database, autocommit=True) as conn:
        conn.execute("UPDATE sync_state SET watermark = %s", (NOW - 2 * 24 * HOUR,))
    for i in range(40):
        fake.history.append(("sensor.room_humidity", NOW - 47 * HOUR + i * HOUR, str(50 + i)))
    fake.down = True
    with pytest.raises(Exception):
        await collector.sync_once(s)
    fake.down = False
    await collector.sync_once(s)
    assert query(schema, "SELECT count(*) FROM state") == [(40,)]


async def test_late_rows_inside_overlap_are_picked_up(fake, schema):
    s = settings(fake, schema, backfill_days=1, statistics=False, overlap=600)
    await collector.migrate(s)
    await collector.sync_once(s)
    # A row the recorder committed after the last pass, timestamped before that pass ran.
    fake.history.append(("sensor.room_temperature", NOW - timedelta(seconds=5), "21.0"))
    await collector.sync_once(s)
    assert query(schema, "SELECT count(*) FROM state") == [(1,)]


async def test_no_repeats_at_window_boundaries(fake, schema):
    # An update that did not change the state (an attribute change, or a state restored after a restart).
    fake.history += [("sensor.room_temperature", NOW - 5 * HOUR, "20"),
                     ("sensor.room_temperature", NOW - 3 * HOUR, "20"),
                     ("sensor.room_temperature", NOW - 1 * HOUR, "21")]
    s = settings(fake, schema, backfill_days=1, statistics=False)
    await collector.migrate(s)
    await collector.sync_once(s)
    # Start the next window between the first two rows, so the repeat is the first row inside it.
    with psycopg.connect(s.database, autocommit=True) as conn:
        conn.execute("UPDATE sync_state SET watermark = %s", (NOW - 4 * HOUR,))
    await collector.sync_once(s)
    assert query(schema, "SELECT state FROM state ORDER BY ts") == [("20",), ("21",)]


async def test_state_older_than_history_is_seeded(fake, schema):
    # Unchanged since before the backfill starts: Home Assistant knows the state but reports no change.
    fake.history.append(("sensor.room_temperature", NOW - 72 * HOUR, "19.5"))
    s = settings(fake, schema, backfill_days=1, statistics=False)
    await collector.migrate(s)
    await collector.sync_once(s)
    await collector.sync_once(s)
    rows = query(schema, "SELECT ts, state FROM state")
    assert len(rows) == 1 and rows[0][1] == "19.5"
    assert NOW - 25 * HOUR < rows[0][0] < NOW - 23 * HOUR  # stamped at the start of the backfill


async def test_migration_2_removes_stored_repeats(fake, schema):
    s = settings(fake, schema)
    with psycopg.connect(s.database, autocommit=True) as conn:
        conn.execute("CREATE TABLE schema_version (version integer NOT NULL)")
        conn.execute(db.MIGRATIONS[0])
        conn.execute("INSERT INTO schema_version VALUES (1)")
        conn.execute("INSERT INTO entity (entity_id) VALUES ('sensor.a'), ('sensor.b')")
        for i, (e, st) in enumerate([("sensor.a", "1"), ("sensor.a", "1"), ("sensor.a", "2"), ("sensor.a", "1"),
                                     ("sensor.b", "1"), ("sensor.b", "1")]):
            conn.execute("INSERT INTO state SELECT id, %s, %s, NULL FROM entity WHERE entity_id = %s",
                         (NOW + i * HOUR, st, e))
    await collector.migrate(s)
    assert query(schema, "SELECT entity, state FROM state ORDER BY ts") == [(1, "1"), (1, "2"), (1, "1"), (2, "1")]


async def test_hourly_statistics(fake, schema):
    base = datetime(2024, 1, 1, tzinfo=timezone.utc)
    fake.stats["sensor.room_temperature"] = [
        {"start": (base + i * HOUR).timestamp() * 1000, "mean": 20.0 + i, "min": 19.0, "max": 25.0}
        for i in range(24 * 40)
    ]
    s = settings(fake, schema, backfill_days=1)
    await collector.migrate(s)
    await collector.sync_once(s)
    await collector.sync_once(s)
    assert query(schema, "SELECT count(*), min(start) FROM statistics_hourly") == [(960, base)]
    # Home Assistant corrected a value: the stored row follows.
    fake.stats["sensor.room_temperature"][-1]["mean"] = 99.0
    with psycopg.connect(s.database, autocommit=True) as conn:
        conn.execute("UPDATE statistic_meta SET synced_until = %s", (base + 24 * 40 * HOUR,))
    await collector.sync_once(s)
    assert query(schema, "SELECT mean FROM statistic_hourly ORDER BY start DESC LIMIT 1") == [(99.0,)]
