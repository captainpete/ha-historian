"""PostgreSQL schema and writes.

Tables are created unqualified, so they land in the first schema on the connection's search_path.
Every write is idempotent: re-reading history that is already stored changes nothing.
"""

from __future__ import annotations

import math
from collections.abc import Iterable
from datetime import datetime

import psycopg

from .ha import StateRow

MIGRATIONS = [
    # 1: initial schema
    """
    CREATE TABLE entity (
        id            serial PRIMARY KEY,
        entity_id     text NOT NULL UNIQUE,
        friendly_name text,
        unit          text,
        device_class  text,
        state_class   text,
        updated_at    timestamptz NOT NULL DEFAULT now()
    );
    COMMENT ON TABLE entity IS 'Home Assistant entities seen by the collector, with their latest metadata.';

    CREATE TABLE state (
        entity  integer NOT NULL REFERENCES entity (id),
        ts      timestamptz NOT NULL,
        state   text NOT NULL,
        value   double precision,
        PRIMARY KEY (entity, ts)
    );
    COMMENT ON TABLE state IS 'Raw state changes from the Home Assistant recorder, one row per change.';
    COMMENT ON COLUMN state.ts IS 'Home Assistant last_changed: when the entity took this state.';
    COMMENT ON COLUMN state.state IS 'The state as Home Assistant reports it, including unavailable/unknown.';
    COMMENT ON COLUMN state.value IS 'state parsed as a finite number, else NULL.';

    CREATE TABLE statistic_meta (
        id                serial PRIMARY KEY,
        statistic_id      text NOT NULL UNIQUE,
        source            text,
        unit              text,
        unit_class        text,
        has_mean          boolean,
        has_sum           boolean,
        name              text,
        synced_until      timestamptz,
        updated_at        timestamptz NOT NULL DEFAULT now()
    );
    COMMENT ON TABLE statistic_meta IS 'Home Assistant long-term statistic series.';

    CREATE TABLE statistic_hourly (
        statistic  integer NOT NULL REFERENCES statistic_meta (id),
        start      timestamptz NOT NULL,
        mean       double precision,
        min        double precision,
        max        double precision,
        state      double precision,
        sum        double precision,
        PRIMARY KEY (statistic, start)
    );
    COMMENT ON TABLE statistic_hourly IS
        'Home Assistant long-term statistics: HOURLY AGGREGATES, not samples. mean/min/max cover the hour '
        'starting at start (measurement sensors); state/sum are the values at the end of it (total sensors).';

    CREATE TABLE sync_state (
        name        text PRIMARY KEY,
        watermark   timestamptz NOT NULL,
        updated_at  timestamptz NOT NULL DEFAULT now()
    );
    COMMENT ON TABLE sync_state IS 'How far the collector has synced (states: raw history up to watermark).';

    CREATE VIEW states AS
        SELECT e.entity_id, s.ts, s.state, s.value, e.unit
        FROM state s JOIN entity e ON e.id = s.entity;
    COMMENT ON VIEW states IS 'Raw state changes by entity_id.';

    CREATE VIEW statistics_hourly AS
        SELECT m.statistic_id, h.start, h.mean, h.min, h.max, h.state, h.sum, m.unit
        FROM statistic_hourly h JOIN statistic_meta m ON m.id = h.statistic;
    COMMENT ON VIEW statistics_hourly IS 'Hourly aggregates by statistic_id (see statistic_hourly).';
    """,
    # 2: one row per state change. Versions before this could store a repeat of an entity's previous state at
    # a sync window boundary (see HomeAssistant.history); remove those.
    """
    DELETE FROM state s
    USING (SELECT entity, ts, state = lag(state) OVER (PARTITION BY entity ORDER BY ts) AS repeat FROM state) x
    WHERE s.entity = x.entity AND s.ts = x.ts AND x.repeat;
    COMMENT ON TABLE state IS 'Raw state changes from the Home Assistant recorder, one row per change of state.';
    """,
]


def number(state: str) -> float | None:
    try:
        v = float(state)
    except ValueError:
        return None
    return v if math.isfinite(v) else None


async def migrate(conn: psycopg.AsyncConnection) -> int:
    """Bring the schema up to date; returns the schema version."""
    async with conn.transaction():
        await conn.execute("CREATE TABLE IF NOT EXISTS schema_version (version integer NOT NULL)")
        await conn.execute("LOCK TABLE schema_version")
        row = await (await conn.execute("SELECT max(version) FROM schema_version")).fetchone()
        current = row[0] or 0
        for version, sql in enumerate(MIGRATIONS[current:], start=current + 1):
            await conn.execute(sql)
            await conn.execute("INSERT INTO schema_version VALUES (%s)", (version,))
    return len(MIGRATIONS)


async def upsert_entities(conn: psycopg.AsyncConnection, states: Iterable[dict]) -> None:
    rows = []
    for s in states:
        a = s.get("attributes") or {}
        rows.append(
            (s["entity_id"], a.get("friendly_name"), a.get("unit_of_measurement"), a.get("device_class"),
             a.get("state_class"))
        )
    async with conn.cursor() as cur:
        await cur.executemany(
            """
            INSERT INTO entity (entity_id, friendly_name, unit, device_class, state_class)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (entity_id) DO UPDATE SET
                friendly_name = EXCLUDED.friendly_name, unit = EXCLUDED.unit,
                device_class = EXCLUDED.device_class, state_class = EXCLUDED.state_class, updated_at = now()
            WHERE (entity.friendly_name, entity.unit, entity.device_class, entity.state_class)
                IS DISTINCT FROM (EXCLUDED.friendly_name, EXCLUDED.unit, EXCLUDED.device_class,
                                  EXCLUDED.state_class)
            """,
            rows,
        )


async def entity_ids(conn: psycopg.AsyncConnection) -> list[str]:
    cur = await conn.execute("SELECT entity_id FROM entity ORDER BY entity_id")
    return [r[0] for r in await cur.fetchall()]


async def insert_states(conn: psycopg.AsyncConnection, rows: list[StateRow]) -> int:
    """Insert state changes, ignoring ones already stored; returns how many were new."""
    if not rows:
        return 0
    async with conn.cursor() as cur:
        # Entities that have history but are no longer in /api/states still need an id.
        await cur.executemany(
            "INSERT INTO entity (entity_id) VALUES (%s) ON CONFLICT DO NOTHING",
            [(e,) for e in sorted({r.entity_id for r in rows})],
        )
        await cur.execute("CREATE TEMP TABLE IF NOT EXISTS incoming (entity_id text, ts timestamptz, "
                          "state text, value double precision)")
        async with cur.copy("COPY incoming FROM STDIN") as copy:
            for r in rows:
                await copy.write_row((r.entity_id, r.ts, r.state, number(r.state)))
        await cur.execute(
            """
            INSERT INTO state (entity, ts, state, value)
            SELECT e.id, i.ts, i.state, i.value FROM incoming i JOIN entity e USING (entity_id)
            ON CONFLICT DO NOTHING
            """
        )
        inserted = cur.rowcount
        await cur.execute("TRUNCATE incoming")
        return inserted


async def unseeded(conn: psycopg.AsyncConnection, entity_ids: list[str], t: datetime) -> set[str]:
    """Entities with no stored state at or before t, so their state at t is not yet known here."""
    cur = await conn.execute(
        """
        SELECT u.entity_id FROM unnest(%s::text[]) AS u (entity_id)
        WHERE NOT EXISTS (SELECT 1 FROM state s JOIN entity e ON e.id = s.entity
                          WHERE e.entity_id = u.entity_id AND s.ts <= %s)
        """,
        (entity_ids, t),
    )
    return {r[0] for r in await cur.fetchall()}


async def get_watermark(conn: psycopg.AsyncConnection, name: str) -> datetime | None:
    row = await (await conn.execute("SELECT watermark FROM sync_state WHERE name = %s", (name,))).fetchone()
    return row[0] if row else None


async def set_watermark(conn: psycopg.AsyncConnection, name: str, t: datetime) -> None:
    await conn.execute(
        """
        INSERT INTO sync_state (name, watermark) VALUES (%s, %s)
        ON CONFLICT (name) DO UPDATE SET watermark = EXCLUDED.watermark, updated_at = now()
        """,
        (name, t),
    )


async def upsert_statistic_meta(conn: psycopg.AsyncConnection, metas: Iterable[dict]) -> None:
    rows = [
        (m["statistic_id"], m.get("source"), m.get("statistics_unit_of_measurement"), m.get("unit_class"),
         m.get("has_mean"), m.get("has_sum"), m.get("name"))
        for m in metas
    ]
    async with conn.cursor() as cur:
        await cur.executemany(
            """
            INSERT INTO statistic_meta (statistic_id, source, unit, unit_class, has_mean, has_sum, name)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (statistic_id) DO UPDATE SET
                source = EXCLUDED.source, unit = EXCLUDED.unit, unit_class = EXCLUDED.unit_class,
                has_mean = EXCLUDED.has_mean, has_sum = EXCLUDED.has_sum, name = EXCLUDED.name,
                updated_at = now()
            WHERE (statistic_meta.source, statistic_meta.unit, statistic_meta.unit_class, statistic_meta.has_mean,
                   statistic_meta.has_sum, statistic_meta.name)
                IS DISTINCT FROM (EXCLUDED.source, EXCLUDED.unit, EXCLUDED.unit_class, EXCLUDED.has_mean,
                                  EXCLUDED.has_sum, EXCLUDED.name)
            """,
            rows,
        )


async def statistic_sync_points(conn: psycopg.AsyncConnection, ids: list[str]) -> dict[str, datetime | None]:
    cur = await conn.execute(
        "SELECT statistic_id, synced_until FROM statistic_meta WHERE statistic_id = ANY(%s)", (ids,)
    )
    return dict(await cur.fetchall())


async def upsert_statistics(
    conn: psycopg.AsyncConnection, rows: list[tuple[str, datetime, dict]]
) -> int:
    """Insert hourly statistics, updating rows Home Assistant has since corrected; returns rows changed."""
    if not rows:
        return 0
    async with conn.cursor() as cur:
        await cur.execute("CREATE TEMP TABLE IF NOT EXISTS incoming_statistic (statistic_id text, start timestamptz, "
                          "mean float8, min float8, max float8, state float8, sum float8)")
        async with cur.copy("COPY incoming_statistic FROM STDIN") as copy:
            for sid, start, v in rows:
                await copy.write_row(
                    (sid, start, v.get("mean"), v.get("min"), v.get("max"), v.get("state"), v.get("sum"))
                )
        await cur.execute(
            """
            INSERT INTO statistic_hourly (statistic, start, mean, min, max, state, sum)
            SELECT m.id, i.start, i.mean, i.min, i.max, i.state, i.sum
            FROM incoming_statistic i JOIN statistic_meta m USING (statistic_id)
            ON CONFLICT (statistic, start) DO UPDATE SET
                mean = EXCLUDED.mean, min = EXCLUDED.min, max = EXCLUDED.max,
                state = EXCLUDED.state, sum = EXCLUDED.sum
            WHERE (statistic_hourly.mean, statistic_hourly.min, statistic_hourly.max,
                   statistic_hourly.state, statistic_hourly.sum)
                IS DISTINCT FROM (EXCLUDED.mean, EXCLUDED.min, EXCLUDED.max, EXCLUDED.state, EXCLUDED.sum)
            """
        )
        changed = cur.rowcount
        await cur.execute("TRUNCATE incoming_statistic")
        return changed


async def set_statistic_synced(conn: psycopg.AsyncConnection, ids: list[str], t: datetime) -> None:
    await conn.execute("UPDATE statistic_meta SET synced_until = %s WHERE statistic_id = ANY(%s)", (t, ids))
