"""Sync passes: pull what Home Assistant has that the database lacks.

Raw states come only from the recorder's history API, never from live events. A pass reads history from
(watermark - overlap) to now, so a pass that runs after an outage of any length below the purge window fills
the whole gap, and re-read rows are dropped by the (entity, last_changed) primary key. There is a single
source of truth for every row, so nothing is counted twice.
"""

from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from datetime import datetime, timedelta, timezone

import aiohttp
import psycopg

from . import db
from .config import Settings
from .ha import HomeAssistant, chunks

log = logging.getLogger(__name__)

HISTORY_WINDOW = timedelta(days=1)
STATISTICS_WINDOW = timedelta(days=30)
STATISTICS_BATCH = 50
STATISTICS_OVERLAP = timedelta(hours=3)
STATISTICS_EVERY = timedelta(minutes=15)
EPOCH = datetime(2000, 1, 1, tzinfo=timezone.utc)


def _now() -> datetime:
    return datetime.now(timezone.utc)


async def sync_states(conn: psycopg.AsyncConnection, ha: HomeAssistant, settings: Settings) -> int:
    now = _now()
    current = [s for s in await ha.states() if settings.wanted(s["entity_id"])]
    async with conn.transaction():
        await db.upsert_entities(conn, current)
    known = {e for e in await db.entity_ids(conn) if settings.wanted(e)}
    entity_ids = sorted({s["entity_id"] for s in current} | known)

    watermark = await db.get_watermark(conn, "states")
    if watermark is None:
        start = now - timedelta(days=settings.backfill_days)
        log.info("first sync: backfilling raw history from %s", start.isoformat(timespec="seconds"))
    else:
        start = watermark - timedelta(seconds=settings.overlap)
        if now - watermark > timedelta(days=settings.purge_keep_days):
            log.warning(
                "last sync was at %s, longer ago than Home Assistant's purge window (%s days): "
                "history it has already purged cannot be recovered", watermark, settings.purge_keep_days,
            )

    inserted = 0
    t = start
    while t < now:
        end = min(t + HISTORY_WINDOW, now)
        rows = await ha.history(entity_ids, t, end)
        # A row at or before t is Home Assistant's state at t, not a change. Keep it only where nothing here says
        # what the state was at t yet (the first backfill, a new entity): it then marks "known to be this from t".
        seed = await db.unseeded(conn, sorted({r.entity_id for r in rows if r.ts <= t}), t)
        rows = [r for r in rows if r.ts > t or r.entity_id in seed]
        async with conn.transaction():
            inserted += await db.insert_states(conn, rows)
            await db.set_watermark(conn, "states", end)
        t = end
    return inserted


async def sync_statistics(conn: psycopg.AsyncConnection, ha: HomeAssistant, settings: Settings) -> int:
    now = _now()
    changed = 0
    async with ha.websocket() as ws:
        metas = [m for m in await ws.statistic_ids() if settings.wanted(m["statistic_id"])]
        async with conn.transaction():
            await db.upsert_statistic_meta(conn, metas)
        points = await db.statistic_sync_points(conn, [m["statistic_id"] for m in metas])

        groups: dict[datetime | None, list[str]] = defaultdict(list)
        for sid, synced in points.items():
            groups[synced].append(sid)

        for synced, ids in groups.items():
            ids.sort()
            if synced is None:
                monthly = []
                for batch in chunks(ids, STATISTICS_BATCH):
                    monthly += await ws.statistics(batch, EPOCH, now, period="month")
                if not monthly:
                    continue
                start = min(start for _, start, _ in monthly)
                log.info("backfilling hourly statistics for %d series from %s", len(ids), start.date())
            else:
                start = synced - STATISTICS_OVERLAP
            t = start
            while t < now:
                end = min(t + STATISTICS_WINDOW, now)
                rows = []
                for batch in chunks(ids, STATISTICS_BATCH):
                    rows += await ws.statistics(batch, t, end)
                async with conn.transaction():
                    changed += await db.upsert_statistics(conn, rows)
                    await db.set_statistic_synced(conn, ids, end)
                t = end
    return changed


def _session() -> aiohttp.ClientSession:
    return aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=600))


async def _connect(settings: Settings) -> psycopg.AsyncConnection:
    return await psycopg.AsyncConnection.connect(settings.database, autocommit=True)


async def migrate(settings: Settings) -> int:
    async with await _connect(settings) as conn:
        return await db.migrate(conn)


async def sync_once(settings: Settings, statistics: bool | None = None) -> None:
    async with _session() as session, await _connect(settings) as conn:
        ha = HomeAssistant(session, settings.ha_url, settings.ha_token)
        n = await sync_states(conn, ha, settings)
        log.info("states: %d new rows", n)
        if settings.statistics if statistics is None else statistics:
            n = await sync_statistics(conn, ha, settings)
            log.info("hourly statistics: %d rows written", n)


async def run(settings: Settings) -> None:
    """Sync forever. Any failure (Home Assistant restarting, the database away) is logged and retried on the
    next pass; the watermark only moves when rows are committed, so nothing is skipped."""
    await migrate(settings)
    last_statistics: datetime | None = None
    while True:
        started = _now()
        due = settings.statistics and (last_statistics is None or started - last_statistics >= STATISTICS_EVERY)
        try:
            await sync_once(settings, statistics=due)
            if due:
                last_statistics = started
        except (aiohttp.ClientError, asyncio.TimeoutError, psycopg.OperationalError, OSError, RuntimeError) as e:
            log.warning("sync failed, retrying in %ss: %s: %s", settings.interval, type(e).__name__, e)
        elapsed = (_now() - started).total_seconds()
        await asyncio.sleep(max(1.0, settings.interval - elapsed))
