"""Command line: `ha-historian {migrate,sync,run,status}`."""

from __future__ import annotations

import argparse
import asyncio
import logging

from . import collector
from .config import Settings

STATUS_SQL = """
SELECT 'states watermark', (SELECT watermark::text FROM sync_state WHERE name = 'states')
UNION ALL SELECT 'entities', count(*)::text FROM entity
UNION ALL SELECT 'state rows', count(*)::text FROM state
UNION ALL SELECT 'state range', min(ts)::text || ' .. ' || max(ts)::text FROM state
UNION ALL SELECT 'statistic series', count(*)::text FROM statistic_meta
UNION ALL SELECT 'hourly statistic rows', count(*)::text FROM statistic_hourly
UNION ALL SELECT 'hourly statistic range', min(start)::text || ' .. ' || max(start)::text FROM statistic_hourly
"""


async def _status(settings: Settings) -> None:
    async with await collector._connect(settings) as conn:
        for name, value in await (await conn.execute(STATUS_SQL)).fetchall():
            print(f"{name:24} {value}")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="ha-historian", description=__doc__)
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("migrate", help="create or upgrade the database schema")
    sub.add_parser("sync", help="one pass: fill raw history and hourly statistics up to now, then exit")
    sub.add_parser("run", help="sync continuously (the service)")
    sub.add_parser("status", help="show what is stored")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO, format="%(levelname)s %(name)s: %(message)s"
    )
    logging.getLogger("aiohttp").setLevel(logging.WARNING)
    settings = Settings.from_env()

    if args.command == "migrate":
        print(f"schema version {asyncio.run(collector.migrate(settings))}")
    elif args.command == "sync":
        async def sync() -> None:
            await collector.migrate(settings)
            await collector.sync_once(settings)
        asyncio.run(sync())
    elif args.command == "run":
        try:
            asyncio.run(collector.run(settings))
        except KeyboardInterrupt:
            pass
    elif args.command == "status":
        asyncio.run(_status(settings))
