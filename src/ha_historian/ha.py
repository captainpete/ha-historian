"""A read-only Home Assistant client: current states, recorder history, long-term statistics.

Everything here works for a non-admin user. Nothing calls a service or writes to Home Assistant.
"""

from __future__ import annotations

import itertools
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime, timezone

import aiohttp

# Entity ids per history request; keeps the URL well under aiohttp's 8 KiB request-line limit.
HISTORY_BATCH = 50


@dataclass(frozen=True)
class StateRow:
    entity_id: str
    ts: datetime  # Home Assistant's last_changed
    state: str


def chunks(items: Iterable[str], n: int) -> Iterator[list[str]]:
    it = iter(items)
    while batch := list(itertools.islice(it, n)):
        yield batch


def _iso(t: datetime) -> str:
    return t.astimezone(timezone.utc).isoformat()


def parse_history(payload: list[list[dict]]) -> list[StateRow]:
    """Flatten a `minimal_response` history payload: only each entity's first row carries its entity_id."""
    rows = []
    for series in payload:
        if not series:
            continue
        entity_id = series[0]["entity_id"]
        for item in series:
            rows.append(StateRow(entity_id, datetime.fromisoformat(item["last_changed"]), item["state"]))
    return rows


def parse_statistics(payload: dict[str, list[dict]]) -> list[tuple[str, datetime, dict]]:
    """Flatten a statistics_during_period result into (statistic_id, hour start, values)."""
    return [
        (sid, datetime.fromtimestamp(r["start"] / 1000, timezone.utc), r)
        for sid, rows in payload.items()
        for r in rows
    ]


class HomeAssistantError(RuntimeError):
    pass


class HomeAssistant:
    def __init__(self, session: aiohttp.ClientSession, url: str, token: str):
        self._session, self._url, self._token = session, url.rstrip("/"), token
        self._headers = {"Authorization": f"Bearer {token}"}

    async def _get(self, path: str, params: dict | None = None):
        async with self._session.get(self._url + path, headers=self._headers, params=params) as r:
            if r.status != 200:
                raise HomeAssistantError(f"GET {path}: HTTP {r.status}")
            return await r.json()

    async def states(self) -> list[dict]:
        return await self._get("/api/states")

    async def history(self, entity_ids: Iterable[str], start: datetime, end: datetime) -> list[StateRow]:
        """State changes up to `end`, without attributes. `end_time` is always passed: without it Home
        Assistant returns only one day.

        Each entity's series starts with its state at `start`, stamped `start` (when Home Assistant knows it),
        followed by the changes with start < last_changed <= end; Home Assistant compares each row with the one
        before, so only real changes come back. `skip_initial_state` is deliberately not used: with it the first
        row of a window can be an update that did not change the state (an attribute-only change, or a state
        restored after a restart), so every window boundary could add a repeat of the same state."""
        rows: list[StateRow] = []
        for batch in chunks(entity_ids, HISTORY_BATCH):
            payload = await self._get(
                "/api/history/period/" + _iso(start),
                {
                    "end_time": _iso(end),
                    "filter_entity_id": ",".join(batch),
                    "minimal_response": "",
                    "no_attributes": "",
                },
            )
            rows.extend(parse_history(payload))
        return rows

    def websocket(self) -> _WebSocket:
        return _WebSocket(self._session, self._url, self._token)


class _WebSocket:
    """Request/response over Home Assistant's websocket API, used for the recorder's statistics commands."""

    def __init__(self, session: aiohttp.ClientSession, url: str, token: str):
        self._session, self._url, self._token = session, url, token
        self._ids = itertools.count(1)

    async def __aenter__(self) -> _WebSocket:
        self._ws = await self._session.ws_connect(self._url + "/api/websocket", max_msg_size=0, heartbeat=30)
        await self._ws.receive_json()  # auth_required
        await self._ws.send_json({"type": "auth", "access_token": self._token})
        reply = await self._ws.receive_json()
        if reply.get("type") != "auth_ok":
            await self._ws.close()
            raise HomeAssistantError(f"websocket auth failed: {reply.get('type')}")
        return self

    async def __aexit__(self, *exc) -> None:
        await self._ws.close()

    async def call(self, type_: str, **kw):
        msg_id = next(self._ids)
        await self._ws.send_json({"id": msg_id, "type": type_, **kw})
        while True:
            msg = await self._ws.receive_json()
            if msg.get("id") == msg_id and msg.get("type") == "result":
                if not msg["success"]:
                    raise HomeAssistantError(f"{type_}: {msg.get('error')}")
                return msg["result"]

    async def statistic_ids(self) -> list[dict]:
        return await self.call("recorder/list_statistic_ids")

    async def statistics(
        self, statistic_ids: list[str], start: datetime, end: datetime, period: str = "hour"
    ) -> list[tuple[str, datetime, dict]]:
        result = await self.call(
            "recorder/statistics_during_period",
            start_time=_iso(start),
            end_time=_iso(end),
            statistic_ids=statistic_ids,
            period=period,
            types=["mean", "min", "max", "state", "sum"],
        )
        return parse_statistics(result)
