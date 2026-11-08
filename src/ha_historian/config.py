"""Settings, read from the environment (a systemd EnvironmentFile works well)."""

from __future__ import annotations

import fnmatch
import os
from dataclasses import dataclass, field


def _list(value: str | None) -> list[str]:
    return [p.strip() for p in (value or "").split(",") if p.strip()]


@dataclass(frozen=True)
class Settings:
    ha_url: str
    ha_token: str = field(repr=False)
    # libpq connection string; empty means the PG* environment variables and defaults.
    database: str = ""
    include: list[str] = field(default_factory=lambda: ["*"])
    exclude: list[str] = field(default_factory=list)
    # Seconds between sync passes in `run`.
    interval: float = 60.0
    # Each pass re-reads this much history before the last watermark, so rows the recorder committed late
    # (its commit interval, a backlog, a small clock skew) are still picked up. Duplicates are ignored.
    overlap: float = 600.0
    # How far back the first pass asks for raw history. Home Assistant returns what it still has.
    backfill_days: float = 30.0
    # Home Assistant's purge window (recorder `purge_keep_days`); used only to warn about unrecoverable gaps.
    purge_keep_days: float = 10.0
    statistics: bool = True

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> Settings:
        env = os.environ if env is None else env
        try:
            url, token = env["HA_URL"], env["HA_TOKEN"]
        except KeyError as e:
            raise SystemExit(f"{e.args[0]} is not set") from None
        p = "HA_HISTORIAN_"
        return cls(
            ha_url=url.rstrip("/"),
            ha_token=token,
            database=env.get(p + "DATABASE", ""),
            include=_list(env.get(p + "INCLUDE")) or ["*"],
            exclude=_list(env.get(p + "EXCLUDE")),
            interval=float(env.get(p + "INTERVAL", 60)),
            overlap=float(env.get(p + "OVERLAP", 600)),
            backfill_days=float(env.get(p + "BACKFILL_DAYS", 30)),
            purge_keep_days=float(env.get(p + "PURGE_KEEP_DAYS", 10)),
            statistics=env.get(p + "STATISTICS", "1").lower() not in ("0", "false", "no", "off"),
        )

    def wanted(self, entity_id: str) -> bool:
        """Whether an entity (or statistic) id passes the include/exclude globs."""
        match = lambda pats: any(fnmatch.fnmatchcase(entity_id, p) for p in pats)  # noqa: E731
        return match(self.include) and not match(self.exclude)
