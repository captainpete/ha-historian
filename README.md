# ha-historian

Long-term history for Home Assistant without touching Home Assistant.

A small collector **pulls** state history and long-term statistics from Home Assistant's API into PostgreSQL. Home
Assistant keeps its own recorder and purge settings; nothing is installed in it, and it never depends on the
database being up. When the collector has been offline, its next run fills the gap from Home Assistant's own history,
as long as the outage is shorter than the recorder's purge window (`purge_keep_days`, 10 days by default).

Status: early development.

## How it works

- **Raw states.** Every pass reads the recorder's history (`/api/history/period`) from the last watermark (less a
  ten-minute overlap) up to now, and stores **one row per change of state**, keyed by entity and `last_changed`.
  The history API is the only source of rows, so re-reading is harmless: duplicates are dropped by the primary key,
  and nothing is counted twice. The watermark moves only when rows are committed, so a failed pass (Home Assistant
  restarting, the database away) loses nothing; the next one picks up where it stopped. The first pass backfills
  whatever history Home Assistant still has. An entity whose state has not changed since before that history
  begins gets one row with its state, stamped when it first became known.
- **Hourly statistics.** Home Assistant's long-term statistics (`recorder/statistics_during_period` over the
  websocket API) go back much further than raw history, but only as hourly aggregates. They are stored separately in
  `statistic_hourly` and never mixed with raw states. Rows Home Assistant later corrects are updated.
- It needs only a **non-admin** Home Assistant user with a long-lived access token. It never calls services.

## Install

ha-historian is a single static binary (Go, no runtime dependencies). Build it with Go 1.25 or later; the
dependencies are vendored, so the build needs no network:

```sh
git clone https://github.com/captainpete/ha-historian && cd ha-historian
CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=$(git describe --always --dirty)" \
    -o ha-historian ./cmd/ha-historian
# for a Raspberry Pi or other 64-bit ARM machine, add GOARCH=arm64
```

Create a PostgreSQL database and role for it (any PostgreSQL 13+; no extensions needed).

## Configure

All settings come from the environment:

| Variable | Default | |
|---|---|---|
| `HA_URL` | required | e.g. `http://homeassistant.local:8123` |
| `HA_TOKEN` | required | long-lived access token of a non-admin user |
| `HA_HISTORIAN_DATABASE` | `""` | libpq connection string; empty uses the `PG*` variables |
| `HA_HISTORIAN_INCLUDE` | `*` | comma-separated globs of entity ids to collect |
| `HA_HISTORIAN_EXCLUDE` | | comma-separated globs to leave out, e.g. `button.*,update.*` |
| `HA_HISTORIAN_INTERVAL` | `60` | seconds between passes |
| `HA_HISTORIAN_OVERLAP` | `600` | seconds of history re-read before the watermark |
| `HA_HISTORIAN_BACKFILL_DAYS` | `30` | how far back the first pass asks for raw history |
| `HA_HISTORIAN_PURGE_KEEP_DAYS` | `10` | your recorder's purge window; only used to warn about unrecoverable gaps |
| `HA_HISTORIAN_STATISTICS` | `1` | `0` to skip long-term statistics |

## Run

```sh
ha-historian migrate   # create or upgrade the schema
ha-historian sync      # one pass, then exit (also fine from cron or a systemd timer)
ha-historian run       # the service: a pass every HA_HISTORIAN_INTERVAL seconds; migrates on start
ha-historian status    # what is stored
ha-historian version
```

[`deploy/ha-historian.service`](deploy/ha-historian.service) is an example systemd unit.

## Schema

| Table / view | |
|---|---|
| `state` (`states` view by `entity_id`) | raw state changes, one row per change: `ts` (= `last_changed`), `state` as text, `value` when it is a number |
| `entity` | entity ids with friendly name, unit, device and state class |
| `statistic_hourly` (`statistics_hourly` view) | **hourly aggregates**: `mean`/`min`/`max` over the hour from `start`, `state`/`sum` at its end |
| `statistic_meta` | statistic series: unit, source, whether they have a mean or a sum |
| `sync_state` | the raw-history watermark |

Attributes are not stored yet.

## Tests

```sh
go test ./...
HA_HISTORIAN_TEST_DATABASE="dbname=scratch" go test ./...   # also run the PostgreSQL integration tests
```

The integration tests use a fake Home Assistant and a throwaway schema in the given database.

The original Python implementation is still in `src/` while the Go version takes over; it will be removed.
