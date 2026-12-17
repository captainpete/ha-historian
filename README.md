# ha-historian

Long-term history for Home Assistant that lives outside of Home Assistant.

A small collector **pulls** state history and long-term statistics from Home Assistant's API into PostgreSQL. Home
Assistant keeps its own recorder and purge settings; nothing is installed in it, and it never depends on the
database being up. When the collector has been offline, its next run fills the gap from Home Assistant's own history,
as long as the outage is shorter than the recorder's purge window (`purge_keep_days`, 10 days by default).

Status: working, and in daily use on one household install since November 2026. Expect changes before 1.0;
the schema upgrades itself on start.

## Why this, and not…

Other ways to keep Home Assistant history longer all live inside Home Assistant:

- **The recorder on PostgreSQL or MariaDB with a long `purge_keep_days`.** It's the simplest choice, and the history
  stays in Home Assistant's own UI. Home Assistant's database grows, though, and Home Assistant depends on it.
- **The InfluxDB integration**, or **custom components such as LTSS** (for TimescaleDB). They write states as they
  happen, from inside Home Assistant, with its configuration changed to suit.

ha-historian is for when you want Home Assistant left exactly as it is. There's nothing to install in it and no
config change, it uses a non-admin token, and Home Assistant never waits on another database. The cost is that it
can only keep what Home Assistant still has when it asks: raw history from the purge window, and hourly statistics.
If the collector is down for longer than the purge window, raw states from the gap are lost. The hourly statistics
still cover it.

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

ha-historian is a single static binary (Go, no runtime dependencies). Static Linux binaries for amd64 and arm64
(a Raspberry Pi with a 64-bit OS, for example) are on the
[releases page](https://github.com/captainpete/ha-historian/releases), with a `SHA256SUMS` file.

To build it yourself, you need Go 1.25 or later. The dependencies are vendored, so the build needs no network:

```sh
git clone https://github.com/captainpete/ha-historian && cd ha-historian
CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=$(git describe --always --dirty)" \
    -o ha-historian ./cmd/ha-historian
# for a Raspberry Pi or other 64-bit ARM machine, add GOARCH=arm64
```

Create a PostgreSQL database and role for it. No extensions are needed. It's tested on PostgreSQL 16, and any
recent version should work.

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

### After renaming entities in Home Assistant

When you rename an entity, Home Assistant moves its history and long-term statistics to the new id. The database
then holds the entity in two parts: the old id up to the rename, and the new id from the collector's next pass
(starting with a copy of the state at that point and of the rows in the overlap). `merge-entities` repairs that from
a CSV map:

```csv
old,new,renamed_at,action
sensor.plug_3_power,sensor.desk_lamp_power,2026-01-10T09:30:00Z,merge
switch.plug_7,switch.fan,2026-01-10T09:30:00Z,split
```

- `merge`: the same thing under a better name. The old rows move to the new id, and the copies go. The old hourly
  statistics are removed only where the new id holds every hour with the same values; otherwise they are kept and
  reported.
- `split`: the device took a new job. The old id stays as it is. The new id loses its copies of old rows and the
  hourly statistics from before the rename, which Home Assistant carried over from the old job.

Every row needs an action; there is no default. `renamed_at` is when you renamed (approximate is fine, within the
hour). An id may appear only once in the map.

```sh
ha-historian merge-entities renames.csv           # dry run: does the work, reports it, rolls back
ha-historian merge-entities --apply renames.csv   # commit
```

It runs in one transaction and changes nothing if a pair does not look like a rename: rows at the same time that
differ between the two ids, or rows under the new id from well before the rename. Collector writes wait while it
runs. Running it again does nothing.

## Schema

| Table / view | |
|---|---|
| `state` (`states` view by `entity_id`) | raw state changes, one row per change: `ts` (= `last_changed`), `state` as text, `value` when it is a number |
| `entity` | entity ids with friendly name, unit, device and state class |
| `statistic_hourly` (`statistics_hourly` view) | **hourly aggregates**: `mean`/`min`/`max` over the hour from `start`, `state`/`sum` at its end |
| `statistic_meta` | statistic series: unit, source, whether they have a mean or a sum |
| `sync_state` | the raw-history watermark |

## Limitations

- **Attributes are not stored**: only the state, and its value when the state is a number.
- **Raw history reaches back only as far as Home Assistant's purge window**, both on the first run and after an
  outage. Hourly statistics go back as far as Home Assistant keeps them.
- **Entity renames** split a series until you run `merge-entities` (see above). Nothing detects them for you.
- **One Home Assistant per database.** Entity ids aren't qualified by instance.
- **Tested against one install** (Home Assistant 2026.12, PostgreSQL 16). Reports from other setups are welcome.

## Tests

```sh
go test ./...
HA_HISTORIAN_TEST_DATABASE="dbname=scratch" go test ./...   # also run the PostgreSQL integration tests
```

The integration tests use a fake Home Assistant and a throwaway schema in the given database. CI runs them on
every push and pull request, and a `v*` tag publishes a release with the binaries.

## License

MIT; see [LICENSE](LICENSE). The vendored dependencies keep their own licenses (MIT, ISC, BSD-3-Clause) in
`vendor/`.
