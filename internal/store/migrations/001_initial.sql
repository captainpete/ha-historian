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
