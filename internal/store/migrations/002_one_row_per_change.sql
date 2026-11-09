-- One row per state change. Versions before this could store a repeat of an entity's previous state at a sync
-- window boundary (see ha.Client.History); remove those.
DELETE FROM state s
USING (SELECT entity, ts, state = lag(state) OVER (PARTITION BY entity ORDER BY ts) AS repeat FROM state) x
WHERE s.entity = x.entity AND s.ts = x.ts AND x.repeat;
COMMENT ON TABLE state IS 'Raw state changes from the Home Assistant recorder, one row per change of state.';
