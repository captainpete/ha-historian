// Package store holds the PostgreSQL schema and writes.
//
// Tables are created unqualified, so they land in the first schema on the connection's search_path.
// Every write is idempotent: re-reading history that is already stored changes nothing.
package store

import (
	"context"
	"embed"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/captainpete/ha-historian/internal/ha"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

// Migrations returns the schema migrations in order; migration n (1-based) is Migrations()[n-1].
func Migrations() []string {
	entries, err := migrationFS.ReadDir("migrations")
	if err != nil {
		panic(err)
	}
	var out []string
	for _, e := range entries { // ReadDir returns entries sorted by name
		b, err := migrationFS.ReadFile("migrations/" + e.Name())
		if err != nil {
			panic(err)
		}
		out = append(out, string(b))
	}
	return out
}

// Number parses a state as a finite decimal number; ok is false otherwise.
func Number(state string) (float64, bool) {
	s := strings.TrimSpace(state)
	if strings.ContainsAny(s, "xXpP_") { // ParseFloat accepts hex floats and underscores in some forms
		return 0, false
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsInf(v, 0) || math.IsNaN(v) {
		return 0, false
	}
	return v, true
}

func Connect(ctx context.Context, conninfo string) (*pgx.Conn, error) {
	return pgx.Connect(ctx, conninfo)
}

// Migrate brings the schema up to date and returns the schema version.
func Migrate(ctx context.Context, conn *pgx.Conn) (int, error) {
	migrations := Migrations()
	err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "CREATE TABLE IF NOT EXISTS schema_version (version integer NOT NULL)"); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "LOCK TABLE schema_version"); err != nil {
			return err
		}
		var current *int
		if err := tx.QueryRow(ctx, "SELECT max(version) FROM schema_version").Scan(&current); err != nil {
			return err
		}
		from := 0
		if current != nil {
			from = *current
		}
		for v := from + 1; v <= len(migrations); v++ {
			// Simple protocol: a migration is several statements.
			if _, err := tx.Exec(ctx, migrations[v-1], pgx.QueryExecModeSimpleProtocol); err != nil {
				return fmt.Errorf("migration %d: %w", v, err)
			}
			if _, err := tx.Exec(ctx, "INSERT INTO schema_version VALUES ($1)", v); err != nil {
				return err
			}
		}
		return nil
	})
	return len(migrations), err
}

func UpsertEntities(ctx context.Context, tx pgx.Tx, states []ha.State) error {
	batch := &pgx.Batch{}
	for _, s := range states {
		batch.Queue(`
			INSERT INTO entity (entity_id, friendly_name, unit, device_class, state_class)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (entity_id) DO UPDATE SET
				friendly_name = EXCLUDED.friendly_name, unit = EXCLUDED.unit,
				device_class = EXCLUDED.device_class, state_class = EXCLUDED.state_class, updated_at = now()
			WHERE (entity.friendly_name, entity.unit, entity.device_class, entity.state_class)
				IS DISTINCT FROM (EXCLUDED.friendly_name, EXCLUDED.unit, EXCLUDED.device_class,
				                  EXCLUDED.state_class)`,
			s.EntityID, s.Attr("friendly_name"), s.Attr("unit_of_measurement"), s.Attr("device_class"),
			s.Attr("state_class"))
	}
	return tx.SendBatch(ctx, batch).Close()
}

func EntityIDs(ctx context.Context, conn *pgx.Conn) ([]string, error) {
	rows, _ := conn.Query(ctx, "SELECT entity_id FROM entity ORDER BY entity_id")
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// InsertStates inserts state changes, ignoring ones already stored, and returns how many were new.
func InsertStates(ctx context.Context, tx pgx.Tx, rows []ha.StateRow) (int64, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	// Entities that have history but are no longer in /api/states still need an id.
	seen := map[string]bool{}
	for _, r := range rows {
		seen[r.EntityID] = true
	}
	ids := make([]string, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	if _, err := tx.Exec(ctx, "INSERT INTO entity (entity_id) SELECT unnest($1::text[]) ON CONFLICT DO NOTHING", ids); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, "CREATE TEMP TABLE IF NOT EXISTS incoming (entity_id text, ts timestamptz, "+
		"state text, value double precision)"); err != nil {
		return 0, err
	}
	_, err := tx.CopyFrom(ctx, pgx.Identifier{"incoming"}, []string{"entity_id", "ts", "state", "value"},
		pgx.CopyFromSlice(len(rows), func(i int) ([]any, error) {
			r := rows[i]
			var value *float64
			if v, ok := Number(r.State); ok {
				value = &v
			}
			return []any{r.EntityID, r.TS, r.State, value}, nil
		}))
	if err != nil {
		return 0, err
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO state (entity, ts, state, value)
		SELECT e.id, i.ts, i.state, i.value FROM incoming i JOIN entity e USING (entity_id)
		ON CONFLICT DO NOTHING`)
	if err != nil {
		return 0, err
	}
	_, err = tx.Exec(ctx, "TRUNCATE incoming")
	return tag.RowsAffected(), err
}

// Unseeded returns the entities with no stored state at or before t, so their state at t is not yet known here.
func Unseeded(ctx context.Context, conn *pgx.Conn, entityIDs []string, t time.Time) (map[string]bool, error) {
	rows, _ := conn.Query(ctx, `
		SELECT u.entity_id FROM unnest($1::text[]) AS u (entity_id)
		WHERE NOT EXISTS (SELECT 1 FROM state s JOIN entity e ON e.id = s.entity
		                  WHERE e.entity_id = u.entity_id AND s.ts <= $2)`, entityIDs, t)
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	out := map[string]bool{}
	for _, id := range ids {
		out[id] = true
	}
	return out, err
}

type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func GetWatermark(ctx context.Context, q querier, name string) (*time.Time, error) {
	var t time.Time
	err := q.QueryRow(ctx, "SELECT watermark FROM sync_state WHERE name = $1", name).Scan(&t)
	if err == pgx.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	t = t.UTC()
	return &t, nil
}

func SetWatermark(ctx context.Context, tx pgx.Tx, name string, t time.Time) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO sync_state (name, watermark) VALUES ($1, $2)
		ON CONFLICT (name) DO UPDATE SET watermark = EXCLUDED.watermark, updated_at = now()`, name, t)
	return err
}

func UpsertStatisticMeta(ctx context.Context, tx pgx.Tx, metas []ha.StatisticMeta) error {
	batch := &pgx.Batch{}
	for _, m := range metas {
		batch.Queue(`
			INSERT INTO statistic_meta (statistic_id, source, unit, unit_class, has_mean, has_sum, name)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (statistic_id) DO UPDATE SET
				source = EXCLUDED.source, unit = EXCLUDED.unit, unit_class = EXCLUDED.unit_class,
				has_mean = EXCLUDED.has_mean, has_sum = EXCLUDED.has_sum, name = EXCLUDED.name,
				updated_at = now()
			WHERE (statistic_meta.source, statistic_meta.unit, statistic_meta.unit_class, statistic_meta.has_mean,
			       statistic_meta.has_sum, statistic_meta.name)
				IS DISTINCT FROM (EXCLUDED.source, EXCLUDED.unit, EXCLUDED.unit_class, EXCLUDED.has_mean,
				                  EXCLUDED.has_sum, EXCLUDED.name)`,
			m.StatisticID, m.Source, m.Unit, m.UnitClass, m.HasMean, m.HasSum, m.Name)
	}
	return tx.SendBatch(ctx, batch).Close()
}

// StatisticSyncPoints returns synced_until for each statistic id (nil when never synced).
func StatisticSyncPoints(ctx context.Context, conn *pgx.Conn, ids []string) (map[string]*time.Time, error) {
	rows, _ := conn.Query(ctx, "SELECT statistic_id, synced_until FROM statistic_meta WHERE statistic_id = ANY($1)", ids)
	out := map[string]*time.Time{}
	var sid string
	var t *time.Time
	_, err := pgx.ForEachRow(rows, []any{&sid, &t}, func() error {
		if t != nil {
			u := t.UTC()
			out[sid] = &u
		} else {
			out[sid] = nil
		}
		return nil
	})
	return out, err
}

// UpsertStatistics inserts hourly statistics, updating rows Home Assistant has since corrected, and returns
// how many rows changed.
func UpsertStatistics(ctx context.Context, tx pgx.Tx, rows []ha.StatisticRow) (int64, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	if _, err := tx.Exec(ctx, "CREATE TEMP TABLE IF NOT EXISTS incoming_statistic (statistic_id text, "+
		"start timestamptz, mean float8, min float8, max float8, state float8, sum float8)"); err != nil {
		return 0, err
	}
	_, err := tx.CopyFrom(ctx, pgx.Identifier{"incoming_statistic"},
		[]string{"statistic_id", "start", "mean", "min", "max", "state", "sum"},
		pgx.CopyFromSlice(len(rows), func(i int) ([]any, error) {
			r := rows[i]
			return []any{r.StatisticID, r.Start, r.Mean, r.Min, r.Max, r.State, r.Sum}, nil
		}))
	if err != nil {
		return 0, err
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO statistic_hourly (statistic, start, mean, min, max, state, sum)
		SELECT m.id, i.start, i.mean, i.min, i.max, i.state, i.sum
		FROM incoming_statistic i JOIN statistic_meta m USING (statistic_id)
		ON CONFLICT (statistic, start) DO UPDATE SET
			mean = EXCLUDED.mean, min = EXCLUDED.min, max = EXCLUDED.max,
			state = EXCLUDED.state, sum = EXCLUDED.sum
		WHERE (statistic_hourly.mean, statistic_hourly.min, statistic_hourly.max,
		       statistic_hourly.state, statistic_hourly.sum)
			IS DISTINCT FROM (EXCLUDED.mean, EXCLUDED.min, EXCLUDED.max, EXCLUDED.state, EXCLUDED.sum)`)
	if err != nil {
		return 0, err
	}
	_, err = tx.Exec(ctx, "TRUNCATE incoming_statistic")
	return tag.RowsAffected(), err
}

func SetStatisticSynced(ctx context.Context, tx pgx.Tx, ids []string, t time.Time) error {
	_, err := tx.Exec(ctx, "UPDATE statistic_meta SET synced_until = $1 WHERE statistic_id = ANY($2)", t, ids)
	return err
}
