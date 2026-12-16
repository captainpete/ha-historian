// Package rename repairs stored history after Home Assistant entity renames.
//
// When an entity is renamed, Home Assistant moves its recorder history and long-term statistics to the new id.
// The collector has by then stored the old id's rows, and it picks up the new id from the next pass: a seed row
// (the state at the start of that window) and copies of the rows inside the overlap. The series is split in two.
//
// Merge joins the two (the same thing under a better name): the old rows move to the new id, the seed and the
// copies go, and the old hourly statistics go where the new series already holds every hour with the same values.
// Split keeps them apart (the device took a new job): the old id stays as it is, and the new id loses the copies
// of old rows and the hourly statistics from before the rename, which Home Assistant carried over.
package rename

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type Action string

const (
	Merge Action = "merge"
	Split Action = "split"
)

// Pair is one rename. At is when it happened; Home Assistant does not record it, so it comes from whoever renamed.
type Pair struct {
	Old, New string
	At       time.Time
	Action   Action
}

// ReadMap reads a CSV with a header naming the columns old, new, renamed_at (RFC 3339) and action (merge or
// split). Other columns are ignored. Every row needs an action: a rename of a repurposed device is not a merge.
func ReadMap(r io.Reader) ([]Pair, error) {
	cr := csv.NewReader(r)
	cr.TrimLeadingSpace = true
	header, err := cr.Read()
	if err != nil {
		return nil, fmt.Errorf("map header: %w", err)
	}
	col := map[string]int{}
	for i, h := range header {
		col[strings.TrimSpace(h)] = i
	}
	for _, c := range []string{"old", "new", "renamed_at", "action"} {
		if _, ok := col[c]; !ok {
			return nil, fmt.Errorf("map header has no %q column", c)
		}
	}
	var pairs []Pair
	seen := map[string]int{}
	for line := 2; ; line++ {
		rec, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		field := func(c string) string { return strings.TrimSpace(rec[col[c]]) }
		p := Pair{Old: field("old"), New: field("new"), Action: Action(strings.ToLower(field("action")))}
		if p.Old == "" || p.New == "" || p.Old == p.New {
			return nil, fmt.Errorf("line %d: old and new must be two different ids", line)
		}
		if p.Action != Merge && p.Action != Split {
			return nil, fmt.Errorf("line %d: action must be merge or split, not %q", line, p.Action)
		}
		if p.At, err = time.Parse(time.RFC3339, field("renamed_at")); err != nil {
			return nil, fmt.Errorf("line %d: renamed_at: %w", line, err)
		}
		// An id in two rows would make the result depend on row order (a chain, or two renames into one id).
		for _, id := range []string{p.Old, p.New} {
			if l, ok := seen[id]; ok {
				return nil, fmt.Errorf("line %d: %s is already in line %d", line, id, l)
			}
			seen[id] = line
		}
		pairs = append(pairs, p)
	}
	if len(pairs) == 0 {
		return nil, fmt.Errorf("map has no rows")
	}
	return pairs, nil
}

// Result says what happened to one pair.
type Result struct {
	Pair
	States     string // what happened to the raw series
	Moved      int64  // old rows moved to the new id (merge)
	Copies     int64  // rows both ids held at the same time, dropped from the new id
	Seed       int64  // the new id's seed row, removed (merge)
	Repeats    int64  // consecutive repeats in the merged series (merge; Home Assistant reports some itself)
	Statistics string // what happened to the hourly statistics
}

// Apply handles every pair in one transaction, committed only when apply is true. A dry run does the same work
// and rolls it back, so its report is what apply would do. Collector writes wait until it ends.
func Apply(ctx context.Context, conn *pgx.Conn, pairs []Pair, apply bool) ([]Result, error) {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(ctx, "LOCK TABLE entity, state, statistic_meta, statistic_hourly IN SHARE ROW EXCLUSIVE MODE"); err != nil {
		return nil, err
	}
	var results []Result
	for _, p := range pairs {
		r := Result{Pair: p}
		if err := states(ctx, tx, &r); err != nil {
			return nil, fmt.Errorf("%s -> %s: %w", p.Old, p.New, err)
		}
		if err := statistics(ctx, tx, &r); err != nil {
			return nil, fmt.Errorf("%s -> %s: statistics: %w", p.Old, p.New, err)
		}
		results = append(results, r)
	}
	if apply {
		return results, tx.Commit(ctx)
	}
	return results, nil
}

func ids(ctx context.Context, tx pgx.Tx, table, column string, a, b string) (*int32, *int32, error) {
	var x, y *int32
	q := fmt.Sprintf("SELECT (SELECT id FROM %[1]s WHERE %[2]s = $1), (SELECT id FROM %[1]s WHERE %[2]s = $2)", table, column)
	err := tx.QueryRow(ctx, q, a, b).Scan(&x, &y)
	return x, y, err
}

func count(ctx context.Context, tx pgx.Tx, sql string, args ...any) (int64, error) {
	var n int64
	err := tx.QueryRow(ctx, sql, args...).Scan(&n)
	return n, err
}

func exec(ctx context.Context, tx pgx.Tx, sql string, args ...any) (int64, error) {
	tag, err := tx.Exec(ctx, sql, args...)
	return tag.RowsAffected(), err
}

func states(ctx context.Context, tx pgx.Tx, r *Result) error {
	o, n, err := ids(ctx, tx, "entity", "entity_id", r.Old, r.New)
	if err != nil {
		return err
	}
	switch {
	case o == nil:
		r.States = "old id not stored"
		return nil
	case n == nil && r.Action == Merge:
		_, err := exec(ctx, tx, "UPDATE entity SET entity_id = $2 WHERE id = $1", *o, r.New)
		r.States = "renamed"
		return err
	case n == nil:
		r.States = "kept (new id not stored)"
		return nil
	}

	// The new id's rows begin at most an hour before the rename (the overlap); earlier ones mean the two ids
	// had separate lives, and this is not the rename the map describes.
	early, err := count(ctx, tx, "SELECT count(*) FROM state WHERE entity = $1 AND ts < $2::timestamptz - interval '1 hour'", *n, r.At)
	if err != nil {
		return err
	}
	if early > 0 {
		return fmt.Errorf("the new id has %d rows from more than an hour before the rename: not a rename of the old id", early)
	}
	var both, disagree int64
	err = tx.QueryRow(ctx, `
		SELECT count(*), count(*) FILTER (WHERE a.state IS DISTINCT FROM b.state)
		FROM state a JOIN state b ON b.entity = $2 AND b.ts = a.ts WHERE a.entity = $1`, *o, *n).Scan(&both, &disagree)
	if err != nil {
		return err
	}
	if disagree > 0 {
		return fmt.Errorf("%d of %d rows at the same time differ between the ids: not copies", disagree, both)
	}

	if r.Action == Split {
		r.States = "split"
		r.Copies, err = exec(ctx, tx, "DELETE FROM state n USING state o WHERE n.entity = $2 AND o.entity = $1 AND o.ts = n.ts", *o, *n)
		return err
	}

	// The new id's first row is a seed when it repeats the old series' state there, falls within an hour of the
	// rename (the map's times are approximate, and old ids kept rows for minutes after them), and is not itself a
	// copy of an old row.
	r.Seed, err = exec(ctx, tx, `
		DELETE FROM state s USING (
			SELECT f.ts FROM (SELECT ts, state FROM state WHERE entity = $2 ORDER BY ts LIMIT 1) f
			JOIN LATERAL (SELECT state FROM state WHERE entity = $1 AND ts < f.ts ORDER BY ts DESC LIMIT 1) prev ON true
			WHERE prev.state = f.state
			  AND f.ts BETWEEN $3::timestamptz - interval '1 hour' AND $3::timestamptz + interval '1 hour'
			  AND NOT EXISTS (SELECT 1 FROM state WHERE entity = $1 AND ts = f.ts)) seed
		WHERE s.entity = $2 AND s.ts = seed.ts`, *o, *n, r.At)
	if err != nil {
		return err
	}
	r.Moved, err = exec(ctx, tx, `
		INSERT INTO state (entity, ts, state, value) SELECT $2, ts, state, value FROM state WHERE entity = $1
		ON CONFLICT (entity, ts) DO NOTHING`, *o, *n)
	if err != nil {
		return err
	}
	r.Copies = both
	if _, err := exec(ctx, tx, "DELETE FROM state WHERE entity = $1", *o); err != nil {
		return err
	}
	if _, err := exec(ctx, tx, "DELETE FROM entity WHERE id = $1", *o); err != nil {
		return err
	}
	r.States = "merged"
	r.Repeats, err = count(ctx, tx, `
		SELECT count(*) FROM (SELECT state = lag(state) OVER (ORDER BY ts) AS repeat FROM state WHERE entity = $1) x
		WHERE repeat`, *n)
	return err
}

func statistics(ctx context.Context, tx pgx.Tx, r *Result) error {
	o, n, err := ids(ctx, tx, "statistic_meta", "statistic_id", r.Old, r.New)
	if err != nil {
		return err
	}
	switch {
	case o == nil:
		r.Statistics = "-"
		return nil
	case n == nil && r.Action == Merge:
		_, err := exec(ctx, tx, "UPDATE statistic_meta SET statistic_id = $2 WHERE id = $1", *o, r.New)
		r.Statistics = "renamed"
		return err
	case n == nil:
		r.Statistics = "kept (new id not stored)"
		return nil
	case r.Action == Split:
		// Hours that began before the rename are the old job's, carried over by Home Assistant.
		hours, err := exec(ctx, tx, "DELETE FROM statistic_hourly WHERE statistic = $1 AND start < $2", *n, r.At.Truncate(time.Hour))
		r.Statistics = fmt.Sprintf("new id: %d hours before the rename removed", hours)
		return err
	}
	old, err := count(ctx, tx, "SELECT count(*) FROM statistic_hourly WHERE statistic = $1", *o)
	if err != nil {
		return err
	}
	uncovered, err := count(ctx, tx, `
		SELECT count(*) FROM statistic_hourly o
		LEFT JOIN statistic_hourly n ON n.statistic = $2 AND n.start = o.start
		WHERE o.statistic = $1 AND (n.start IS NULL OR
			(o.mean, o.min, o.max, o.state, o.sum) IS DISTINCT FROM (n.mean, n.min, n.max, n.state, n.sum))`, *o, *n)
	if err != nil {
		return err
	}
	if uncovered > 0 {
		r.Statistics = fmt.Sprintf("old kept: %d of %d hours missing or different under the new id", uncovered, old)
		return nil
	}
	if _, err := exec(ctx, tx, "DELETE FROM statistic_hourly WHERE statistic = $1", *o); err != nil {
		return err
	}
	_, err = exec(ctx, tx, "DELETE FROM statistic_meta WHERE id = $1", *o)
	r.Statistics = fmt.Sprintf("old removed (%d hours, all under the new id)", old)
	return err
}
