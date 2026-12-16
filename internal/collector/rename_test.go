package collector

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/captainpete/ha-historian/internal/config"
	"github.com/captainpete/ha-historian/internal/rename"
)

// renamed syncs sensor.old_power, then renames it to sensor.new_power in the fake Home Assistant the way Home
// Assistant does (history and statistics move to the new id) and syncs again. It returns the rename time.
func renamed(t *testing.T, f *fakeHA, s config.Settings) time.Time {
	t.Helper()
	for i := 48; i >= 1; i-- {
		f.history = append(f.history, histRow{"sensor.old_power", testNow.Add(-time.Duration(i) * hour), fmt.Sprint(100 + i)})
	}
	f.history = append(f.history, histRow{"sensor.old_power", testNow.Add(-8 * time.Minute), "7"})
	base := testNow.Truncate(hour).Add(-24 * hour)
	var stats []map[string]any
	for i := 0; i < 20; i++ {
		stats = append(stats, map[string]any{"start": float64(base.Add(time.Duration(i) * hour).UnixMilli()), "mean": float64(i)})
	}
	f.states["sensor.old_power"] = "W"
	f.stats["sensor.old_power"] = stats
	mustSync(t, s)

	at := testNow.Add(-5 * time.Minute)
	f.mu.Lock()
	delete(f.states, "sensor.old_power")
	f.states["sensor.new_power"] = "W"
	for i := range f.history {
		if f.history[i].entity == "sensor.old_power" {
			f.history[i].entity = "sensor.new_power"
		}
	}
	f.history = append(f.history, histRow{"sensor.new_power", testNow.Add(-2 * time.Minute), "9"})
	f.stats["sensor.new_power"] = append(stats, map[string]any{"start": float64(base.Add(20 * hour).UnixMilli()), "mean": 20.0})
	delete(f.stats, "sensor.old_power")
	f.mu.Unlock()
	mustSync(t, s)
	return at
}

func applyRenames(t *testing.T, db string, apply bool, pairs ...rename.Pair) []rename.Result {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	res, err := rename.Apply(ctx, conn, pairs, apply)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func TestRenameShape(t *testing.T) {
	f := newFakeHA(t)
	db, query := testSchema(t)
	renamed(t, f, settings(f, db, nil))
	// The old series holds everything up to the rename; the new one starts with a seed and the overlap copies.
	eq(t, query("SELECT count(*) FROM states WHERE entity_id = 'sensor.old_power'"), 49)
	got := query("SELECT state FROM states WHERE entity_id = 'sensor.new_power' ORDER BY ts")
	if fmt.Sprint(got) != "[[101] [7] [9]]" {
		t.Fatalf("new series %v", got)
	}
}

func TestMergeEntities(t *testing.T) {
	f := newFakeHA(t)
	db, query := testSchema(t)
	at := renamed(t, f, settings(f, db, nil))
	p := rename.Pair{Old: "sensor.old_power", New: "sensor.new_power", At: at, Action: rename.Merge}
	before := query("SELECT count(*) FROM state")

	// A dry run reports the work and changes nothing.
	res := applyRenames(t, db, false, p)
	if r := res[0]; r.States != "merged" || r.Moved != 48 || r.Copies != 1 || r.Seed != 1 || r.Repeats != 0 {
		t.Fatalf("dry run %+v", r)
	}
	eq(t, query("SELECT count(*) FROM state"), before[0]...)

	res = applyRenames(t, db, true, p)
	if r := res[0]; r.Moved != 48 || r.Statistics != "old removed (20 hours, all under the new id)" {
		t.Fatalf("apply %+v", r)
	}
	eq(t, query("SELECT count(*) FROM entity WHERE entity_id = 'sensor.old_power'"), 0)
	eq(t, query("SELECT count(*), min(state), max(state) FROM states WHERE entity_id = 'sensor.new_power'"), 50, "101", "9")
	eq(t, query("SELECT count(*) FROM statistic_meta WHERE statistic_id = 'sensor.old_power'"), 0)
	eq(t, query("SELECT count(*) FROM statistics_hourly WHERE statistic_id = 'sensor.new_power'"), 21)

	// Running it again finds nothing to do, and the collector carries on without the old id.
	if r := applyRenames(t, db, true, p)[0]; r.States != "old id not stored" || r.Statistics != "-" {
		t.Fatalf("second run %+v", r)
	}
	mustSync(t, settings(f, db, nil))
	eq(t, query("SELECT count(*) FROM states WHERE entity_id = 'sensor.new_power'"), 50)
}

func TestSplitEntities(t *testing.T) {
	f := newFakeHA(t)
	db, query := testSchema(t)
	at := renamed(t, f, settings(f, db, nil))
	res := applyRenames(t, db, true, rename.Pair{Old: "sensor.old_power", New: "sensor.new_power", At: at, Action: rename.Split})
	// All of the fixture's hourly statistics began before the rename.
	if r := res[0]; r.States != "split" || r.Copies != 1 || r.Moved != 0 ||
		r.Statistics != "new id: 21 hours before the rename removed" {
		t.Fatalf("split %+v", r)
	}
	eq(t, query("SELECT count(*) FROM states WHERE entity_id = 'sensor.old_power'"), 49)
	// The new id keeps its state at the rename and what came after.
	got := query("SELECT state FROM states WHERE entity_id = 'sensor.new_power' ORDER BY ts")
	if fmt.Sprint(got) != "[[101] [9]]" {
		t.Fatalf("new series %v", got)
	}
	eq(t, query("SELECT count(*) FROM statistics_hourly WHERE statistic_id = 'sensor.old_power'"), 20)
	eq(t, query("SELECT count(*) FROM statistics_hourly WHERE statistic_id = 'sensor.new_power'"), 0)
}

func TestMergeOnlyOldStored(t *testing.T) {
	f := newFakeHA(t)
	db, query := testSchema(t)
	f.states["sensor.old_power"] = "W"
	f.history = append(f.history, histRow{"sensor.old_power", testNow.Add(-3 * hour), "1"})
	mustSync(t, settings(f, db, func(s *config.Settings) { s.Statistics = false }))
	res := applyRenames(t, db, true, rename.Pair{Old: "sensor.old_power", New: "sensor.new_power", At: testNow, Action: rename.Merge})
	if res[0].States != "renamed" {
		t.Fatalf("got %+v", res[0])
	}
	eq(t, query("SELECT count(*) FROM states WHERE entity_id = 'sensor.new_power'"), 1)
}

func TestMergeRefusesUnrelatedIDs(t *testing.T) {
	f := newFakeHA(t)
	db, query := testSchema(t)
	at := renamed(t, f, settings(f, db, nil))
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	p := rename.Pair{Old: "sensor.old_power", New: "sensor.new_power", At: at, Action: rename.Merge}
	before := query("SELECT count(*) FROM state")

	// The new id in use long before the rename.
	query("INSERT INTO state SELECT id, $1, 'x', NULL FROM entity WHERE entity_id = 'sensor.new_power'", at.Add(-3*hour))
	if _, err := rename.Apply(ctx, conn, []rename.Pair{p}, true); err == nil {
		t.Fatal("want an error for a new id used before the rename")
	}
	query("DELETE FROM state WHERE ts = $1", at.Add(-3*hour))

	// Rows at the same time that are not copies.
	query("UPDATE state SET state = 'other' WHERE ts = $1 AND entity = (SELECT id FROM entity WHERE entity_id = 'sensor.new_power')",
		testNow.Add(-8*time.Minute))
	if _, err := rename.Apply(ctx, conn, []rename.Pair{p}, true); err == nil {
		t.Fatal("want an error for disagreeing rows")
	}
	eq(t, query("SELECT count(*) FROM state"), before[0]...)
}
