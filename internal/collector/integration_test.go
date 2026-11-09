package collector

// End-to-end against a fake Home Assistant and a real PostgreSQL.
// Set HA_HISTORIAN_TEST_DATABASE to a libpq connection string; each test runs in a throwaway schema.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/jackc/pgx/v5"

	"github.com/captainpete/ha-historian/internal/config"
	"github.com/captainpete/ha-historian/internal/store"
)

var (
	testNow = time.Now().UTC().Truncate(time.Second)
	hour    = time.Hour
)

type histRow struct {
	entity string
	ts     time.Time
	state  string
}

type fakeHA struct {
	mu      sync.Mutex
	states  map[string]string // entity id -> unit ("" for none)
	history []histRow
	stats   map[string][]map[string]any
	down    bool
	srv     *httptest.Server
	t       *testing.T
}

func newFakeHA(t *testing.T) *fakeHA {
	f := &fakeHA{
		states: map[string]string{"sensor.room_temperature": "°C", "sensor.room_humidity": "%", "light.room": ""},
		stats:  map[string][]map[string]any{},
		t:      t,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/states", f.getStates)
	mux.HandleFunc("GET /api/history/period/{start}", f.getHistory)
	mux.HandleFunc("GET /api/websocket", f.websocket)
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeHA) check(w http.ResponseWriter, r *http.Request) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down {
		http.Error(w, "down", http.StatusServiceUnavailable)
		return false
	}
	if r.Header.Get("Authorization") != "Bearer token" {
		f.t.Errorf("bad auth header")
	}
	return true
}

func (f *fakeHA) getStates(w http.ResponseWriter, r *http.Request) {
	if !f.check(w, r) {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []map[string]any
	for e, u := range f.states {
		attrs := map[string]any{}
		if u != "" {
			attrs["unit_of_measurement"] = u
		}
		out = append(out, map[string]any{"entity_id": e, "state": "1", "attributes": attrs})
	}
	json.NewEncoder(w).Encode(out)
}

// getHistory is like Home Assistant's minimal_response history: each series starts with the state at start
// (stamped start), then only rows whose state differs from the previous one. With skip_initial_state it would
// instead start with the first row in the window, whatever its state; the client must not ask for that.
func (f *fakeHA) getHistory(w http.ResponseWriter, r *http.Request) {
	if !f.check(w, r) {
		return
	}
	q := r.URL.Query()
	start, err1 := time.Parse(time.RFC3339Nano, r.PathValue("start"))
	end, err2 := time.Parse(time.RFC3339Nano, q.Get("end_time")) // the client must always send it
	if err1 != nil || err2 != nil || q.Has("skip_initial_state") || !q.Has("minimal_response") {
		f.t.Errorf("bad history request %s", r.URL)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	iso := func(t time.Time) string { return t.Format("2006-01-02T15:04:05.999999-07:00") }
	out := [][]map[string]any{}
	for _, id := range strings.Split(q.Get("filter_entity_id"), ",") {
		var rows []histRow
		for _, h := range f.history {
			if h.entity == id {
				rows = append(rows, h)
			}
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].ts.Before(rows[j].ts) })
		var series []histRow
		prev, havePrev := "", false
		for _, h := range rows {
			if !h.ts.After(start) {
				prev, havePrev = h.state, true
			}
		}
		if havePrev {
			series = append(series, histRow{id, start, prev})
		}
		for _, h := range rows {
			if h.ts.After(start) && !h.ts.After(end) && (!havePrev || h.state != prev) {
				series = append(series, h)
				prev, havePrev = h.state, true
			}
		}
		if len(series) == 0 {
			continue
		}
		js := []map[string]any{{"entity_id": id, "state": series[0].state, "attributes": map[string]any{},
			"last_changed": iso(series[0].ts), "last_updated": iso(series[0].ts)}}
		for _, h := range series[1:] {
			js = append(js, map[string]any{"state": h.state, "last_changed": iso(h.ts)})
		}
		out = append(out, js)
	}
	json.NewEncoder(w).Encode(out)
}

func (f *fakeHA) websocket(w http.ResponseWriter, r *http.Request) {
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer c.CloseNow()
	c.SetReadLimit(-1)
	ctx := r.Context()
	wsjson.Write(ctx, c, map[string]string{"type": "auth_required"})
	var auth map[string]string
	if wsjson.Read(ctx, c, &auth) != nil || auth["access_token"] != "token" {
		f.t.Errorf("bad websocket auth")
		return
	}
	wsjson.Write(ctx, c, map[string]string{"type": "auth_ok"})
	for {
		var m map[string]any
		if wsjson.Read(ctx, c, &m) != nil {
			return
		}
		f.mu.Lock()
		var result any
		if m["type"] == "recorder/list_statistic_ids" {
			var ids []map[string]any
			for s := range f.stats {
				ids = append(ids, map[string]any{"statistic_id": s, "source": "recorder", "has_mean": true,
					"has_sum": false, "statistics_unit_of_measurement": "°C"})
			}
			result = ids
		} else {
			start, _ := time.Parse(time.RFC3339Nano, m["start_time"].(string))
			end, _ := time.Parse(time.RFC3339Nano, m["end_time"].(string))
			res := map[string][]map[string]any{}
			for _, sid := range m["statistic_ids"].([]any) {
				var rows []map[string]any
				for _, row := range f.stats[sid.(string)] {
					ms := row["start"].(float64)
					if ms >= float64(start.UnixMilli()) && ms < float64(end.UnixMilli()) {
						rows = append(rows, row)
					}
				}
				if m["period"] == "month" && len(rows) > 1 {
					rows = rows[:1]
				}
				if len(rows) > 0 {
					res[sid.(string)] = rows
				}
			}
			result = res
		}
		f.mu.Unlock()
		wsjson.Write(ctx, c, map[string]any{"id": m["id"], "type": "result", "success": true, "result": result})
	}
}

func testSchema(t *testing.T) (conninfo string, query func(sql string, args ...any) [][]any) {
	base := os.Getenv("HA_HISTORIAN_TEST_DATABASE")
	if base == "" {
		t.Skip("HA_HISTORIAN_TEST_DATABASE not set")
	}
	ctx := context.Background()
	b := make([]byte, 6)
	rand.Read(b)
	schema := "test_" + hex.EncodeToString(b)
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		admin.Close(ctx)
	})
	conninfo = fmt.Sprintf("%s options='-c search_path=%s'", base, schema)
	query = func(sql string, args ...any) [][]any {
		conn, err := pgx.Connect(ctx, conninfo)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close(ctx)
		rows, err := conn.Query(ctx, sql, args...)
		if err != nil {
			t.Fatal(err)
		}
		var out [][]any
		for rows.Next() {
			v, err := rows.Values()
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, v)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}
	return conninfo, query
}

func settings(f *fakeHA, conninfo string, mod func(*config.Settings)) config.Settings {
	s := config.Settings{HAURL: f.srv.URL, HAToken: "token", Database: conninfo, Include: []string{"*"},
		Interval: time.Minute, Overlap: 10 * time.Minute, Backfill: 30 * 24 * time.Hour, PurgeKeep: 10 * 24 * time.Hour,
		Statistics: true}
	if mod != nil {
		mod(&s)
	}
	return s
}

func mustSync(t *testing.T, s config.Settings) {
	t.Helper()
	ctx := context.Background()
	if _, err := Migrate(ctx, s); err != nil {
		t.Fatal(err)
	}
	if err := SyncOnce(ctx, s, s.Statistics); err != nil {
		t.Fatal(err)
	}
}

func eq(t *testing.T, got [][]any, want ...any) {
	t.Helper()
	if len(got) != 1 || fmt.Sprintf("%v", got[0]) != fmt.Sprintf("%v", want) {
		t.Fatalf("got %v, want [%v]", got, want)
	}
}

func TestBackfillThenResyncIsIdempotent(t *testing.T) {
	f := newFakeHA(t)
	db, query := testSchema(t)
	for i := 0; i < 48; i++ {
		f.history = append(f.history, histRow{"sensor.room_temperature", testNow.Add(-time.Duration(48-i) * hour),
			fmt.Sprint(20 + float64(i)/10)})
	}
	f.history = append(f.history, histRow{"sensor.room_temperature", testNow.Add(-30*hour + 30*time.Minute), "unavailable"})
	f.history = append(f.history, histRow{"light.room", testNow.Add(-5 * hour), "on"})
	s := settings(f, db, func(s *config.Settings) { s.Backfill = 3 * 24 * time.Hour })
	mustSync(t, s)
	mustSync(t, s) // overlap re-reads rows; none may be stored twice
	eq(t, query("SELECT count(*), count(value) FROM state"), 50, 48)
	eq(t, query("SELECT state, value FROM states WHERE entity_id = 'light.room'"), "on", nil)
	eq(t, query("SELECT unit FROM entity WHERE entity_id = 'sensor.room_temperature'"), "°C")
}

func TestGapAfterOutageIsFilled(t *testing.T) {
	f := newFakeHA(t)
	db, query := testSchema(t)
	s := settings(f, db, func(s *config.Settings) { s.Backfill = 24 * time.Hour; s.Statistics = false })
	mustSync(t, s)
	// The collector was away for two days; Home Assistant kept recording.
	query("UPDATE sync_state SET watermark = $1", testNow.Add(-48*hour))
	for i := 0; i < 40; i++ {
		f.history = append(f.history, histRow{"sensor.room_humidity", testNow.Add(-47*hour + time.Duration(i)*hour), fmt.Sprint(50 + i)})
	}
	f.down = true
	if err := SyncOnce(context.Background(), s, false); err == nil {
		t.Fatal("want an error while Home Assistant is down")
	}
	f.down = false
	mustSync(t, s)
	eq(t, query("SELECT count(*) FROM state"), 40)
}

func TestLateRowsInsideOverlapArePickedUp(t *testing.T) {
	f := newFakeHA(t)
	db, query := testSchema(t)
	s := settings(f, db, func(s *config.Settings) { s.Backfill = 24 * time.Hour; s.Statistics = false })
	mustSync(t, s)
	// A row the recorder committed after the last pass, timestamped before that pass ran.
	f.history = append(f.history, histRow{"sensor.room_temperature", time.Now().UTC().Add(-5 * time.Second), "21.0"})
	mustSync(t, s)
	eq(t, query("SELECT count(*) FROM state"), 1)
}

func TestNoRepeatsAtWindowBoundaries(t *testing.T) {
	f := newFakeHA(t)
	db, query := testSchema(t)
	// An update that did not change the state (an attribute change, or a state restored after a restart).
	f.history = append(f.history, histRow{"sensor.room_temperature", testNow.Add(-5 * hour), "20"},
		histRow{"sensor.room_temperature", testNow.Add(-3 * hour), "20"},
		histRow{"sensor.room_temperature", testNow.Add(-1 * hour), "21"})
	s := settings(f, db, func(s *config.Settings) { s.Backfill = 24 * time.Hour; s.Statistics = false })
	mustSync(t, s)
	// Start the next window between the first two rows, so the repeat is the first row inside it.
	query("UPDATE sync_state SET watermark = $1", testNow.Add(-4*hour))
	mustSync(t, s)
	got := query("SELECT state FROM state ORDER BY ts")
	if fmt.Sprintf("%v", got) != "[[20] [21]]" {
		t.Fatalf("got %v", got)
	}
}

func TestStateOlderThanHistoryIsSeeded(t *testing.T) {
	f := newFakeHA(t)
	db, query := testSchema(t)
	// Unchanged since before the backfill starts: Home Assistant knows the state but reports no change.
	f.history = append(f.history, histRow{"sensor.room_temperature", testNow.Add(-72 * hour), "19.5"})
	s := settings(f, db, func(s *config.Settings) { s.Backfill = 24 * time.Hour; s.Statistics = false })
	mustSync(t, s)
	mustSync(t, s)
	got := query("SELECT ts, state FROM state")
	if len(got) != 1 || got[0][1] != "19.5" {
		t.Fatalf("got %v", got)
	}
	// Stamped at the start of the backfill.
	if ts := got[0][0].(time.Time); ts.Before(testNow.Add(-25*hour)) || ts.After(testNow.Add(-23*hour)) {
		t.Fatalf("seed stamped %v", ts)
	}
}

func TestMigration2RemovesStoredRepeats(t *testing.T) {
	db, query := testSchema(t)
	query("CREATE TABLE schema_version (version integer NOT NULL)")
	conn, err := pgx.Connect(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(context.Background(), store.Migrations()[0], pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatal(err)
	}
	conn.Close(context.Background())
	query("INSERT INTO schema_version VALUES (1)")
	query("INSERT INTO entity (entity_id) VALUES ('sensor.a'), ('sensor.b')")
	for i, r := range [][2]string{{"sensor.a", "1"}, {"sensor.a", "1"}, {"sensor.a", "2"}, {"sensor.a", "1"},
		{"sensor.b", "1"}, {"sensor.b", "1"}} {
		query("INSERT INTO state SELECT id, $1, $2, NULL FROM entity WHERE entity_id = $3",
			testNow.Add(time.Duration(i)*hour), r[1], r[0])
	}
	if _, err := Migrate(context.Background(), config.Settings{Database: db}); err != nil {
		t.Fatal(err)
	}
	got := query("SELECT entity, state FROM state ORDER BY ts")
	if fmt.Sprintf("%v", got) != "[[1 1] [1 2] [1 1] [2 1]]" {
		t.Fatalf("got %v", got)
	}
}

func TestHourlyStatistics(t *testing.T) {
	f := newFakeHA(t)
	db, query := testSchema(t)
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	var rows []map[string]any
	for i := 0; i < 24*40; i++ {
		rows = append(rows, map[string]any{"start": float64(base.Add(time.Duration(i) * hour).UnixMilli()),
			"mean": 20.0 + float64(i), "min": 19.0, "max": 25.0})
	}
	f.stats["sensor.room_temperature"] = rows
	s := settings(f, db, func(s *config.Settings) { s.Backfill = 24 * time.Hour })
	mustSync(t, s)
	mustSync(t, s)
	eq(t, query("SELECT count(*), min(start) FROM statistics_hourly"), 960, base.Local())
	// Home Assistant corrected a value: the stored row follows.
	f.mu.Lock()
	rows[len(rows)-1]["mean"] = 99.0
	f.mu.Unlock()
	query("UPDATE statistic_meta SET synced_until = $1", base.Add(24*40*hour))
	mustSync(t, s)
	eq(t, query("SELECT mean FROM statistic_hourly ORDER BY start DESC LIMIT 1"), 99.0)
}
