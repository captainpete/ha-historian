// Package collector runs sync passes: pull what Home Assistant has that the database lacks.
//
// Raw states come only from the recorder's history API, never from live events. A pass reads history from
// (watermark - overlap) to now, so a pass that runs after an outage of any length below the purge window fills
// the whole gap, and re-read rows are dropped by the (entity, last_changed) primary key. There is a single
// source of truth for every row, so nothing is counted twice.
package collector

import (
	"context"
	"log/slog"
	"net/http"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/captainpete/ha-historian/internal/config"
	"github.com/captainpete/ha-historian/internal/ha"
	"github.com/captainpete/ha-historian/internal/store"
)

const (
	HistoryWindow     = 24 * time.Hour
	StatisticsWindow  = 30 * 24 * time.Hour
	StatisticsBatch   = 50
	StatisticsOverlap = 3 * time.Hour
	StatisticsEvery   = 15 * time.Minute
	httpTimeout       = 10 * time.Minute
)

var epoch = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

// now is replaceable in tests.
var now = func() time.Time { return time.Now().UTC() }

func SyncStates(ctx context.Context, conn *pgx.Conn, client *ha.Client, s config.Settings) (int64, error) {
	t0 := now()
	all, err := client.States(ctx)
	if err != nil {
		return 0, err
	}
	var current []ha.State
	ids := map[string]bool{}
	for _, st := range all {
		if s.Wanted(st.EntityID) {
			current = append(current, st)
			ids[st.EntityID] = true
		}
	}
	if err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error { return store.UpsertEntities(ctx, tx, current) }); err != nil {
		return 0, err
	}
	known, err := store.EntityIDs(ctx, conn)
	if err != nil {
		return 0, err
	}
	for _, id := range known {
		if s.Wanted(id) {
			ids[id] = true
		}
	}
	entityIDs := make([]string, 0, len(ids))
	for id := range ids {
		entityIDs = append(entityIDs, id)
	}
	sort.Strings(entityIDs)

	watermark, err := store.GetWatermark(ctx, conn, "states")
	if err != nil {
		return 0, err
	}
	var start time.Time
	if watermark == nil {
		start = t0.Add(-s.Backfill)
		slog.Info("first sync: backfilling raw history", "from", start.Format(time.RFC3339))
	} else {
		start = watermark.Add(-s.Overlap)
		if t0.Sub(*watermark) > s.PurgeKeep {
			slog.Warn("last sync was longer ago than Home Assistant's purge window: history it has already "+
				"purged cannot be recovered", "last_sync", watermark.Format(time.RFC3339), "purge_keep", s.PurgeKeep)
		}
	}

	var inserted int64
	for t := start; t.Before(t0); {
		end := t.Add(HistoryWindow)
		if end.After(t0) {
			end = t0
		}
		rows, err := client.History(ctx, entityIDs, t, end)
		if err != nil {
			return inserted, err
		}
		// A row at or before t is Home Assistant's state at t, not a change. Keep it only where nothing here says
		// what the state was at t yet (the first backfill, a new entity): it then marks "known to be this from t".
		var atStart []string
		for _, r := range rows {
			if !r.TS.After(t) {
				atStart = append(atStart, r.EntityID)
			}
		}
		seed, err := store.Unseeded(ctx, conn, atStart, t)
		if err != nil {
			return inserted, err
		}
		kept := rows[:0]
		for _, r := range rows {
			if r.TS.After(t) || seed[r.EntityID] {
				kept = append(kept, r)
			}
		}
		rows = kept
		err = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
			n, err := store.InsertStates(ctx, tx, rows)
			inserted += n
			if err != nil {
				return err
			}
			return store.SetWatermark(ctx, tx, "states", end)
		})
		if err != nil {
			return inserted, err
		}
		t = end
	}
	return inserted, nil
}

func SyncStatistics(ctx context.Context, conn *pgx.Conn, client *ha.Client, s config.Settings) (int64, error) {
	t0 := now()
	ws, err := client.WebSocket(ctx)
	if err != nil {
		return 0, err
	}
	defer ws.Close()

	all, err := ws.StatisticIDs(ctx)
	if err != nil {
		return 0, err
	}
	var metas []ha.StatisticMeta
	var ids []string
	for _, m := range all {
		if s.Wanted(m.StatisticID) {
			metas = append(metas, m)
			ids = append(ids, m.StatisticID)
		}
	}
	if err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error { return store.UpsertStatisticMeta(ctx, tx, metas) }); err != nil {
		return 0, err
	}
	points, err := store.StatisticSyncPoints(ctx, conn, ids)
	if err != nil {
		return 0, err
	}

	// Series synced to the same point are fetched together; in steady state that is all of them.
	groups := map[time.Time][]string{}
	var never []string
	for sid, synced := range points {
		if synced == nil {
			never = append(never, sid)
		} else {
			groups[*synced] = append(groups[*synced], sid)
		}
	}
	type group struct {
		synced *time.Time
		ids    []string
	}
	var ordered []group
	for synced, g := range groups {
		ordered = append(ordered, group{&synced, g})
	}
	if len(never) > 0 {
		ordered = append(ordered, group{nil, never})
	}

	var changed int64
	for _, g := range ordered {
		sort.Strings(g.ids)
		var start time.Time
		if g.synced == nil {
			first := time.Time{}
			for _, batch := range ha.Chunks(g.ids, StatisticsBatch) {
				monthly, err := ws.Statistics(ctx, batch, epoch, t0, "month")
				if err != nil {
					return changed, err
				}
				for _, r := range monthly {
					if first.IsZero() || r.Start.Before(first) {
						first = r.Start
					}
				}
			}
			if first.IsZero() {
				continue
			}
			start = first
			slog.Info("backfilling hourly statistics", "series", len(g.ids), "from", start.Format("2006-01-02"))
		} else {
			start = g.synced.Add(-StatisticsOverlap)
		}
		for t := start; t.Before(t0); {
			end := t.Add(StatisticsWindow)
			if end.After(t0) {
				end = t0
			}
			var rows []ha.StatisticRow
			for _, batch := range ha.Chunks(g.ids, StatisticsBatch) {
				got, err := ws.Statistics(ctx, batch, t, end, "hour")
				if err != nil {
					return changed, err
				}
				rows = append(rows, got...)
			}
			err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
				n, err := store.UpsertStatistics(ctx, tx, rows)
				changed += n
				if err != nil {
					return err
				}
				return store.SetStatisticSynced(ctx, tx, g.ids, end)
			})
			if err != nil {
				return changed, err
			}
			t = end
		}
	}
	return changed, nil
}

func NewClient(s config.Settings) *ha.Client {
	return ha.New(&http.Client{Timeout: httpTimeout}, s.HAURL, s.HAToken)
}

func Migrate(ctx context.Context, s config.Settings) (int, error) {
	conn, err := store.Connect(ctx, s.Database)
	if err != nil {
		return 0, err
	}
	defer conn.Close(context.Background())
	return store.Migrate(ctx, conn)
}

// SyncOnce runs one pass of raw states and, when statistics is true, hourly statistics.
func SyncOnce(ctx context.Context, s config.Settings, statistics bool) error {
	conn, err := store.Connect(ctx, s.Database)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	client := NewClient(s)
	n, err := SyncStates(ctx, conn, client, s)
	if err != nil {
		return err
	}
	slog.Info("states", "new_rows", n)
	if statistics {
		n, err := SyncStatistics(ctx, conn, client, s)
		if err != nil {
			return err
		}
		slog.Info("hourly statistics", "rows_written", n)
	}
	return nil
}

// Run syncs until ctx is cancelled. Any failure (Home Assistant restarting, the database away) is logged and
// retried on the next pass; the watermark only moves when rows are committed, so nothing is skipped.
func Run(ctx context.Context, s config.Settings) error {
	if _, err := Migrate(ctx, s); err != nil {
		return err
	}
	var lastStatistics time.Time
	for {
		started := now()
		due := s.Statistics && (lastStatistics.IsZero() || started.Sub(lastStatistics) >= StatisticsEvery)
		if err := SyncOnce(ctx, s, due); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			slog.Warn("sync failed, retrying", "in", s.Interval, "error", err)
		} else if due {
			lastStatistics = started
		}
		wait := s.Interval - now().Sub(started)
		if wait < time.Second {
			wait = time.Second
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
	}
}
