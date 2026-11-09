// Command ha-historian pulls Home Assistant history into PostgreSQL.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/captainpete/ha-historian/internal/collector"
	"github.com/captainpete/ha-historian/internal/config"
	"github.com/captainpete/ha-historian/internal/store"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

const usage = `Usage: ha-historian [-v] <command>

Long-term history for Home Assistant, pulled into PostgreSQL.

Commands:
  migrate   create or upgrade the database schema
  sync      one pass: fill raw history and hourly statistics up to now, then exit
  run       sync continuously (the service)
  status    show what is stored
  version   print the version

Settings come from the environment: HA_URL, HA_TOKEN, HA_HISTORIAN_DATABASE and the other
HA_HISTORIAN_* variables described in the README.
`

const statusSQL = `
SELECT 'states watermark', (SELECT watermark::text FROM sync_state WHERE name = 'states')
UNION ALL SELECT 'entities', count(*)::text FROM entity
UNION ALL SELECT 'state rows', count(*)::text FROM state
UNION ALL SELECT 'state range', min(ts)::text || ' .. ' || max(ts)::text FROM state
UNION ALL SELECT 'statistic series', count(*)::text FROM statistic_meta
UNION ALL SELECT 'hourly statistic rows', count(*)::text FROM statistic_hourly
UNION ALL SELECT 'hourly statistic range', min(start)::text || ' .. ' || max(start)::text FROM statistic_hourly`

func main() {
	verbose := flag.Bool("v", false, "verbose logging")
	flag.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	flag.Parse()
	if flag.NArg() != 1 {
		flag.Usage()
		os.Exit(2)
	}
	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})))

	cmd := flag.Arg(0)
	if cmd == "version" {
		fmt.Println(version)
		return
	}
	s, err := config.FromEnv(nil)
	if err != nil {
		fail(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	switch cmd {
	case "migrate":
		v, err := collector.Migrate(ctx, s)
		if err != nil {
			fail(err)
		}
		fmt.Printf("schema version %d\n", v)
	case "sync":
		if _, err := collector.Migrate(ctx, s); err != nil {
			fail(err)
		}
		if err := collector.SyncOnce(ctx, s, s.Statistics); err != nil {
			fail(err)
		}
	case "run":
		slog.Info("starting", "version", version)
		if err := collector.Run(ctx, s); err != nil {
			fail(err)
		}
	case "status":
		if err := status(ctx, s); err != nil {
			fail(err)
		}
	default:
		flag.Usage()
		os.Exit(2)
	}
}

func status(ctx context.Context, s config.Settings) error {
	conn, err := store.Connect(ctx, s.Database)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	rows, err := conn.Query(ctx, statusSQL)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var value *string
		if err := rows.Scan(&name, &value); err != nil {
			return err
		}
		v := "-"
		if value != nil {
			v = *value
		}
		fmt.Printf("%-24s %s\n", name, v)
	}
	return rows.Err()
}

func fail(err error) {
	slog.Error(err.Error())
	os.Exit(1)
}
