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
	"text/tabwriter"

	"github.com/captainpete/ha-historian/internal/collector"
	"github.com/captainpete/ha-historian/internal/config"
	"github.com/captainpete/ha-historian/internal/rename"
	"github.com/captainpete/ha-historian/internal/store"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

const usage = `Usage: ha-historian [-v] <command> [arguments]

Long-term history for Home Assistant, pulled into PostgreSQL.

Commands:
  migrate   create or upgrade the database schema
  sync      one pass: fill raw history and hourly statistics up to now, then exit
  run       sync continuously (the service)
  status    show what is stored
  version   print the version
  merge-entities [--apply] <map.csv>
            after Home Assistant entity renames, merge or split the stored series (see the README);
            a dry run unless --apply is given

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
	if flag.NArg() < 1 || flag.NArg() > 1 && flag.Arg(0) != "merge-entities" {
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
	case "merge-entities":
		// --apply may come before or after the map, so a misplaced flag never turns into a silent dry run.
		var apply bool
		var files []string
		for _, a := range flag.Args()[1:] {
			switch {
			case a == "-apply" || a == "--apply":
				apply = true
			case len(a) > 1 && a[0] == '-':
				flag.Usage()
				os.Exit(2)
			default:
				files = append(files, a)
			}
		}
		if len(files) != 1 {
			flag.Usage()
			os.Exit(2)
		}
		if err := mergeEntities(ctx, s, files[0], apply); err != nil {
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

func mergeEntities(ctx context.Context, s config.Settings, path string, apply bool) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	pairs, err := rename.ReadMap(f)
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	conn, err := store.Connect(ctx, s.Database)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	results, err := rename.Apply(ctx, conn, pairs, apply)
	if err != nil {
		return err
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "ACTION\tOLD\tNEW\tSTATES\tMOVED\tCOPIES\tSEED\tREPEATS\tSTATISTICS")
	var moved, copies, seeds int64
	for _, r := range results {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%d\t%d\t%d\t%d\t%s\n", r.Action, r.Old, r.New, r.States, r.Moved, r.Copies,
			r.Seed, r.Repeats, r.Statistics)
		moved, copies, seeds = moved+r.Moved, copies+r.Copies, seeds+r.Seed
	}
	w.Flush()
	fmt.Printf("%d pairs: %d rows moved, %d copies dropped, %d seed rows removed\n", len(results), moved, copies, seeds)
	if apply {
		fmt.Println("applied")
	} else {
		fmt.Println("dry run: rolled back, nothing changed; run again with --apply to commit")
	}
	return nil
}

func fail(err error) {
	slog.Error(err.Error())
	os.Exit(1)
}
