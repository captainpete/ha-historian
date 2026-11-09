// Package config reads settings from the environment (a systemd EnvironmentFile works well).
package config

import (
	"fmt"
	"os"
	"path"
	"strconv"
	"strings"
	"time"
)

type Settings struct {
	HAURL   string
	HAToken string
	// libpq-style connection string; empty means the PG* environment variables and defaults.
	Database string
	Include  []string
	Exclude  []string
	// Time between sync passes in `run`.
	Interval time.Duration
	// Each pass re-reads this much history before the last watermark, so rows the recorder committed late
	// (its commit interval, a backlog, a small clock skew) are still picked up. Duplicates are ignored.
	Overlap time.Duration
	// How far back the first pass asks for raw history. Home Assistant returns what it still has.
	Backfill time.Duration
	// Home Assistant's purge window (recorder purge_keep_days); used only to warn about unrecoverable gaps.
	PurgeKeep  time.Duration
	Statistics bool
}

// String leaves the token out, so Settings can be logged.
func (s Settings) String() string {
	return fmt.Sprintf("Settings{HAURL:%s Include:%v Exclude:%v Interval:%s}", s.HAURL, s.Include, s.Exclude, s.Interval)
}

func list(v string) []string {
	var out []string
	for _, p := range strings.Split(v, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// FromEnv reads Settings using lookup (os.LookupEnv when nil).
func FromEnv(lookup func(string) (string, bool)) (Settings, error) {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	get := func(k, def string) string {
		if v, ok := lookup(k); ok {
			return v
		}
		return def
	}
	s := Settings{}
	for _, k := range []string{"HA_URL", "HA_TOKEN"} {
		if v, ok := lookup(k); !ok || v == "" {
			return s, fmt.Errorf("%s is not set", k)
		}
	}
	s.HAURL = strings.TrimRight(get("HA_URL", ""), "/")
	s.HAToken = get("HA_TOKEN", "")
	const p = "HA_HISTORIAN_"
	s.Database = get(p+"DATABASE", "")
	if s.Include = list(get(p+"INCLUDE", "")); len(s.Include) == 0 {
		s.Include = []string{"*"}
	}
	s.Exclude = list(get(p+"EXCLUDE", ""))
	for _, d := range []struct {
		dst  *time.Duration
		key  string
		def  string
		unit time.Duration
	}{
		{&s.Interval, "INTERVAL", "60", time.Second},
		{&s.Overlap, "OVERLAP", "600", time.Second},
		{&s.Backfill, "BACKFILL_DAYS", "30", 24 * time.Hour},
		{&s.PurgeKeep, "PURGE_KEEP_DAYS", "10", 24 * time.Hour},
	} {
		f, err := strconv.ParseFloat(get(p+d.key, d.def), 64)
		if err != nil {
			return s, fmt.Errorf("%s%s: %w", p, d.key, err)
		}
		*d.dst = time.Duration(f * float64(d.unit))
	}
	switch strings.ToLower(get(p+"STATISTICS", "1")) {
	case "0", "false", "no", "off":
	default:
		s.Statistics = true
	}
	return s, nil
}

// Wanted reports whether an entity (or statistic) id passes the include/exclude globs.
func (s Settings) Wanted(id string) bool {
	match := func(pats []string) bool {
		for _, p := range pats {
			if ok, _ := path.Match(p, id); ok {
				return true
			}
		}
		return false
	}
	return match(s.Include) && !match(s.Exclude)
}
