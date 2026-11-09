package config

import (
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func TestDefaults(t *testing.T) {
	s, err := FromEnv(env(map[string]string{"HA_URL": "http://ha:8123/", "HA_TOKEN": "secret"}))
	if err != nil {
		t.Fatal(err)
	}
	if s.HAURL != "http://ha:8123" || len(s.Include) != 1 || s.Include[0] != "*" || len(s.Exclude) != 0 {
		t.Fatalf("unexpected %+v", s)
	}
	if s.Interval != time.Minute || s.Overlap != 10*time.Minute || s.Backfill != 30*24*time.Hour ||
		s.PurgeKeep != 10*24*time.Hour || !s.Statistics {
		t.Fatalf("unexpected durations %+v", s)
	}
	if strings.Contains(s.String(), "secret") {
		t.Fatal("token in String()")
	}
}

func TestMissing(t *testing.T) {
	if _, err := FromEnv(env(map[string]string{"HA_URL": "x"})); err == nil {
		t.Fatal("want error without HA_TOKEN")
	}
}

func TestOverrides(t *testing.T) {
	s, err := FromEnv(env(map[string]string{"HA_URL": "x", "HA_TOKEN": "t", "HA_HISTORIAN_INTERVAL": "2.5",
		"HA_HISTORIAN_BACKFILL_DAYS": "1.5", "HA_HISTORIAN_STATISTICS": "off"}))
	if err != nil {
		t.Fatal(err)
	}
	if s.Interval != 2500*time.Millisecond || s.Backfill != 36*time.Hour || s.Statistics {
		t.Fatalf("unexpected %+v", s)
	}
}

func TestWanted(t *testing.T) {
	s := Settings{Include: []string{"sensor.*", "binary_sensor.door_*"}, Exclude: []string{"sensor.*_battery"}}
	for id, want := range map[string]bool{
		"sensor.kitchen_temperature": true, "sensor.kitchen_battery": false,
		"binary_sensor.door_front": true, "light.kitchen": false,
	} {
		if s.Wanted(id) != want {
			t.Errorf("Wanted(%q) = %v", id, !want)
		}
	}
}
