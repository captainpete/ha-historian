package ha

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

func TestParseMinimalHistory(t *testing.T) {
	body := []byte(`[
	  [{"entity_id": "sensor.a", "state": "1", "attributes": {}, "last_changed": "2026-01-01T00:00:00+00:00",
	    "last_updated": "2026-01-01T00:00:00+00:00"},
	   {"state": "2", "last_changed": "2026-01-01T00:05:00.123456+00:00"}],
	  [],
	  [{"entity_id": "sensor.b", "state": "x", "last_changed": "2026-01-01T01:00:00+00:00"}]
	]`)
	rows, err := ParseHistory(body)
	if err != nil {
		t.Fatal(err)
	}
	want := []StateRow{
		{"sensor.a", time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), "1"},
		{"sensor.a", time.Date(2026, 1, 1, 0, 5, 0, 123456000, time.UTC), "2"},
		{"sensor.b", time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC), "x"},
	}
	if !reflect.DeepEqual(rows, want) {
		t.Fatalf("got %+v", rows)
	}
}

func TestParseStatistics(t *testing.T) {
	var result map[string][]json.RawMessage
	json.Unmarshal([]byte(`{"sensor.a": [{"start": 1704067200000, "end": 1704070800000, "mean": 1.5, "sum": null}]}`), &result)
	rows, err := ParseStatistics(result)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].StatisticID != "sensor.a" || !rows[0].Start.Equal(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)) ||
		*rows[0].Mean != 1.5 || rows[0].Sum != nil || rows[0].Min != nil {
		t.Fatalf("got %+v", rows)
	}
}

func TestChunks(t *testing.T) {
	if got := Chunks([]int{0, 1, 2, 3, 4}, 2); !reflect.DeepEqual(got, [][]int{{0, 1}, {2, 3}, {4}}) {
		t.Fatalf("got %v", got)
	}
	if got := Chunks([]int{}, 2); len(got) != 0 {
		t.Fatalf("got %v", got)
	}
}

func TestISO(t *testing.T) {
	ts := time.Date(2026, 1, 1, 10, 0, 0, 123456789, time.FixedZone("AEST", 10*3600))
	if got := iso(ts); got != "2026-01-01T00:00:00.123456+00:00" {
		t.Fatalf("got %s", got)
	}
}
