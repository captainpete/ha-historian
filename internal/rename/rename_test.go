package rename

import (
	"strings"
	"testing"
	"time"
)

func TestReadMap(t *testing.T) {
	pairs, err := ReadMap(strings.NewReader("old,new,renamed_at,action,note\n" +
		"sensor.a,sensor.b,2026-01-02T03:04:05Z,merge,x\n" +
		" light.c , light.d ,2026-01-02T03:04:05+10:00, Split,\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(pairs) != 2 || pairs[0] != (Pair{"sensor.a", "sensor.b", time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), Merge}) ||
		pairs[1].Old != "light.c" || pairs[1].Action != Split || !pairs[1].At.Equal(time.Date(2026, 1, 1, 17, 4, 5, 0, time.UTC)) {
		t.Fatalf("got %+v", pairs)
	}
}

func TestReadMapRejects(t *testing.T) {
	for name, body := range map[string]string{
		"no action column": "old,new,renamed_at\nsensor.a,sensor.b,2026-01-02T03:04:05Z\n",
		"empty action":     "old,new,renamed_at,action\nsensor.a,sensor.b,2026-01-02T03:04:05Z,\n",
		"unknown action":   "old,new,renamed_at,action\nsensor.a,sensor.b,2026-01-02T03:04:05Z,rename\n",
		"bad time":         "old,new,renamed_at,action\nsensor.a,sensor.b,2026-01-02 03:04,merge\n",
		"same id":          "old,new,renamed_at,action\nsensor.a,sensor.a,2026-01-02T03:04:05Z,merge\n",
		"chain":            "old,new,renamed_at,action\nsensor.a,sensor.b,2026-01-02T03:04:05Z,merge\nsensor.b,sensor.c,2026-01-03T03:04:05Z,merge\n",
		"two into one":     "old,new,renamed_at,action\nsensor.a,sensor.c,2026-01-02T03:04:05Z,merge\nsensor.b,sensor.c,2026-01-02T03:04:05Z,merge\n",
		"no rows":          "old,new,renamed_at,action\n",
	} {
		if _, err := ReadMap(strings.NewReader(body)); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
}
