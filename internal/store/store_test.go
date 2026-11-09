package store

import "testing"

func TestNumber(t *testing.T) {
	for s, want := range map[string]any{
		"21.5": 21.5, "-3": -3.0, " 7 ": 7.0, "1e3": 1000.0,
		"unavailable": nil, "on": nil, "nan": nil, "inf": nil, "-Infinity": nil, "1e400": nil, "0x1p4": nil, "": nil,
	} {
		v, ok := Number(s)
		if want == nil && ok || want != nil && (!ok || v != want.(float64)) {
			t.Errorf("Number(%q) = %v, %v", s, v, ok)
		}
	}
}

func TestMigrationsEmbedded(t *testing.T) {
	m := Migrations()
	if len(m) != 2 || len(m[0]) < 100 {
		t.Fatalf("migrations: %d", len(m))
	}
}
