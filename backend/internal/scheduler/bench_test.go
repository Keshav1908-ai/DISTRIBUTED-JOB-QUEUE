package scheduler

import (
	"testing"
	"time"
)

// BenchmarkCronNext measures computing a schedule's next run in a DST zone.
func BenchmarkCronNext(b *testing.B) {
	c, err := Parse("*/15 9-17 * * mon-fri")
	if err != nil {
		b.Fatal(err)
	}
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		b.Fatal(err)
	}
	t := time.Date(2026, 3, 7, 12, 0, 0, 0, time.UTC) // spans the March DST change
	b.ReportAllocs()
	for b.Loop() {
		t = c.Next(t, loc)
		if t.Year() > 2030 {
			t = time.Date(2026, 3, 7, 12, 0, 0, 0, time.UTC)
		}
	}
}
