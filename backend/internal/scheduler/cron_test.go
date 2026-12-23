package scheduler

import (
	"testing"
	"time"
)

func mustParse(t *testing.T, e string) *Cron {
	t.Helper()
	c, err := Parse(e)
	if err != nil {
		t.Fatalf("parse %q: %v", e, err)
	}
	return c
}

func at(s string) time.Time {
	t, err := time.Parse("2006-01-02 15:04", s)
	if err != nil {
		panic(err)
	}
	return t
}

func TestNext(t *testing.T) {
	cases := []struct{ expr, after, want string }{
		{"* * * * *", "2026-03-10 10:15", "2026-03-10 10:16"},
		{"*/15 * * * *", "2026-03-10 10:15", "2026-03-10 10:30"},
		{"30 9 * * *", "2026-03-10 10:00", "2026-03-11 09:30"},
		{"0 0 1 * *", "2026-03-10 10:00", "2026-04-01 00:00"},
		{"0 9 * * MON-FRI", "2026-03-13 10:00", "2026-03-16 09:00"}, // Fri 10:00 -> Mon
		{"0 0 * * 7", "2026-03-10 10:00", "2026-03-15 00:00"},       // 7 = Sunday
		{"0 12 1,15 * *", "2026-03-02 00:00", "2026-03-15 12:00"},
		{"5/20 * * * *", "2026-03-10 10:06", "2026-03-10 10:25"},
		{"0 0 29 2 *", "2026-03-01 00:00", "2028-02-29 00:00"}, // leap day
		{"0 0 1 JAN *", "2026-03-01 00:00", "2027-01-01 00:00"},
		{"@hourly", "2026-03-10 10:59", "2026-03-10 11:00"},
		// Both day fields restricted: OR semantics (the 13th OR any Friday).
		{"0 0 13 * 5", "2026-03-01 00:00", "2026-03-06 00:00"},
	}
	for _, c := range cases {
		got := mustParse(t, c.expr).Next(at(c.after), time.UTC)
		if !got.Equal(at(c.want)) {
			t.Errorf("%q after %s = %s, want %s", c.expr, c.after, got.Format("2006-01-02 15:04 Mon"), c.want)
		}
	}
	if got := mustParse(t, "0 0 30 2 *").Next(at("2026-01-01 00:00"), time.UTC); !got.IsZero() {
		t.Errorf("impossible date should never fire, got %s", got)
	}
}

func TestNextInTimezoneAcrossDST(t *testing.T) {
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	c := mustParse(t, "30 2 * * *") // 02:30 does not exist on 2026-03-08 in New York
	got := c.Next(time.Date(2026, 3, 7, 12, 0, 0, 0, ny), ny)
	if got.IsZero() || got.Before(time.Date(2026, 3, 8, 0, 0, 0, 0, ny)) {
		t.Fatalf("DST spring-forward: %s", got)
	}
	runs := mustParse(t, "0 * * * *").NextN(time.Date(2026, 11, 1, 0, 30, 0, 0, ny), ny, 4) // fall-back day
	for i := 1; i < len(runs); i++ {
		if !runs[i].After(runs[i-1]) {
			t.Fatalf("runs not strictly increasing across fall-back: %v", runs)
		}
	}
	nine := mustParse(t, "0 9 * * *").Next(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC), ny)
	if nine.In(ny).Hour() != 9 {
		t.Fatalf("timezone not applied: %s", nine.In(ny))
	}
}

func TestParseErrors(t *testing.T) {
	for _, e := range []string{"", "* * * *", "60 * * * *", "* 24 * * *", "* * 0 * *", "* * * 13 *",
		"* * * * 8", "*/0 * * * *", "5-1 * * * *", "a * * * *", "1,,2 * * * *", "* * * FOO *"} {
		if _, err := Parse(e); err == nil {
			t.Errorf("%q should be rejected", e)
		}
	}
}

func TestDescribe(t *testing.T) {
	cases := map[string]string{
		"* * * * *":       "Every minute",
		"*/5 * * * *":     "Every 5 minutes",
		"0 * * * *":       "At minute 0 past every hour",
		"30 9 * * *":      "At 09:30 every day",
		"0 9 * * 1-5":     "At 09:00, Monday through Friday",
		"0 9 * * MON,FRI": "At 09:00, Monday and Friday",
		"0 0 1 * *":       "At 00:00, on day 1 of the month",
		"0 0 1 1 *":       "At 00:00, on day 1 of the month, in January",
		"15 */6 * * *":    "At minute 15 past every 6 hours",
		"@daily":          "Every day at midnight",
	}
	for e, want := range cases {
		if got := Describe(e); got != want {
			t.Errorf("Describe(%q) = %q, want %q", e, got, want)
		}
	}
}
