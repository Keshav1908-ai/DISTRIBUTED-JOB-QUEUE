// Package scheduler owns recurring jobs: a cron expression parser, the
// Scheduler that fires due schedules, and the schedule management service.
package scheduler

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	_ "time/tzdata" // embed the IANA database so timezones work on any OS
)

// Cron is a parsed standard 5-field cron expression:
//
//	minute hour day-of-month month day-of-week
//
// Supports *, lists (1,5), ranges (1-5), steps (*/15, 0-30/10, 5/10), month
// and weekday names (JAN, MON) and the macros @yearly @annually @monthly
// @weekly @daily @midnight @hourly. Day-of-week 0 and 7 are Sunday. As in
// Vixie cron, when both day fields are restricted a day matches if EITHER
// matches; if one is '*' both must match.
type Cron struct {
	expr                          string
	minute, hour, dom, month, dow uint64
	domStar, dowStar              bool
}

var macros = map[string]string{
	"@yearly": "0 0 1 1 *", "@annually": "0 0 1 1 *", "@monthly": "0 0 1 * *",
	"@weekly": "0 0 * * 0", "@daily": "0 0 * * *", "@midnight": "0 0 * * *", "@hourly": "0 * * * *",
}

type fieldSpec struct {
	name     string
	min, max int
	names    map[string]int
}

var (
	monthNames = map[string]int{"JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
		"JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12}
	dayNames = map[string]int{"SUN": 0, "MON": 1, "TUE": 2, "WED": 3, "THU": 4, "FRI": 5, "SAT": 6}
	specs    = [5]fieldSpec{
		{"minute", 0, 59, nil}, {"hour", 0, 23, nil}, {"day-of-month", 1, 31, nil},
		{"month", 1, 12, monthNames}, {"day-of-week", 0, 7, dayNames},
	}
)

// Parse validates and compiles expr.
func Parse(expr string) (*Cron, error) {
	e := strings.TrimSpace(expr)
	if m, ok := macros[strings.ToLower(e)]; ok {
		e = m
	}
	parts := strings.Fields(e)
	if len(parts) != 5 {
		return nil, fmt.Errorf("cron expression must have 5 fields (minute hour day-of-month month day-of-week), got %d", len(parts))
	}
	c := &Cron{expr: strings.TrimSpace(expr)}
	dst := [5]*uint64{&c.minute, &c.hour, &c.dom, &c.month, &c.dow}
	for i, p := range parts {
		bits, err := parseField(p, specs[i])
		if err != nil {
			return nil, err
		}
		*dst[i] = bits
	}
	if c.dow&(1<<7) != 0 { // 7 is Sunday too
		c.dow |= 1
		c.dow &^= 1 << 7
	}
	c.domStar = strings.HasPrefix(parts[2], "*")
	c.dowStar = strings.HasPrefix(parts[4], "*")
	return c, nil
}

func parseField(f string, s fieldSpec) (uint64, error) {
	var bits uint64
	for _, part := range strings.Split(f, ",") {
		if part == "" {
			return 0, fmt.Errorf("%s: empty list element in %q", s.name, f)
		}
		rng, stepStr, hasStep := strings.Cut(part, "/")
		step := 1
		if hasStep {
			n, err := strconv.Atoi(stepStr)
			if err != nil || n <= 0 {
				return 0, fmt.Errorf("%s: invalid step %q", s.name, stepStr)
			}
			step = n
		}
		var lo, hi int
		switch {
		case rng == "*":
			lo, hi = s.min, s.max
		case strings.Contains(rng, "-"):
			a, b, _ := strings.Cut(rng, "-")
			var err error
			if lo, err = value(a, s); err != nil {
				return 0, err
			}
			if hi, err = value(b, s); err != nil {
				return 0, err
			}
		default:
			v, err := value(rng, s)
			if err != nil {
				return 0, err
			}
			lo, hi = v, v
			if hasStep {
				hi = s.max // "5/10" means 5-max/10
			}
		}
		if lo > hi {
			return 0, fmt.Errorf("%s: range %d-%d is reversed", s.name, lo, hi)
		}
		for v := lo; v <= hi; v += step {
			bits |= 1 << uint(v)
		}
	}
	return bits, nil
}

func value(v string, s fieldSpec) (int, error) {
	if s.names != nil {
		if n, ok := s.names[strings.ToUpper(v)]; ok {
			return n, nil
		}
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s: invalid value %q", s.name, v)
	}
	if n < s.min || n > s.max {
		return 0, fmt.Errorf("%s: %d out of range %d-%d", s.name, n, s.min, s.max)
	}
	return n, nil
}

func has(bits uint64, v int) bool { return bits&(1<<uint(v)) != 0 }

func (c *Cron) dayMatches(t time.Time) bool {
	d, w := has(c.dom, t.Day()), has(c.dow, int(t.Weekday()))
	if c.domStar || c.dowStar {
		return d && w
	}
	return d || w
}

// Next returns the first matching minute strictly after `after`, evaluated
// in loc. It returns the zero time if nothing matches within 5 years
// (e.g. "0 0 30 2 *").
func (c *Cron) Next(after time.Time, loc *time.Location) time.Time {
	if loc == nil {
		loc = time.UTC
	}
	// Step in absolute time: rebuilding the start with time.Date would pick
	// the earlier instant of an ambiguous wall-clock time on DST fall-back
	// and could return a time before `after`. (All zone offsets are whole
	// minutes, so absolute minute truncation is wall-clock aligned.)
	t := after.Truncate(time.Minute).Add(time.Minute).In(loc)
	limit := t.AddDate(5, 0, 0)
	// advance guarantees forward progress even across DST transitions,
	// where time.Date can normalise to an earlier instant.
	advance := func(next time.Time) {
		if !next.After(t) {
			next = t.Add(time.Minute)
		}
		t = next
	}
	for t.Before(limit) {
		switch {
		case !has(c.month, int(t.Month())):
			advance(time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, loc))
		case !c.dayMatches(t):
			advance(time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, loc))
		case !has(c.hour, t.Hour()):
			advance(time.Date(t.Year(), t.Month(), t.Day(), t.Hour()+1, 0, 0, 0, loc))
		case !has(c.minute, t.Minute()):
			advance(t.Add(time.Minute).Truncate(time.Minute))
		default:
			return t
		}
	}
	return time.Time{}
}

// NextN returns up to n upcoming run times.
func (c *Cron) NextN(after time.Time, loc *time.Location, n int) []time.Time {
	var out []time.Time
	t := after
	for i := 0; i < n; i++ {
		t = c.Next(t, loc)
		if t.IsZero() {
			break
		}
		out = append(out, t)
	}
	return out
}

// ---- human-readable descriptions ----

var (
	monthLong = []string{"", "January", "February", "March", "April", "May", "June", "July", "August",
		"September", "October", "November", "December"}
	dayLong = []string{"Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"}
)

// Describe renders a valid expression in plain English, e.g.
// "*/15 * * * *" → "Every 15 minutes", "30 9 * * 1-5" → "At 09:30, Monday
// through Friday".
func Describe(expr string) string {
	e := strings.TrimSpace(expr)
	switch strings.ToLower(e) {
	case "@yearly", "@annually":
		return "Once a year, at 00:00 on January 1"
	case "@monthly":
		return "At 00:00 on the first day of every month"
	case "@weekly":
		return "At 00:00 every Sunday"
	case "@daily", "@midnight":
		return "Every day at midnight"
	case "@hourly":
		return "At the start of every hour"
	}
	p := strings.Fields(e)
	if len(p) != 5 {
		return e
	}
	min, hour, dom, mon, dow := p[0], p[1], p[2], p[3], p[4]
	num := func(s string) bool { _, err := strconv.Atoi(s); return err == nil }

	var timePart string
	switch {
	case min == "*" && hour == "*":
		timePart = "Every minute"
	case strings.HasPrefix(min, "*/") && hour == "*":
		timePart = "Every " + strings.TrimPrefix(min, "*/") + " minutes"
	case num(min) && hour == "*":
		timePart = fmt.Sprintf("At minute %s past every hour", min)
	case num(min) && strings.HasPrefix(hour, "*/"):
		timePart = fmt.Sprintf("At minute %s past every %s hours", min, strings.TrimPrefix(hour, "*/"))
	case num(min) && num(hour):
		h, _ := strconv.Atoi(hour)
		m, _ := strconv.Atoi(min)
		timePart = fmt.Sprintf("At %02d:%02d", h, m)
	case num(min) && !strings.ContainsAny(hour, "*/"):
		timePart = fmt.Sprintf("At minute %s past hour %s", min, listText(hour, nil))
	default:
		timePart = fmt.Sprintf("At %s, %s", fieldText(min, "minute", nil), fieldText(hour, "hour", nil))
	}

	var parts []string
	if dom != "*" {
		parts = append(parts, "on "+fieldText(dom, "day-of-month", nil))
	}
	if mon != "*" {
		parts = append(parts, "in "+fieldText(mon, "month", monthLong))
	}
	if dow != "*" {
		parts = append(parts, fieldText(dow, "day-of-week", dayLong))
	}
	if len(parts) == 0 {
		if num(min) && num(hour) {
			return timePart + " every day"
		}
		return timePart
	}
	return timePart + ", " + strings.Join(parts, ", ")
}

func fieldText(f, unit string, names []string) string {
	switch {
	case f == "*":
		return "every " + unit
	case strings.HasPrefix(f, "*/"):
		return fmt.Sprintf("every %s %ss", strings.TrimPrefix(f, "*/"), unit)
	}
	if unit == "day-of-month" {
		return "day " + listText(f, nil) + " of the month"
	}
	if names == nil {
		return unit + " " + listText(f, nil)
	}
	return listText(f, names)
}

func listText(f string, names []string) string {
	name := func(v string) string {
		if names == nil {
			return v
		}
		if n, err := strconv.Atoi(v); err == nil && n >= 0 && n < len(names) {
			return names[n]
		}
		u := strings.ToUpper(v)
		if n, ok := dayNames[u]; ok && len(names) == len(dayLong) {
			return names[n]
		}
		if n, ok := monthNames[u]; ok && len(names) == len(monthLong) {
			return names[n]
		}
		return v
	}
	var items []string
	for _, part := range strings.Split(f, ",") {
		if a, b, ok := strings.Cut(part, "-"); ok && !strings.Contains(part, "/") {
			items = append(items, name(a)+" through "+name(b))
			continue
		}
		items = append(items, name(part))
	}
	switch len(items) {
	case 1:
		return items[0]
	case 2:
		return items[0] + " and " + items[1]
	}
	return strings.Join(items[:len(items)-1], ", ") + " and " + items[len(items)-1]
}
