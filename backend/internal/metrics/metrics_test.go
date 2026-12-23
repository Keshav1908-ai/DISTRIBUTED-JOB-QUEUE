package metrics

import (
	"testing"
	"time"

	"queueflow/internal/domain"
)

func TestClassify(t *testing.T) {
	cases := []struct {
		as       domain.AttemptStatus
		msg      string
		att, max int
		want     string
	}{
		{domain.AttemptTimedOut, "execution timed out after 3s", 0, 0, CatTimeout},
		{domain.AttemptFailed, "upstream API timed out (attempt 1/4)", 0, 0, CatError}, // handler text, not a timeout
		{domain.AttemptFailed, "upstream API timed out (attempt 4/4)", 4, 4, CatRetriesExhausted},
		{domain.AttemptAbandoned, "lease expired: worker-1 held the lease and stopped responding", 0, 0, CatWorkerLost},
		{domain.AttemptFailed, "handler panic: assignment to entry in nil map", 1, 4, CatPanic},
		{domain.AttemptFailed, `no handler registered for job type "x"`, 1, 4, CatNoHandler},
		{domain.AttemptFailed, "invalid payload: customer does not exist", 1, 4, CatUnrecoverable},
		{domain.AttemptCancelled, "cancelled by request", 0, 0, CatCancelled},
	}
	for _, c := range cases {
		if got := Classify(c.as, c.msg, c.att, c.max); got != c.want {
			t.Errorf("Classify(%s, %q, %d/%d) = %s, want %s", c.as, c.msg, c.att, c.max, got, c.want)
		}
	}
}

func TestParseRangeAndPercentiles(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 34, 56, 0, time.UTC)
	r, err := ParseRange("1h", now)
	if err != nil || r.n() != 60 || r.Bucket != time.Minute || r.To.Before(now) || r.To.Sub(now) > time.Minute {
		t.Fatalf("range: %+v %v", r, err)
	}
	if r.idx(now) != 59 || r.idx(r.From.Add(-time.Second)) != -1 || r.idx(r.To) != -1 {
		t.Fatalf("bucket index: %d", r.idx(now))
	}
	if _, err := ParseRange("3w", now); err == nil {
		t.Fatal("bad range accepted")
	}
	p := percentiles([]int64{5, 1, 4, 2, 3, 10, 9, 8, 7, 6})
	if p.Count != 10 || p.P50 != 5 || p.P95 != 10 || p.P99 != 10 || p.Max != 10 || p.Avg != 5.5 {
		t.Fatalf("percentiles: %+v", p)
	}
	if z := percentiles(nil); z.Count != 0 || z.P99 != 0 {
		t.Fatalf("empty percentiles: %+v", z)
	}
	if k := errorKey("timeout after 1500ms on job_01ABC (attempt 2/4)"); k != "timeout after #ms on job_#ABC (attempt #/#)" {
		t.Fatalf("error key: %q", k)
	}
}
