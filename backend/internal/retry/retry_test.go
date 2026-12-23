package retry

import (
	"testing"
	"time"

	"queueflow/internal/domain"
)

func TestDelay(t *testing.T) {
	s := time.Second
	cases := []struct {
		st   domain.RetryStrategy
		base time.Duration
		n    int
		want time.Duration
	}{
		{domain.RetryExponential, 2 * s, 1, 2 * s}, // SRS: attempt 2 after 2s
		{domain.RetryExponential, 2 * s, 2, 4 * s}, // attempt 3 after 4s
		{domain.RetryExponential, 2 * s, 3, 8 * s}, // attempt 4 after 8s
		{domain.RetryFixed, 3 * s, 5, 3 * s},
		{domain.RetryExponential, 2 * s, 30, MaxDelay},
		{domain.RetryExponential, 2 * s, 5000, MaxDelay}, // no overflow
		{domain.RetryExponential, 2 * s, 0, 2 * s},
	}
	for _, c := range cases {
		if got := Delay(c.st, c.base, c.n, nil); got != c.want {
			t.Errorf("%s base=%s n=%d: %s, want %s", c.st, c.base, c.n, got, c.want)
		}
	}
	// Equal jitter stays within [d/2, d).
	for _, r := range []float64{0, 0.5, 0.999} {
		got := Delay(domain.RetryExponentialJitter, 2*s, 3, func() float64 { return r })
		if got < 4*s || got >= 8*s {
			t.Errorf("jitter r=%v: %s outside [4s,8s)", r, got)
		}
	}
}

func TestDecide(t *testing.T) {
	now := time.Unix(1000, 0)
	j := &domain.Job{Attempts: 1, MaxAttempts: 3, RetryStrategy: domain.RetryFixed, RetryBaseDelayMs: 500, DeadLetter: true}
	d := Decide(j, false, now, nil)
	if d.To != domain.StatusRetrying || d.RunAt != now.Add(500*time.Millisecond) {
		t.Fatalf("retry decision: %+v", d)
	}
	if d := Decide(j, true, now, nil); d.To != domain.StatusDeadLetter {
		t.Fatalf("permanent error should dead-letter: %+v", d)
	}
	j.Attempts = 3
	if d := Decide(j, false, now, nil); d.To != domain.StatusDeadLetter {
		t.Fatalf("exhausted: %+v", d)
	}
	j.DeadLetter = false
	if d := Decide(j, false, now, nil); d.To != domain.StatusFailed {
		t.Fatalf("exhausted without DLQ: %+v", d)
	}
}
