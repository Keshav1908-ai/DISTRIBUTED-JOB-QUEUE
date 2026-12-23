// Package retry computes backoff delays and the post-failure job state.
package retry

import (
	"math"
	"math/rand/v2"
	"time"

	"queueflow/internal/domain"
)

// MaxDelay caps any single backoff.
const MaxDelay = 5 * time.Minute

// Delay returns the wait before the attempt that follows failed attempt n
// (1-based). With base 2s and exponential: after attempt 1 → 2s, 2 → 4s,
// 3 → 8s. Jitter uses "equal jitter": d/2 + U[0, d/2), which spreads retries
// out without ever collapsing to zero. rnd may be nil (uses math/rand).
func Delay(strategy domain.RetryStrategy, base time.Duration, n int, rnd func() float64) time.Duration {
	if base <= 0 {
		base = time.Duration(domain.DefaultRetryBaseDelayMs) * time.Millisecond
	}
	if n < 1 {
		n = 1
	}
	var d time.Duration
	switch strategy {
	case domain.RetryFixed:
		d = base
	default:
		exp := math.Pow(2, float64(n-1))
		if f := float64(base) * exp; f >= float64(MaxDelay) || math.IsInf(f, 0) {
			d = MaxDelay
		} else {
			d = time.Duration(f)
		}
	}
	if d > MaxDelay {
		d = MaxDelay
	}
	if strategy == domain.RetryExponentialJitter {
		if rnd == nil {
			rnd = rand.Float64
		}
		half := d / 2
		d = half + time.Duration(rnd()*float64(half))
	}
	return d
}

// Decision is what happens to a job after a failed attempt.
type Decision struct {
	To    domain.Status // RETRYING, DEAD_LETTER or FAILED
	RunAt time.Time     // set when To == RETRYING
	Delay time.Duration
}

// Decide applies the job's retry policy. permanent skips remaining attempts.
func Decide(j *domain.Job, permanent bool, now time.Time, rnd func() float64) Decision {
	if !permanent && j.Attempts < j.MaxAttempts {
		d := Delay(j.RetryStrategy, time.Duration(j.RetryBaseDelayMs)*time.Millisecond, j.Attempts, rnd)
		return Decision{To: domain.StatusRetrying, RunAt: now.Add(d), Delay: d}
	}
	if j.DeadLetter {
		return Decision{To: domain.StatusDeadLetter}
	}
	return Decision{To: domain.StatusFailed}
}
