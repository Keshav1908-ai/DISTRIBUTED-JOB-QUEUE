// Package handlers contains the demo job handlers used by the dashboard's
// workload generator. They simulate work. Payload fields:
//
//	duration_ms    simulated work time (default per type)
//	fail_rate      0..1 probability that an attempt fails (retryable)
//	error          message used when failing
//	permanent      fail with an unrecoverable error (skips retries → DLQ)
//	panic          panic inside the handler (real stack trace captured)
//	ignore_cancel  keep "working" after the context is cancelled, to
//	               demonstrate the timeout grace period
package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"queueflow/internal/worker"
)

// Chaos knobs, applied to every demo handler (set from the chaos page).
var (
	extraLatencyMs  atomic.Int64
	failureRateBits atomic.Uint64 // float64 bits, 0..1
)

// Chaos is the global fault injection applied to demo handlers.
type Chaos struct {
	ExtraLatencyMs int     `json:"extra_latency_ms"`
	FailureRate    float64 `json:"failure_rate"`
}

func GetChaos() Chaos {
	return Chaos{ExtraLatencyMs: int(extraLatencyMs.Load()), FailureRate: math.Float64frombits(failureRateBits.Load())}
}

// SetChaos validates and applies c.
func SetChaos(c Chaos) error {
	if c.ExtraLatencyMs < 0 || c.ExtraLatencyMs > 60000 {
		return fmt.Errorf("extra_latency_ms must be between 0 and 60000")
	}
	if c.FailureRate < 0 || c.FailureRate > 1 || math.IsNaN(c.FailureRate) {
		return fmt.Errorf("failure_rate must be between 0 and 1")
	}
	extraLatencyMs.Store(int64(c.ExtraLatencyMs))
	failureRateBits.Store(math.Float64bits(c.FailureRate))
	return nil
}

type params struct {
	DurationMs   *int    `json:"duration_ms"`
	FailRate     float64 `json:"fail_rate"`
	Error        string  `json:"error"`
	Permanent    bool    `json:"permanent"`
	Panic        bool    `json:"panic"`
	IgnoreCancel bool    `json:"ignore_cancel"`
}

type spec struct {
	defaultMs int
	errMsg    string
	result    func(p map[string]any, ex *worker.Execution) map[string]any
}

var specs = map[string]spec{
	"email.send": {300, "SMTP 451: temporary local problem", func(p map[string]any, ex *worker.Execution) map[string]any {
		return map[string]any{"message_id": fmt.Sprintf("<%s@queueflow.local>", ex.JobID), "to": p["to"]}
	}},
	"report.generate": {2500, "report renderer ran out of memory", func(p map[string]any, ex *worker.Execution) map[string]any {
		return map[string]any{"report_id": p["report_id"], "pages": 4 + rand.IntN(40), "url": fmt.Sprintf("/reports/%v.%v", p["report_id"], orDefault(p["format"], "pdf"))}
	}},
	"report_generation": {2500, "report renderer ran out of memory", func(p map[string]any, ex *worker.Execution) map[string]any {
		return map[string]any{"report_id": p["report_id"], "pages": 4 + rand.IntN(40)}
	}},
	"file.process": {900, "checksum mismatch after upload", func(p map[string]any, ex *worker.Execution) map[string]any {
		return map[string]any{"file_id": p["file_id"], "thumbnails": 3, "virus_scan": "clean"}
	}},
	"ai.inference": {1800, "model server returned 503", func(p map[string]any, ex *worker.Execution) map[string]any {
		return map[string]any{"model": orDefault(p["model"], "sentiment-v2"), "label": []string{"positive", "neutral", "negative"}[rand.IntN(3)], "confidence": 0.6 + rand.Float64()*0.39}
	}},
	"demo.flaky":          {300, "upstream API timed out", nil},
	"demo.always_fail":    {100, "upstream returned 500", nil},
	"demo.long_running":   {30000, "long-running job failed", nil},
	"demo.timeout":        {120000, "", nil},
	"demo.panic":          {50, "", nil},
	"demo.permanent_fail": {50, "invalid payload: customer does not exist", nil},
}

func orDefault(v any, d string) any {
	if v == nil {
		return d
	}
	return v
}

// Register adds every demo handler to reg.
func Register(reg *worker.Registry) {
	for typ, s := range specs {
		reg.Register(typ, simulated(typ, s))
	}
}

func simulated(typ string, s spec) worker.Handler {
	return worker.HandlerFunc(func(ctx context.Context, ex *worker.Execution) (json.RawMessage, error) {
		var p params
		raw := map[string]any{}
		if len(ex.Payload) > 0 {
			if err := json.Unmarshal(ex.Payload, &p); err != nil {
				return nil, worker.Permanent(fmt.Errorf("invalid payload: %w", err))
			}
			_ = json.Unmarshal(ex.Payload, &raw)
		}
		switch typ {
		case "demo.always_fail":
			p.FailRate = 1
		case "demo.panic":
			p.Panic = true
		case "demo.permanent_fail":
			p.Permanent = true
		}
		ms := s.defaultMs
		if p.DurationMs != nil {
			ms = max(0, *p.DurationMs)
		}
		chaos := GetChaos()
		ms += chaos.ExtraLatencyMs

		if p.Panic {
			var m map[string]int
			m["boom"]++ // nil map write: a genuine runtime panic with a real stack
		}
		if err := work(ctx, time.Duration(ms)*time.Millisecond, p.IgnoreCancel); err != nil {
			return nil, err
		}
		msg := p.Error
		if msg == "" {
			msg = s.errMsg
		}
		if p.Permanent {
			return nil, worker.Permanent(worker.WithStack(errors.New(msg)))
		}
		if chaos.FailureRate > 0 && rand.Float64() < chaos.FailureRate {
			return nil, worker.WithStack(fmt.Errorf("chaos: injected failure (attempt %d/%d)", ex.Attempt, ex.MaxAttempts))
		}
		if p.FailRate > 0 && rand.Float64() < p.FailRate {
			return nil, worker.WithStack(fmt.Errorf("%s (attempt %d/%d)", msg, ex.Attempt, ex.MaxAttempts))
		}
		res := map[string]any{"handled_by": typ, "worker_id": ex.WorkerID, "attempt": ex.Attempt, "duration_ms": ms}
		if s.result != nil {
			for k, v := range s.result(raw, ex) {
				res[k] = v
			}
		}
		b, err := json.Marshal(res)
		return b, err
	})
}

// work sleeps for d in small steps so cancellation is noticed promptly.
func work(ctx context.Context, d time.Duration, ignoreCancel bool) error {
	deadline := time.Now().Add(d)
	for {
		left := time.Until(deadline)
		if left <= 0 {
			return nil
		}
		step := min(left, 50*time.Millisecond)
		if ignoreCancel {
			time.Sleep(step)
			continue
		}
		t := time.NewTimer(step)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}
