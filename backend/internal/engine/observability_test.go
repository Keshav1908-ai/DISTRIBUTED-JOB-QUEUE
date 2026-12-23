package engine

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/jobs"
	"queueflow/internal/logging"
	"queueflow/internal/metrics"
	"queueflow/internal/store"
	"queueflow/internal/worker"
)

// Analytics computed from a real run: successes, a dead-lettered job, and
// the sampled time series.
func TestMetricsFromRealExecution(t *testing.T) {
	r := reg(map[string]worker.HandlerFunc{
		"ok": func(ctx context.Context, ex *worker.Execution) (json.RawMessage, error) {
			time.Sleep(20 * time.Millisecond)
			return nil, nil
		},
		"bad": func(context.Context, *worker.Execution) (json.RawMessage, error) {
			return nil, errors.New("upstream returned 500")
		},
	})
	e := start(t, fastConfig(2, 4), r)
	ctx := context.Background()
	var okIDs []string
	for i := 0; i < 12; i++ {
		okIDs = append(okIDs, e.submit(jobs.SubmitRequest{Type: "ok", Priority: []string{"critical", "low"}[i%2]}).ID)
	}
	bad := e.submit(jobs.SubmitRequest{Type: "bad", MaxRetries: intp(1), Retry: fastRetry()})
	for _, id := range okIDs {
		e.waitStatus(id, domain.StatusCompleted, 5*time.Second)
	}
	e.waitStatus(bad.ID, domain.StatusDeadLetter, 5*time.Second)

	m := metrics.New(e.db, e.eng.Dispatcher().Stats)
	rng, err := metrics.ParseRange("15m", time.Now())
	if err != nil {
		t.Fatal(err)
	}

	ov, err := m.Overview(ctx, rng)
	if err != nil {
		t.Fatal(err)
	}
	if ov.Counts[domain.StatusCompleted] != 12 || ov.Counts[domain.StatusDeadLetter] != 1 || ov.Total != 13 {
		t.Fatalf("overview counts: %+v", ov.Counts)
	}
	if ov.Current.Succeeded != 12 || ov.Current.Failed != 2 || ov.Current.Created != 13 {
		t.Fatalf("overview period: %+v", ov.Current)
	}
	if ov.Current.SuccessRate < 85 || ov.Current.SuccessRate > 86 || ov.Current.AvgDurationMs < 15 {
		t.Fatalf("success rate / duration: %+v", ov.Current)
	}
	if ov.Workers.Total != 2 || ov.Workers.Slots != 8 {
		t.Fatalf("workers summary: %+v", ov.Workers)
	}

	tp, err := m.Throughput(ctx, rng, store.MetricsFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(tp.Points) != 60 || tp.Totals.Completed != 12 || tp.Totals.Failed != 1 || tp.Totals.Retried != 1 || tp.Totals.Created != 13 {
		t.Fatalf("throughput totals: %+v (points=%d)", tp.Totals, len(tp.Points))
	}
	lat, err := m.Latency(ctx, rng, store.MetricsFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if lat.Execution.Count != 12 || lat.Execution.P50 < 15 || lat.Execution.P99 < lat.Execution.P50 ||
		lat.ByType["ok"].Count != 12 || lat.Wait.Count != 13 || lat.WaitByPriority["critical"].Count != 6 {
		t.Fatalf("latency: %+v", lat)
	}

	fl, err := m.Failures(ctx, rng, store.MetricsFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if fl.Total != 2 || fl.DeadLetter.Total != 1 || fl.DeadLetter.ByCategory[0].Key != metrics.CatRetriesExhausted ||
		fl.ByType[0].Key != "bad" || !strings.Contains(fl.TopErrors[0].Key, "upstream returned #") {
		t.Fatalf("failures: %+v", fl)
	}

	pr, err := m.Priorities(ctx, rng)
	if err != nil || len(pr.Rows) != 4 || pr.Rows[0].Created != 6 || pr.Rows[0].Succeeded != 6 {
		t.Fatalf("priorities: %+v %v", pr, err)
	}

	// Time series: sample twice, then read back.
	if err := m.Sample(ctx); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1100 * time.Millisecond) // samples are keyed by second
	if err := m.Sample(ctx); err != nil {
		t.Fatal(err)
	}
	qd, err := m.QueueDepth(ctx, rng, "")
	if err != nil || len(qd.Points) == 0 {
		t.Fatalf("queue depth: %+v %v", qd, err)
	}
	wr, err := m.Workers(ctx, rng)
	if err != nil || len(wr.Timeline) == 0 || wr.Timeline[0].Slots != 8 || len(wr.Workers) != 2 {
		t.Fatalf("workers report: %+v %v", wr, err)
	}
	done := 0
	for _, w := range wr.Workers {
		done += w.Succeeded
	}
	if done != 12 {
		t.Fatalf("per-worker successes sum to %d", done)
	}
	ws, err := e.db.WorkerSamples(ctx, wr.Workers[0].ID, rng.From, rng.To)
	if err != nil || len(ws) != 2 {
		t.Fatalf("worker samples: %d %v", len(ws), err)
	}

	prom, err := m.Prometheus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`queueflow_jobs{status="COMPLETED"} 12`,
		`queue_jobs_pending{queue="default"} 0`,
		"jobs_completed_total 12",
		"jobs_failed_total 2",
		`job_execution_duration_seconds_bucket{le="+Inf"} 12`,
		"job_execution_duration_seconds_count 12",
		"workers_active 2",
		"# TYPE job_execution_duration_seconds histogram",
	} {
		if !strings.Contains(string(prom), want) {
			t.Errorf("prometheus output missing %q", want)
		}
	}
}

// Loops registered with AddLoop run with the engine's lifecycle.
func TestAddLoopRunsWithEngine(t *testing.T) {
	e := start(t, fastConfig(1, 1), reg(nil)) // provides the database
	ran := make(chan struct{}, 1)
	cfg := fastConfig(0, 1)
	cfg.EmbeddedWorkers = false
	eng := New(cfg, e.db, reg(nil), logging.Discard())
	eng.AddLoop("probe", 20*time.Millisecond, func(context.Context) error {
		select {
		case ran <- struct{}{}:
		default:
		}
		return nil
	})
	if err := eng.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer eng.Stop(context.Background())
	select {
	case <-ran:
	case <-time.After(2 * time.Second):
		t.Fatal("extra loop never ran")
	}
}
