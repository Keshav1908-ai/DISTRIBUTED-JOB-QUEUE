package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/jobs"
	"queueflow/internal/logging"
	"queueflow/internal/queues"
	"queueflow/internal/store"
	"queueflow/internal/store/sqlite"
	"queueflow/internal/worker"
)

// fast timings so failure detection is observable in tests.
func fastConfig(workers, conc int) Config {
	return Config{
		EmbeddedWorkers: true, Workers: workers, Concurrency: conc,
		LeaseTTL: 600 * time.Millisecond, HeartbeatInterval: 100 * time.Millisecond,
		TimeoutGrace: 200 * time.Millisecond, AgingInterval: time.Second,
		PromoteInterval: 30 * time.Millisecond, ReapInterval: 100 * time.Millisecond,
		ReconcileInterval: 300 * time.Millisecond,
		DegradedAfter:     300 * time.Millisecond, OfflineAfter: 600 * time.Millisecond,
	}
}

// steadyConfig is fastConfig with liveness timings sized for a burst of
// hundreds of concurrent writes on one SQLite writer. Tests that assert
// "nothing failed, so nothing re-ran" use it: with a 600ms lease a slow
// disk can legitimately expire a lease (the fenced, at-least-once
// recovery path), which is what the crash tests cover, not these.
func steadyConfig(workers, conc int) Config {
	c := fastConfig(workers, conc)
	c.LeaseTTL = 10 * time.Second
	c.DegradedAfter = 5 * time.Second
	c.OfflineAfter = 10 * time.Second
	return c
}

type env struct {
	t      *testing.T
	db     *sqlite.DB
	eng    *Engine
	jobs   *jobs.Service
	queues *queues.Service
	path   string
}

func start(t *testing.T, cfg Config, reg *worker.Registry) *env {
	t.Helper()
	path := filepath.Join(t.TempDir(), "engine.db")
	return startAt(t, path, cfg, reg)
}

func startAt(t *testing.T, path string, cfg Config, reg *worker.Registry) *env {
	t.Helper()
	db, err := sqlite.Open(context.Background(), path, sqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	log := logging.Discard()
	e := &env{t: t, db: db, path: path,
		jobs:   jobs.NewService(db, jobs.Defaults{MaxRetries: 3, TimeoutSeconds: 30, MaxPayloadBytes: 1 << 16}, log),
		queues: queues.NewService(db, log)}
	e.eng = New(cfg, db, reg, log)
	e.jobs.SetEnqueuer(e.eng)
	e.queues.SetObserver(e.eng.QueueChanged)
	if err := e.eng.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		e.eng.Stop(ctx)
		db.Close()
	})
	return e
}

func (e *env) submit(req jobs.SubmitRequest) *domain.Job {
	e.t.Helper()
	if req.Name == "" {
		req.Name = "test-job"
	}
	j, _, err := e.jobs.Submit(context.Background(), req)
	if err != nil {
		e.t.Fatalf("submit: %v", err)
	}
	return j
}

func (e *env) job(id string) *domain.Job {
	e.t.Helper()
	j, err := e.db.GetJob(context.Background(), id)
	if err != nil {
		e.t.Fatal(err)
	}
	return j
}

func (e *env) waitStatus(id string, want domain.Status, within time.Duration) *domain.Job {
	e.t.Helper()
	deadline := time.Now().Add(within)
	for {
		j := e.job(id)
		if j.Status == want {
			return j
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("job %s: status %s after %s, want %s (last_error=%q)", id, j.Status, within, want, j.LastError)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (e *env) attempts(id string) []domain.Attempt {
	as, err := e.db.ListAttempts(context.Background(), id)
	if err != nil {
		e.t.Fatal(err)
	}
	return as
}

func (e *env) events(id string) map[string]int {
	evs, _ := e.db.ListEvents(context.Background(), store.EventFilter{JobID: id, Limit: 1000})
	out := map[string]int{}
	for _, ev := range evs {
		out[ev.Type]++
	}
	return out
}

func intp(v int) *int     { return &v }
func i64p(v int64) *int64 { return &v }
func fastRetry() *jobs.RetryPolicy {
	return &jobs.RetryPolicy{Strategy: "exponential", BaseDelayMs: i64p(10)}
}

func reg(m map[string]worker.HandlerFunc) *worker.Registry {
	r := worker.NewRegistry()
	for k, h := range m {
		r.Register(k, h)
	}
	return r
}

func ok(context.Context, *worker.Execution) (json.RawMessage, error) {
	return json.RawMessage(`{"ok":true}`), nil
}

// ---- tests ----

// The core guarantee: under concurrency, every job runs exactly once when
// nothing fails, and nothing is lost.
func TestEveryJobExecutesExactlyOnce(t *testing.T) {
	var (
		mu    sync.Mutex
		count = map[string]int{}
	)
	e := start(t, steadyConfig(4, 8), reg(map[string]worker.HandlerFunc{
		"work": func(ctx context.Context, ex *worker.Execution) (json.RawMessage, error) {
			mu.Lock()
			count[ex.JobID]++
			mu.Unlock()
			time.Sleep(time.Duration(1+len(ex.JobID)%4) * time.Millisecond)
			return nil, nil
		},
	}))
	const n = 400
	ids := make([]string, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ids[i] = e.submit(jobs.SubmitRequest{Type: "work", Priority: domain.AllPriorities[i%4].String()}).ID
		}(i)
	}
	wg.Wait()
	deadline := time.Now().Add(20 * time.Second)
	for {
		c, _ := e.db.CountByStatus(context.Background(), "")
		if c[domain.StatusCompleted] == n {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not all jobs completed: %v", c)
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, id := range ids {
		if count[id] != 1 {
			t.Fatalf("job %s executed %d times", id, count[id])
		}
		if j := e.job(id); j.Attempts != 1 {
			t.Fatalf("job %s attempts=%d", id, j.Attempts)
		}
	}
	workers, _ := e.db.ListWorkers(context.Background(), false)
	var total int64
	for _, w := range workers {
		total += w.JobsCompleted
	}
	if len(workers) != 4 || total != n {
		t.Fatalf("workers=%d completed=%d", len(workers), total)
	}
}

func TestRetryWithBackoffThenSuccess(t *testing.T) {
	var calls atomic.Int32
	e := start(t, fastConfig(1, 2), reg(map[string]worker.HandlerFunc{
		"flaky": func(ctx context.Context, ex *worker.Execution) (json.RawMessage, error) {
			if calls.Add(1) <= 2 {
				return nil, worker.WithStack(errors.New("transient upstream error"))
			}
			return ok(ctx, ex)
		},
	}))
	j := e.submit(jobs.SubmitRequest{Type: "flaky", MaxRetries: intp(3), Retry: fastRetry()})
	j = e.waitStatus(j.ID, domain.StatusCompleted, 5*time.Second)
	if j.Attempts != 3 || j.LastError == "" {
		t.Fatalf("job: attempts=%d last_error=%q", j.Attempts, j.LastError)
	}
	as := e.attempts(j.ID)
	if len(as) != 3 || as[0].Status != domain.AttemptFailed || as[1].Status != domain.AttemptFailed ||
		as[2].Status != domain.AttemptSucceeded || !strings.Contains(as[0].ErrorStack, "goroutine") {
		t.Fatalf("attempts: %+v", as)
	}
	if ev := e.events(j.ID); ev["job.retry_scheduled"] != 2 || ev["job.completed"] != 1 || ev["job.started"] != 3 {
		t.Fatalf("events: %v", ev)
	}
}

func TestDeadLetterAfterRetriesExhausted(t *testing.T) {
	e := start(t, fastConfig(1, 4), reg(map[string]worker.HandlerFunc{
		"bad": func(context.Context, *worker.Execution) (json.RawMessage, error) {
			return nil, errors.New("always broken")
		},
	}))
	dl := e.submit(jobs.SubmitRequest{Type: "bad", MaxRetries: intp(2), Retry: fastRetry()})
	noDLQ := false
	fl := e.submit(jobs.SubmitRequest{Type: "bad", MaxRetries: intp(1), Retry: fastRetry(), DeadLetter: &noDLQ})

	got := e.waitStatus(dl.ID, domain.StatusDeadLetter, 5*time.Second)
	if got.Attempts != 3 || len(e.attempts(dl.ID)) != 3 || got.CompletedAt == nil {
		t.Fatalf("dead-lettered job: %+v", got)
	}
	if e.events(dl.ID)["job.dead_lettered"] != 1 {
		t.Fatal("missing job.dead_lettered event")
	}
	got = e.waitStatus(fl.ID, domain.StatusFailed, 5*time.Second)
	if got.Attempts != 2 {
		t.Fatalf("failed job attempts=%d", got.Attempts)
	}
}

func TestPermanentErrorAndPanicAndUnknownType(t *testing.T) {
	e := start(t, fastConfig(1, 4), reg(map[string]worker.HandlerFunc{
		"perm": func(context.Context, *worker.Execution) (json.RawMessage, error) {
			return nil, worker.Permanent(errors.New("customer does not exist"))
		},
		"panics": func(context.Context, *worker.Execution) (json.RawMessage, error) {
			var m map[string]int
			m["x"]++
			return nil, nil
		},
	}))
	perm := e.submit(jobs.SubmitRequest{Type: "perm", MaxRetries: intp(5)})
	pan := e.submit(jobs.SubmitRequest{Type: "panics", MaxRetries: intp(0)})
	unknown := e.submit(jobs.SubmitRequest{Type: "nobody.handles.this", MaxRetries: intp(5)})

	if j := e.waitStatus(perm.ID, domain.StatusDeadLetter, 5*time.Second); j.Attempts != 1 {
		t.Fatalf("permanent error retried: attempts=%d", j.Attempts)
	}
	e.waitStatus(pan.ID, domain.StatusDeadLetter, 5*time.Second)
	as := e.attempts(pan.ID)
	if !strings.Contains(as[0].ErrorMessage, "handler panic") || !strings.Contains(as[0].ErrorStack, "goroutine") {
		t.Fatalf("panic attempt: %+v", as[0])
	}
	if j := e.waitStatus(unknown.ID, domain.StatusDeadLetter, 5*time.Second); !strings.Contains(j.LastError, "no handler") || j.Attempts != 1 {
		t.Fatalf("unknown type: %+v", j)
	}
}

func TestTimeoutAndGracePeriod(t *testing.T) {
	e := start(t, fastConfig(1, 2), reg(map[string]worker.HandlerFunc{
		"slow": func(ctx context.Context, ex *worker.Execution) (json.RawMessage, error) {
			<-ctx.Done() // cooperative
			return nil, ctx.Err()
		},
		"stubborn": func(ctx context.Context, ex *worker.Execution) (json.RawMessage, error) {
			time.Sleep(2 * time.Second) // ignores ctx
			return nil, nil
		},
	}))
	slow := e.submit(jobs.SubmitRequest{Type: "slow", Timeout: intp(1), MaxRetries: intp(0)})
	stub := e.submit(jobs.SubmitRequest{Type: "stubborn", Timeout: intp(1), MaxRetries: intp(0)})
	e.waitStatus(slow.ID, domain.StatusDeadLetter, 4*time.Second)
	if a := e.attempts(slow.ID)[0]; a.Status != domain.AttemptTimedOut || !strings.Contains(a.ErrorMessage, "timed out") {
		t.Fatalf("timeout attempt: %+v", a)
	}
	// The stubborn handler is recorded as timed out after timeout+grace
	// (~1.2s), not after it finally returns at 2s.
	start := time.Now()
	e.waitStatus(stub.ID, domain.StatusDeadLetter, 4*time.Second)
	if a := e.attempts(stub.ID)[0]; a.Status != domain.AttemptTimedOut || *a.DurationMs > 1800 {
		t.Fatalf("grace period not applied: %+v (waited %s)", a, time.Since(start))
	}
}

func TestCancelRunningAndQueuedJobs(t *testing.T) {
	var ran atomic.Int32
	e := start(t, fastConfig(1, 1), reg(map[string]worker.HandlerFunc{
		"block": func(ctx context.Context, ex *worker.Execution) (json.RawMessage, error) {
			ran.Add(1)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}))
	running := e.submit(jobs.SubmitRequest{Type: "block"})
	e.waitStatus(running.ID, domain.StatusProcessing, 3*time.Second)
	// The single slot is busy, so this one stays QUEUED.
	queued := e.submit(jobs.SubmitRequest{Type: "block"})

	j, cancelled, err := e.jobs.Cancel(context.Background(), queued.ID)
	if err != nil || !cancelled || j.Status != domain.StatusCancelled {
		t.Fatalf("cancel queued: %+v %v %v", j, cancelled, err)
	}
	j, cancelled, err = e.jobs.Cancel(context.Background(), running.ID)
	if err != nil || cancelled || !j.CancelRequested {
		t.Fatalf("cancel running: %+v %v %v", j, cancelled, err)
	}
	e.waitStatus(running.ID, domain.StatusCancelled, 3*time.Second)
	if a := e.attempts(running.ID)[0]; a.Status != domain.AttemptCancelled {
		t.Fatalf("attempt: %+v", a)
	}
	time.Sleep(200 * time.Millisecond)
	if ran.Load() != 1 {
		t.Fatalf("cancelled queued job was executed (ran=%d)", ran.Load())
	}
}

func TestPriorityAndPauseThroughEngine(t *testing.T) {
	var (
		mu    sync.Mutex
		order []string
	)
	e := start(t, fastConfig(1, 1), reg(map[string]worker.HandlerFunc{
		"rec": func(ctx context.Context, ex *worker.Execution) (json.RawMessage, error) {
			mu.Lock()
			order = append(order, ex.Name)
			mu.Unlock()
			return nil, nil
		},
	}))
	ctx := context.Background()
	if _, err := e.queues.Create(ctx, queues.CreateRequest{Name: "strict", PriorityPolicy: "strict"}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.queues.SetPaused(ctx, "strict", true); err != nil {
		t.Fatal(err)
	}
	var last *domain.Job
	for _, p := range []string{"low", "normal", "critical", "high", "low", "critical"} {
		last = e.submit(jobs.SubmitRequest{Name: p, Type: "rec", Queue: "strict", Priority: p})
	}
	time.Sleep(200 * time.Millisecond)
	if len(order) != 0 {
		t.Fatalf("paused queue dispatched: %v", order)
	}
	e.queues.SetPaused(ctx, "strict", false)
	e.waitStatus(last.ID, domain.StatusCompleted, 3*time.Second)
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if got := strings.Join(order, ","); got != "critical,critical,high,normal,low,low" {
		t.Fatalf("execution order %s", got)
	}
}

// Kill a worker mid-job: heartbeats stop, the monitor declares it OFFLINE,
// the reaper recovers the job and another worker completes it.
func TestWorkerCrashRecovery(t *testing.T) {
	var calls atomic.Int32
	e := start(t, fastConfig(2, 1), reg(map[string]worker.HandlerFunc{
		"victim": func(ctx context.Context, ex *worker.Execution) (json.RawMessage, error) {
			if calls.Add(1) == 1 {
				<-ctx.Done() // first execution hangs until its worker "dies"
				return nil, ctx.Err()
			}
			return ok(ctx, ex)
		},
	}))
	j := e.submit(jobs.SubmitRequest{Type: "victim"})
	j = e.waitStatus(j.ID, domain.StatusProcessing, 3*time.Second)
	victim := j.WorkerID
	if err := e.eng.Pool().Crash(victim); err != nil {
		t.Fatal(err)
	}
	done := e.waitStatus(j.ID, domain.StatusCompleted, 5*time.Second)
	if done.WorkerID == victim || done.Attempts != 2 {
		t.Fatalf("recovered job: worker=%s attempts=%d", done.WorkerID, done.Attempts)
	}
	as := e.attempts(j.ID)
	if as[0].Status != domain.AttemptAbandoned || as[0].WorkerID != victim || as[1].Status != domain.AttemptSucceeded {
		t.Fatalf("attempts: %+v", as)
	}
	w, _ := e.db.GetWorker(context.Background(), victim)
	if w.Status != domain.WorkerOffline {
		t.Fatalf("crashed worker status %s", w.Status)
	}
	if e.events(j.ID)["job.recovered"] != 1 {
		t.Fatalf("events: %v", e.events(j.ID))
	}
}

// A previous server process died while a job was PROCESSING with a long
// lease. On restart the job must be recovered immediately, not after 1h.
func TestRestartRecoversInterruptedJobs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "restart.db")
	ctx := context.Background()
	db, err := sqlite.Open(ctx, path, sqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	js := jobs.NewService(db, jobs.Defaults{MaxRetries: 3, TimeoutSeconds: 30, MaxPayloadBytes: 4096}, logging.Discard())
	interrupted, _, _ := js.Submit(ctx, jobs.SubmitRequest{Name: "interrupted", Type: "work"})
	pending, _, _ := js.Submit(ctx, jobs.SubmitRequest{Name: "pending", Type: "work"})
	db.RegisterWorker(ctx, &domain.Worker{ID: "old-process-01", Hostname: "h", PID: 1, Mode: "embedded", Concurrency: 1})
	if _, err := db.ClaimJob(ctx, interrupted.ID, store.Lease{WorkerID: "old-process-01", Token: "old", TTL: time.Hour}); err != nil {
		t.Fatal(err)
	}
	db.Close() // "process exits" without releasing anything

	e := startAt(t, path, fastConfig(1, 2), reg(map[string]worker.HandlerFunc{"work": ok}))
	got := e.waitStatus(interrupted.ID, domain.StatusCompleted, 3*time.Second)
	e.waitStatus(pending.ID, domain.StatusCompleted, 3*time.Second)
	if got.Attempts != 2 || e.attempts(interrupted.ID)[0].Status != domain.AttemptAbandoned {
		t.Fatalf("interrupted job: %+v", got)
	}
	w, _ := e.db.GetWorker(ctx, "old-process-01")
	if w.Status != domain.WorkerOffline {
		t.Fatalf("old worker: %s", w.Status)
	}
	evs, _ := e.db.ListEvents(ctx, store.EventFilter{TypePrefix: "system.recovered"})
	if len(evs) != 1 {
		t.Fatal("missing system.recovered event")
	}
}

func TestGracefulShutdown(t *testing.T) {
	t.Run("drains finished work", func(t *testing.T) {
		e := start(t, fastConfig(1, 1), reg(map[string]worker.HandlerFunc{
			"short": func(ctx context.Context, ex *worker.Execution) (json.RawMessage, error) {
				time.Sleep(300 * time.Millisecond)
				return nil, nil
			},
		}))
		j := e.submit(jobs.SubmitRequest{Type: "short"})
		e.waitStatus(j.ID, domain.StatusProcessing, 2*time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		e.eng.Stop(ctx)
		if got := e.job(j.ID); got.Status != domain.StatusCompleted {
			t.Fatalf("in-flight job not drained: %s", got.Status)
		}
	})
	t.Run("releases unfinished work at the deadline", func(t *testing.T) {
		e := start(t, fastConfig(1, 1), reg(map[string]worker.HandlerFunc{
			"forever": func(ctx context.Context, ex *worker.Execution) (json.RawMessage, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}))
		j := e.submit(jobs.SubmitRequest{Type: "forever"})
		e.waitStatus(j.ID, domain.StatusProcessing, 2*time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		e.eng.Stop(ctx)
		got := e.job(j.ID)
		if got.Status != domain.StatusQueued || got.MaxAttempts != j.MaxAttempts+1 || got.LeaseToken != "" {
			t.Fatalf("released job: %+v", got)
		}
		if a := e.attempts(j.ID)[0]; a.Status != domain.AttemptAbandoned {
			t.Fatalf("attempt: %+v", a)
		}
		ws, _ := e.db.ListWorkers(context.Background(), true)
		if len(ws) != 1 || ws[0].Status != domain.WorkerOffline {
			t.Fatalf("worker not deregistered: %+v", ws)
		}
	})
}

// Standalone worker "processes" (separate DB handles, no shared memory)
// coordinate purely through SQLite; the engine is only the control plane.
func TestStandaloneWorkersShareTheDatabase(t *testing.T) {
	cfg := steadyConfig(0, 1)
	cfg.EmbeddedWorkers = false
	var (
		mu    sync.Mutex
		count = map[string]int{}
	)
	h := reg(map[string]worker.HandlerFunc{
		"work": func(ctx context.Context, ex *worker.Execution) (json.RawMessage, error) {
			mu.Lock()
			count[ex.JobID]++
			mu.Unlock()
			return nil, nil
		},
	})
	e := start(t, cfg, h)
	const n = 200
	for i := 0; i < n; i++ {
		e.submit(jobs.SubmitRequest{Type: "work", Priority: domain.AllPriorities[i%4].String()})
	}
	for p := 0; p < 2; p++ {
		db, err := sqlite.Open(context.Background(), e.path, sqlite.Options{})
		if err != nil {
			t.Fatal(err)
		}
		pool := worker.NewPool(worker.Config{Workers: 2, Concurrency: 4, Mode: "standalone",
			LeaseTTL: 10 * time.Second, HeartbeatInterval: 100 * time.Millisecond, IDPrefix: fmt.Sprintf("proc%d", p)},
			db, &worker.PollSource{Store: db, TTL: 10 * time.Second, MinPoll: 5 * time.Millisecond, MaxPoll: 50 * time.Millisecond},
			h, logging.Discard())
		pool.Start()
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			pool.Stop(ctx)
			db.Close()
		})
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		c, _ := e.db.CountByStatus(context.Background(), "")
		if c[domain.StatusCompleted] == n {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("standalone workers did not finish: %v", c)
		}
		time.Sleep(20 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	for id, c := range count {
		if c != 1 {
			t.Fatalf("job %s executed %d times", id, c)
		}
	}
	// Registration is asynchronous and the jobs can finish first.
	waitFor(t, func() bool {
		ws, _ := e.db.ListWorkers(context.Background(), false)
		return len(ws) == 4
	}, 3*time.Second)
}

func TestResizePool(t *testing.T) {
	e := start(t, fastConfig(1, 1), reg(map[string]worker.HandlerFunc{"work": ok}))
	ctx := context.Background()
	live := func() int {
		ws, _ := e.db.ListWorkers(ctx, false)
		return len(ws)
	}
	waitFor(t, func() bool { return live() == 1 }, 2*time.Second)
	if err := e.eng.Pool().Resize(3); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return live() == 3 }, 2*time.Second)
	e.eng.Pool().Resize(1)
	waitFor(t, func() bool { return live() == 1 }, 2*time.Second)
	if err := e.eng.Pool().Resize(-1); err == nil {
		t.Fatal("negative size accepted")
	}
}

func TestDelayedJobRunsOnTimeNotBefore(t *testing.T) {
	var ranAt atomic.Int64
	e := start(t, fastConfig(1, 1), reg(map[string]worker.HandlerFunc{
		"later": func(ctx context.Context, ex *worker.Execution) (json.RawMessage, error) {
			ranAt.Store(time.Now().UnixMilli())
			return nil, nil
		},
	}))
	submitted := time.Now()
	j := e.submit(jobs.SubmitRequest{Type: "later", DelaySeconds: intp(2)})
	if j.Status != domain.StatusScheduled {
		t.Fatalf("status %s", j.Status)
	}
	e.waitStatus(j.ID, domain.StatusCompleted, 5*time.Second)
	if early := time.UnixMilli(ranAt.Load()).Sub(submitted); early < 2*time.Second-50*time.Millisecond {
		t.Fatalf("delayed job ran after only %s", early)
	}
}

func waitFor(t *testing.T, cond func() bool, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
