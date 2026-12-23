// Package engine is the control plane: it wires the dispatcher, the
// embedded worker pool and the background loops (scheduler promotion, lease
// reaper, worker health monitor, reconcile), and performs startup recovery.
//
// One engine (one api process) should run per database file. Standalone
// worker processes only execute jobs; they rely on this engine's loops.
package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/queue"
	"queueflow/internal/retry"
	"queueflow/internal/store"
	"queueflow/internal/worker"
)

type Config struct {
	// EmbeddedWorkers runs a worker pool inside this process.
	EmbeddedWorkers bool
	Workers         int
	Concurrency     int

	LeaseTTL          time.Duration
	HeartbeatInterval time.Duration
	TimeoutGrace      time.Duration
	AgingInterval     time.Duration
	DispatchBuffer    int

	PromoteInterval   time.Duration
	ReapInterval      time.Duration
	ReconcileInterval time.Duration
	// Worker health thresholds (default 3× and 6× the heartbeat interval).
	DegradedAfter time.Duration
	OfflineAfter  time.Duration

	// WorkerIDPrefix is passed to the pool (tests use fixed names).
	WorkerIDPrefix string
}

func (c *Config) defaults() {
	set := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	set(&c.LeaseTTL, 15*time.Second)
	set(&c.HeartbeatInterval, 2*time.Second)
	set(&c.TimeoutGrace, 2*time.Second)
	set(&c.PromoteInterval, 500*time.Millisecond)
	set(&c.ReapInterval, time.Second)
	set(&c.ReconcileInterval, 5*time.Second)
	set(&c.DegradedAfter, 3*c.HeartbeatInterval)
	set(&c.OfflineAfter, 6*c.HeartbeatInterval)
	if c.DispatchBuffer <= 0 {
		c.DispatchBuffer = 10000
	}
	if c.Concurrency <= 0 {
		c.Concurrency = 1
	}
}

type Engine struct {
	cfg   Config
	store store.Store
	disp  *queue.Dispatcher
	pool  *worker.Pool
	log   *slog.Logger

	mu      sync.Mutex
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	started time.Time
	extra   []loopSpec
}

type loopSpec struct {
	name  string
	every time.Duration
	fn    func(context.Context) error
}

// AddLoop registers an extra control-plane loop (cron scheduler, metrics
// sampler) that runs with the engine's lifecycle. Call before Start.
func (e *Engine) AddLoop(name string, every time.Duration, fn func(context.Context) error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.extra = append(e.extra, loopSpec{name, every, fn})
}

func New(cfg Config, st store.Store, reg *worker.Registry, log *slog.Logger) *Engine {
	cfg.defaults()
	e := &Engine{cfg: cfg, store: st, log: log,
		disp: queue.NewDispatcher(queue.Config{AgingInterval: cfg.AgingInterval, MaxBuffered: cfg.DispatchBuffer})}
	if cfg.EmbeddedWorkers {
		src := &worker.DispatchSource{Backend: e.disp, Store: st, TTL: cfg.LeaseTTL, Log: log}
		e.pool = worker.NewPool(worker.Config{Workers: cfg.Workers, Concurrency: cfg.Concurrency, Mode: "embedded",
			LeaseTTL: cfg.LeaseTTL, HeartbeatInterval: cfg.HeartbeatInterval, TimeoutGrace: cfg.TimeoutGrace,
			IDPrefix: cfg.WorkerIDPrefix}, st, src, reg, log)
	}
	return e
}

func (e *Engine) Dispatcher() queue.QueueBackend { return e.disp }

// Pool is nil when embedded workers are disabled.
func (e *Engine) Pool() *worker.Pool { return e.pool }

func (e *Engine) Config() Config { return e.cfg }

// ---- hooks used by services ----

// Enqueue implements jobs.Enqueuer: called after a job commits as QUEUED.
func (e *Engine) Enqueue(j *domain.Job) {
	if j.Status == domain.StatusQueued {
		e.disp.Push(j.Ref())
	}
}

// Withdraw implements jobs.Enqueuer: a job left QUEUED (cancelled, deleted).
func (e *Engine) Withdraw(jobID string) { e.disp.Remove(jobID) }

// QueueChanged keeps dispatcher queue config (pause, limits) in sync.
func (e *Engine) QueueChanged(q *domain.Queue, deleted bool) {
	if deleted {
		e.disp.DeleteQueue(q.ID)
		return
	}
	e.disp.UpsertQueue(*q)
}

// ---- lifecycle ----

// Start runs startup recovery, rebuilds the dispatcher from SQLite, starts
// the background loops and then the embedded workers.
func (e *Engine) Start(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.cancel != nil {
		return errors.New("engine already started")
	}
	if err := e.recoverOnStartup(ctx); err != nil {
		return fmt.Errorf("startup recovery: %w", err)
	}
	if err := e.reconcile(ctx); err != nil {
		return fmt.Errorf("initial dispatcher load: %w", err)
	}
	loopCtx, cancel := context.WithCancel(context.Background())
	e.cancel = cancel
	e.started = time.Now()
	e.loop(loopCtx, "promoter", e.cfg.PromoteInterval, e.promote)
	e.loop(loopCtx, "reaper", e.cfg.ReapInterval, e.reap)
	e.loop(loopCtx, "reconcile", e.cfg.ReconcileInterval, e.reconcile)
	for _, l := range e.extra {
		e.loop(loopCtx, l.name, l.every, l.fn)
	}
	if e.pool != nil {
		e.pool.Start()
	}
	s := e.disp.Stats()
	e.log.Info("engine started", "buffered_jobs", s.Buffered, "embedded_workers", e.cfg.EmbeddedWorkers,
		"workers", e.cfg.Workers, "concurrency", e.cfg.Concurrency)
	return nil
}

// Stop drains the embedded workers (bounded by ctx), then stops the loops.
// The loops keep running during the drain so leases are still reaped.
func (e *Engine) Stop(ctx context.Context) {
	if e.pool != nil {
		e.pool.Stop(ctx)
	}
	e.mu.Lock()
	cancel := e.cancel
	e.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	e.wg.Wait()
	e.log.Info("engine stopped")
}

func (e *Engine) loop(ctx context.Context, name string, every time.Duration, fn func(context.Context) error) {
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			opCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			if err := fn(opCtx); err != nil && ctx.Err() == nil {
				e.log.Error("background loop failed", "loop", name, "error", err)
			}
			cancel()
		}
	}()
}

// recoverOnStartup: embedded workers of the previous process died with it,
// so they are marked OFFLINE and their PROCESSING jobs are recovered right
// away instead of waiting out the lease.
func (e *Engine) recoverOnStartup(ctx context.Context) error {
	n, err := e.store.MarkModeOffline(ctx, "embedded", "the previous server process exited")
	if err != nil {
		return err
	}
	if _, err := e.store.MarkStaleWorkers(ctx, time.Now(), e.cfg.DegradedAfter, e.cfg.OfflineAfter); err != nil {
		return err
	}
	recovered, err := e.recoverLeases(ctx, "startup recovery")
	if err != nil {
		return err
	}
	if n > 0 || recovered > 0 {
		e.log.Warn("startup recovery", "workers_marked_offline", n, "jobs_recovered", recovered)
		_, _ = e.store.AppendEvent(ctx, domain.Event{Severity: domain.SeverityWarn, Component: "recovery",
			Type: "system.recovered", Message: fmt.Sprintf(
				"Startup recovery: %d worker(s) from the previous run marked offline, %d interrupted job(s) recovered", n, recovered)})
	}
	return nil
}

// promote moves due SCHEDULED/RETRYING jobs to QUEUED and dispatches them.
func (e *Engine) promote(ctx context.Context) error {
	for {
		jobs, err := e.store.PromoteDue(ctx, time.Now(), 500)
		if err != nil {
			return err
		}
		for i := range jobs {
			e.disp.Push(jobs[i].Ref())
		}
		if len(jobs) < 500 {
			return nil
		}
	}
}

// reap: worker health first (so OFFLINE workers' jobs become recoverable in
// the same pass), then lease recovery.
func (e *Engine) reap(ctx context.Context) error {
	if _, err := e.store.MarkStaleWorkers(ctx, time.Now(), e.cfg.DegradedAfter, e.cfg.OfflineAfter); err != nil {
		return err
	}
	_, err := e.recoverLeases(ctx, "lease reaper")
	return err
}

func (e *Engine) recoverLeases(ctx context.Context, by string) (int, error) {
	jobs, err := e.store.RecoverableJobs(ctx, time.Now(), 200)
	if err != nil {
		return 0, err
	}
	n := 0
	for i := range jobs {
		j := &jobs[i]
		reason := "lease expired"
		if j.LeaseExpiresAt != nil && j.LeaseExpiresAt.After(time.Now()) {
			reason = "worker went offline"
		}
		f := store.Finish{JobID: j.ID, Token: j.LeaseToken, Attempt: domain.AttemptAbandoned,
			Error: fmt.Sprintf("%s: %s held the lease and stopped responding", reason, j.WorkerID)}
		ev := domain.Event{Severity: domain.SeverityWarn, Component: "recovery", WorkerID: j.WorkerID}
		if j.Attempts < j.MaxAttempts {
			f.To = domain.StatusQueued
			ev.Type = "job.recovered"
			ev.Message = fmt.Sprintf("%s: job %s recovered from %s (%s); attempt %d abandoned, re-queued",
				by, j.ID, j.WorkerID, reason, j.Attempts)
		} else {
			d := retry.Decide(j, true, time.Now(), nil)
			f.To = d.To
			ev.Severity, ev.Type = domain.SeverityError, "job.dead_lettered"
			ev.Message = fmt.Sprintf("%s: job %s abandoned by %s (%s) on its final attempt; moved to %s",
				by, j.ID, j.WorkerID, reason, d.To)
		}
		f.Event = ev
		// Fenced with the stale token: if the worker acknowledged in the
		// meantime, this is a no-op instead of a double transition.
		got, err := e.store.FinishAttempt(ctx, f)
		if errors.Is(err, domain.ErrLeaseLost) {
			continue
		}
		if err != nil {
			return n, err
		}
		n++
		e.log.Warn("job recovered", "job_id", j.ID, "from_worker", j.WorkerID, "reason", reason, "status", got.Status)
		if got.Status == domain.StatusQueued {
			e.disp.Push(got.Ref())
		}
	}
	return n, nil
}

// reconcile re-syncs queue configs and re-buffers QUEUED jobs the
// dispatcher does not hold (missed notifications, buffer overflow, jobs
// changed by other processes). Pushes are idempotent.
func (e *Engine) reconcile(ctx context.Context) error {
	qs, err := e.store.ListQueues(ctx)
	if err != nil {
		return err
	}
	for i := range qs {
		e.disp.UpsertQueue(qs[i])
	}
	refs, err := e.store.ListReady(ctx, e.cfg.DispatchBuffer)
	if err != nil {
		return err
	}
	for _, r := range refs {
		if !e.disp.Push(r) {
			break // buffer full; the rest stay durable for the next pass
		}
	}
	return nil
}

// Status is a snapshot for /system/status and the workers API.
type Status struct {
	Embedded      bool                `json:"embedded"`
	Workers       int                 `json:"workers"`
	Concurrency   int                 `json:"concurrency"`
	Pool          []worker.WorkerInfo `json:"pool,omitempty"`
	Dispatcher    queue.Stats         `json:"dispatcher"`
	LeaseTTL      string              `json:"lease_ttl"`
	Heartbeat     string              `json:"heartbeat_interval"`
	AgingInterval string              `json:"aging_interval"`
}

func (e *Engine) Status() Status {
	s := Status{Embedded: e.pool != nil, Concurrency: e.cfg.Concurrency, Dispatcher: e.disp.Stats(),
		LeaseTTL: e.cfg.LeaseTTL.String(), Heartbeat: e.cfg.HeartbeatInterval.String(), AgingInterval: e.cfg.AgingInterval.String()}
	if e.pool != nil {
		s.Workers = e.pool.Size()
		s.Pool = e.pool.Workers()
	}
	return s
}
