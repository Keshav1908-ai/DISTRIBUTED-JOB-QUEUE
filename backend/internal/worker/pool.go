package worker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/retry"
	"queueflow/internal/store"
	"queueflow/internal/sysstats"
)

// Causes attached to a running job's context when it is stopped early.
var (
	errLeaseLost       = errors.New("lease lost")
	errCancelRequested = errors.New("cancellation requested")
	errShutdown        = errors.New("worker shutting down")
	errCrashed         = errors.New("worker crashed (simulated)")
)

type Config struct {
	Workers     int
	Concurrency int
	// Mode is recorded on the worker row: "embedded" or "standalone".
	Mode              string
	LeaseTTL          time.Duration
	HeartbeatInterval time.Duration
	// TimeoutGrace is how long a handler may keep running after its context
	// is cancelled before the attempt is recorded anyway.
	TimeoutGrace time.Duration
	// IDPrefix names workers "<prefix>-NN"; random when empty.
	IDPrefix string
}

func (c *Config) defaults() {
	if c.Concurrency <= 0 {
		c.Concurrency = 1
	}
	if c.Mode == "" {
		c.Mode = "embedded"
	}
	if c.LeaseTTL <= 0 {
		c.LeaseTTL = 15 * time.Second
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = 2 * time.Second
	}
	if c.TimeoutGrace <= 0 {
		c.TimeoutGrace = 2 * time.Second
	}
	if c.IDPrefix == "" {
		var b [2]byte
		_, _ = rand.Read(b[:])
		c.IDPrefix = "worker-" + hex.EncodeToString(b[:])
	}
}

// Pool runs a resizable set of logical workers; each worker has Concurrency
// slots (goroutines) that acquire and execute jobs.
type Pool struct {
	cfg   Config
	store store.Store
	src   Source
	reg   *Registry
	log   *slog.Logger
	host  string
	stats *sysstats.Sampler

	hardCtx    context.Context
	hardCancel context.CancelCauseFunc

	mu      sync.Mutex
	started bool
	stopped bool
	seq     int
	active  []*Worker          // target set, in spawn order
	all     map[string]*Worker // including retiring workers until they exit
}

// Worker is one logical worker identity (one heartbeat, one row in workers).
type Worker struct {
	ID            string
	concurrency   int
	ctx           context.Context // parent of every execution on this worker
	cancel        context.CancelCauseFunc
	stopAcquiring context.CancelFunc
	acquireCtx    context.Context
	running       atomic.Int32
	retiring      atomic.Bool
	crashed       atomic.Bool
	done          chan struct{}
}

// WorkerInfo is a live snapshot for the API.
type WorkerInfo struct {
	ID          string `json:"id"`
	Concurrency int    `json:"concurrency"`
	Running     int    `json:"running"`
	Retiring    bool   `json:"retiring"`
	Crashed     bool   `json:"crashed"`
}

func NewPool(cfg Config, st store.Store, src Source, reg *Registry, log *slog.Logger) *Pool {
	cfg.defaults()
	host, _ := os.Hostname()
	if host == "" {
		host = "localhost"
	}
	return &Pool{cfg: cfg, store: st, src: src, reg: reg, log: log, host: host, all: map[string]*Worker{},
		stats: sysstats.NewSampler()}
}

// Start launches cfg.Workers workers.
func (p *Pool) Start() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started {
		return
	}
	p.started = true
	p.hardCtx, p.hardCancel = context.WithCancelCause(context.Background())
	for i := 0; i < p.cfg.Workers; i++ {
		p.spawnLocked()
	}
	p.log.Info("worker pool started", "workers", p.cfg.Workers, "concurrency", p.cfg.Concurrency, "mode", p.cfg.Mode)
}

func (p *Pool) spawnLocked() *Worker {
	p.seq++
	w := &Worker{ID: fmt.Sprintf("%s-%02d", p.cfg.IDPrefix, p.seq), concurrency: p.cfg.Concurrency, done: make(chan struct{})}
	w.ctx, w.cancel = context.WithCancelCause(p.hardCtx)
	w.acquireCtx, w.stopAcquiring = context.WithCancel(w.ctx)
	p.active = append(p.active, w)
	p.all[w.ID] = w
	go p.runWorker(w)
	return w
}

// Size is the current target number of workers.
func (p *Pool) Size() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.active)
}

// Concurrency is the per-worker slot count.
func (p *Pool) Concurrency() int { return p.cfg.Concurrency }

// Resize grows or shrinks the pool. Removed workers stop acquiring and
// drain their in-flight jobs in the background.
func (p *Pool) Resize(n int) error {
	if n < 0 || n > 64 {
		return domain.Invalid("workers", "must be between 0 and 64")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.started || p.stopped {
		return errors.New("worker pool is not running")
	}
	for len(p.active) < n {
		p.spawnLocked()
	}
	for len(p.active) > n {
		w := p.active[len(p.active)-1]
		p.active = p.active[:len(p.active)-1]
		w.retiring.Store(true)
		w.stopAcquiring()
	}
	p.log.Info("worker pool resized", "workers", n)
	return nil
}

// Crash simulates an abrupt worker death: no further heartbeats, no
// acknowledgements and no lease release. The monitor will declare it
// OFFLINE and the lease reaper will recover its jobs.
func (p *Pool) Crash(id string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	w := p.all[id]
	if w == nil || w.retiring.Load() || w.crashed.Load() {
		return domain.ErrNotFound
	}
	w.crashed.Store(true)
	w.cancel(errCrashed)
	for i, a := range p.active {
		if a == w {
			p.active = append(p.active[:i], p.active[i+1:]...)
			break
		}
	}
	p.log.Warn("simulated worker crash", "worker_id", id)
	return nil
}

func (p *Pool) Workers() []WorkerInfo {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]WorkerInfo, 0, len(p.all))
	for _, w := range p.all {
		out = append(out, WorkerInfo{ID: w.ID, Concurrency: w.concurrency, Running: int(w.running.Load()),
			Retiring: w.retiring.Load(), Crashed: w.crashed.Load()})
	}
	return out
}

// Stop drains gracefully: stop acquiring, let in-flight jobs finish while
// leases keep renewing, and when ctx expires cancel what is left, releasing
// those jobs back to the queue. Workers deregister as they exit.
func (p *Pool) Stop(ctx context.Context) {
	p.mu.Lock()
	if !p.started || p.stopped {
		p.mu.Unlock()
		return
	}
	p.stopped = true
	ws := make([]*Worker, 0, len(p.all))
	for _, w := range p.all {
		ws = append(ws, w)
		w.stopAcquiring()
	}
	p.active = nil
	p.mu.Unlock()

	running := 0
	for _, w := range ws {
		running += int(w.running.Load())
	}
	p.log.Info("worker pool draining", "workers", len(ws), "in_flight", running)

	allDone := make(chan struct{})
	go func() {
		for _, w := range ws {
			<-w.done
		}
		close(allDone)
	}()
	select {
	case <-allDone:
	case <-ctx.Done():
		p.log.Warn("drain deadline reached; releasing unfinished jobs")
		p.hardCancel(errShutdown)
		select {
		case <-allDone:
		case <-time.After(p.cfg.TimeoutGrace + 10*time.Second):
			p.log.Error("some handlers ignored cancellation; exiting without them")
		}
	}
	p.hardCancel(errShutdown)
	p.log.Info("worker pool stopped")
}

func bg() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 10*time.Second)
}

func (p *Pool) runWorker(w *Worker) {
	defer func() {
		p.mu.Lock()
		delete(p.all, w.ID)
		p.mu.Unlock()
		close(w.done)
	}()
	log := p.log.With("worker_id", w.ID)

	for attempt := 0; ; attempt++ {
		ctx, cancel := bg()
		err := p.store.RegisterWorker(ctx, &domain.Worker{ID: w.ID, Hostname: p.host, PID: os.Getpid(),
			Mode: p.cfg.Mode, Concurrency: w.concurrency})
		cancel()
		if err == nil {
			break
		}
		log.Error("worker registration failed", "error", err)
		select {
		case <-w.acquireCtx.Done():
			return
		case <-time.After(min(time.Duration(attempt+1)*time.Second, 10*time.Second)):
		}
	}
	log.Info("worker registered", "concurrency", w.concurrency)

	hbStop := make(chan struct{})
	hbDone := make(chan struct{})
	go p.heartbeat(w, hbStop, hbDone)

	var wg sync.WaitGroup
	for i := 0; i < w.concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.slot(w)
		}()
	}
	wg.Wait()
	close(hbStop)
	<-hbDone

	if w.crashed.Load() {
		log.Warn("worker exited without deregistering (simulated crash)")
		return
	}
	reason := "graceful shutdown"
	if w.retiring.Load() {
		reason = "scaled down"
	}
	ctx, cancel := bg()
	defer cancel()
	if err := p.store.DeregisterWorker(ctx, w.ID, reason); err != nil {
		log.Error("deregister failed", "error", err)
	}
	log.Info("worker stopped", "reason", reason)
}

func (p *Pool) heartbeat(w *Worker, stop <-chan struct{}, done chan<- struct{}) {
	defer close(done)
	t := time.NewTicker(p.cfg.HeartbeatInterval)
	defer t.Stop()
	// Beats continue through a drain (and a hard shutdown) until every slot
	// has exited; only a crash silences them.
	for {
		select {
		case <-stop:
			return
		case <-t.C:
		}
		if w.crashed.Load() {
			return // a dead process sends nothing
		}
		status := domain.WorkerIdle
		if w.running.Load() > 0 {
			status = domain.WorkerBusy
		}
		ctx, cancel := bg()
		rs := p.stats.Read()
		err := p.store.Heartbeat(ctx, w.ID, domain.HeartbeatInfo{Status: status, ActiveJobs: int(w.running.Load()),
			CPUPercent: rs.CPUPercent, MemBytes: rs.MemBytes, Goroutines: rs.Goroutines})
		cancel()
		if errors.Is(err, domain.ErrNotFound) {
			ctx, cancel := bg()
			err = p.store.RegisterWorker(ctx, &domain.Worker{ID: w.ID, Hostname: p.host, PID: os.Getpid(),
				Mode: p.cfg.Mode, Concurrency: w.concurrency})
			cancel()
		}
		if err != nil {
			p.log.Warn("heartbeat failed", "worker_id", w.ID, "error", err)
		}
	}
}

func (p *Pool) slot(w *Worker) {
	for {
		job, release, err := p.src.Acquire(w.acquireCtx, w.ID)
		if err != nil {
			if w.acquireCtx.Err() != nil {
				return
			}
			p.log.Error("acquire failed", "worker_id", w.ID, "error", err)
			select {
			case <-w.acquireCtx.Done():
				return
			case <-time.After(500 * time.Millisecond):
			}
			continue
		}
		w.running.Add(1)
		p.execute(w, job)
		w.running.Add(-1)
		release()
		if w.crashed.Load() {
			return
		}
	}
}

type result struct {
	out json.RawMessage
	err error
}

func (p *Pool) execute(w *Worker, job *domain.Job) {
	token := job.LeaseToken
	log := p.log.With("job_id", job.ID, "worker_id", w.ID, "attempt", job.Attempts, "type", job.Type)

	h, ok := p.reg.Lookup(job.Type)
	if !ok {
		p.fail(w, job, token, Permanent(fmt.Errorf("no handler registered for job type %q", job.Type)), domain.AttemptFailed, 0, log)
		return
	}

	base, cancelBase := context.WithCancelCause(w.ctx)
	execCtx, cancelTimeout := context.WithTimeout(base, time.Duration(job.TimeoutSeconds)*time.Second)
	defer cancelTimeout()
	defer cancelBase(nil)

	// Lease keeper: renew at TTL/3 so two consecutive failures still leave
	// time to recover; surface cancellation requests and lease loss.
	keeperStop := make(chan struct{})
	keeperDone := make(chan struct{})
	go func() {
		defer close(keeperDone)
		t := time.NewTicker(p.cfg.LeaseTTL / 3)
		defer t.Stop()
		for {
			select {
			case <-keeperStop:
				return
			case <-t.C:
			}
			if w.crashed.Load() {
				return
			}
			ctx, cancel := bg()
			cancelReq, err := p.store.RenewLease(ctx, job.ID, token, p.cfg.LeaseTTL)
			cancel()
			switch {
			case errors.Is(err, domain.ErrLeaseLost):
				cancelBase(errLeaseLost)
				return
			case err != nil:
				log.Warn("lease renewal failed; will retry", "error", err)
			case cancelReq:
				cancelBase(errCancelRequested)
			}
		}
	}()

	ex := &Execution{JobID: job.ID, Name: job.Name, Type: job.Type, Queue: job.QueueName, Payload: job.Payload,
		Attempt: job.Attempts, MaxAttempts: job.MaxAttempts, IdempotencyKey: job.IdempotencyKey, WorkerID: w.ID, Log: log}
	resCh := make(chan result, 1)
	start := time.Now()
	go func() {
		defer func() {
			if r := recover(); r != nil {
				resCh <- result{err: panicError(r)}
			}
		}()
		out, err := h.Handle(execCtx, ex)
		resCh <- result{out: out, err: err}
	}()

	var (
		res    result
		zombie bool
	)
	select {
	case res = <-resCh:
	case <-execCtx.Done():
		select {
		case res = <-resCh:
		case <-time.After(p.cfg.TimeoutGrace):
			zombie = true
			res = result{err: execCtx.Err()}
		}
	}
	close(keeperStop)
	<-keeperDone
	elapsed := time.Since(start)
	cause := context.Cause(base)
	timedOut := errors.Is(execCtx.Err(), context.DeadlineExceeded) && cause == nil

	switch {
	case w.crashed.Load() || errors.Is(cause, errCrashed):
		// A dead process writes nothing. The lease expires and the reaper
		// recovers the job.
		log.Warn("job abandoned by crashed worker")
	case res.err == nil && !zombie:
		p.complete(w, job, token, res.out, elapsed, log)
	case errors.Is(cause, errLeaseLost):
		p.leaseLost(w, job, "lease lost during execution; result discarded", log)
	case errors.Is(cause, errCancelRequested):
		p.finish(w, job, token, store.Finish{To: domain.StatusCancelled, Attempt: domain.AttemptCancelled,
			Error: "cancelled by request",
			Event: domain.Event{Severity: domain.SeverityWarn, Component: "worker", Type: "job.cancelled",
				Message: fmt.Sprintf("Job %s cancelled on %s after %s", job.ID, w.ID, elapsed.Round(time.Millisecond))}}, log)
	case errors.Is(cause, errShutdown):
		p.finish(w, job, token, store.Finish{To: domain.StatusQueued, Attempt: domain.AttemptAbandoned,
			RefundAttempt: true, Error: "worker shut down before the job finished",
			Event: domain.Event{Severity: domain.SeverityWarn, Component: "worker", Type: "job.released",
				Message: fmt.Sprintf("Worker %s shut down; job %s released back to the queue", w.ID, job.ID)}}, log)
	case timedOut:
		p.fail(w, job, token, fmt.Errorf("execution timed out after %ds", job.TimeoutSeconds), domain.AttemptTimedOut, elapsed, log)
	default:
		p.fail(w, job, token, res.err, domain.AttemptFailed, elapsed, log)
	}

	if zombie {
		log.Warn("handler ignored cancellation; its slot stays occupied until it returns")
		<-resCh
	}
}

func (p *Pool) complete(w *Worker, job *domain.Job, token string, out json.RawMessage, elapsed time.Duration, log *slog.Logger) {
	if out != nil && !json.Valid(out) {
		b, _ := json.Marshal(string(out))
		out = b
	}
	p.finish(w, job, token, store.Finish{To: domain.StatusCompleted, Attempt: domain.AttemptSucceeded, Result: out,
		Event: domain.Event{Component: "worker", Type: "job.completed",
			Message:  fmt.Sprintf("Job %s completed by %s in %s (attempt %d)", job.ID, w.ID, elapsed.Round(time.Millisecond), job.Attempts),
			Metadata: meta(map[string]any{"duration_ms": elapsed.Milliseconds(), "attempt": job.Attempts})}}, log)
}

func (p *Pool) fail(w *Worker, job *domain.Job, token string, err error, as domain.AttemptStatus, elapsed time.Duration, log *slog.Logger) {
	d := retry.Decide(job, IsPermanent(err), time.Now(), nil)
	msg := err.Error()
	ev := domain.Event{Component: "worker", WorkerID: w.ID,
		Metadata: meta(map[string]any{"attempt": job.Attempts, "max_attempts": job.MaxAttempts,
			"error": msg, "duration_ms": elapsed.Milliseconds(), "outcome": string(as)})}
	f := store.Finish{To: d.To, Attempt: as, Error: msg, Stack: StackOf(err)}
	switch d.To {
	case domain.StatusRetrying:
		f.RunAt = &d.RunAt
		ev.Severity, ev.Type = domain.SeverityWarn, "job.retry_scheduled"
		if as == domain.AttemptTimedOut {
			ev.Type = "job.timed_out"
		}
		ev.Message = fmt.Sprintf("Attempt %d/%d of job %s failed on %s: %s; retrying in %s",
			job.Attempts, job.MaxAttempts, job.ID, w.ID, msg, d.Delay.Round(time.Millisecond))
	case domain.StatusDeadLetter:
		ev.Severity, ev.Type = domain.SeverityError, "job.dead_lettered"
		why := fmt.Sprintf("after %d attempt(s)", job.Attempts)
		if IsPermanent(err) {
			why = "(unrecoverable error)"
		}
		ev.Message = fmt.Sprintf("Job %s moved to the dead letter queue %s: %s", job.ID, why, msg)
	default:
		ev.Severity, ev.Type = domain.SeverityError, "job.failed"
		ev.Message = fmt.Sprintf("Job %s failed permanently after %d attempt(s): %s", job.ID, job.Attempts, msg)
	}
	f.Event = ev
	p.finish(w, job, token, f, log)
}

func (p *Pool) finish(w *Worker, job *domain.Job, token string, f store.Finish, log *slog.Logger) {
	f.JobID, f.Token = job.ID, token
	if f.Event.WorkerID == "" {
		f.Event.WorkerID = w.ID
	}
	ctx, cancel := bg()
	defer cancel()
	got, err := p.store.FinishAttempt(ctx, f)
	switch {
	case errors.Is(err, domain.ErrLeaseLost):
		p.leaseLost(w, job, fmt.Sprintf("stale acknowledgement (%s) rejected by fencing token", f.To), log)
	case err != nil:
		// The lease will expire and the reaper will recover the job, so
		// a failed write here delays the job but never loses it.
		log.Error("could not record attempt outcome; lease will expire and the job will be recovered", "to", f.To, "error", err)
	default:
		log.Info("attempt finished", "status", got.Status, "attempt_outcome", f.Attempt)
	}
}

func (p *Pool) leaseLost(w *Worker, job *domain.Job, msg string, log *slog.Logger) {
	log.Warn(msg)
	ctx, cancel := bg()
	defer cancel()
	_, _ = p.store.AppendEvent(ctx, domain.Event{Severity: domain.SeverityWarn, Component: "worker",
		Type: "job.stale_ack_rejected", JobID: job.ID, WorkerID: w.ID, QueueID: job.QueueID,
		Message: fmt.Sprintf("Worker %s no longer owns job %s (attempt %d): %s", w.ID, job.ID, job.Attempts, msg)})
}

func meta(v map[string]any) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}
