// Package jobs implements job submission and queries: validation, defaults,
// idempotency and the durable-first enqueue path.
package jobs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"time"
	"unicode"

	"queueflow/internal/domain"
	"queueflow/internal/store"
)

// Enqueuer is notified after a job has been durably committed. The in-memory
// dispatcher (Phase 2) implements it; it is an optimisation only, because the
// dispatcher can always rebuild its state from the repository.
type Enqueuer interface {
	Enqueue(job *domain.Job)
	// Withdraw drops a job that is no longer QUEUED (cancelled, deleted).
	Withdraw(jobID string)
}

type Defaults struct {
	MaxRetries      int
	TimeoutSeconds  int
	MaxPayloadBytes int
}

type Service struct {
	repo     store.Store
	defaults Defaults
	log      *slog.Logger
	now      func() time.Time
	enqueuer Enqueuer
}

func NewService(repo store.Store, d Defaults, log *slog.Logger) *Service {
	return &Service{repo: repo, defaults: d, log: log, now: time.Now}
}

// SetEnqueuer wires the dispatcher in once it exists.
func (s *Service) SetEnqueuer(e Enqueuer) { s.enqueuer = e }

// RetryPolicy is the optional per-job retry configuration.
type RetryPolicy struct {
	Strategy    string `json:"strategy"`
	BaseDelayMs *int64 `json:"base_delay_ms"`
}

// SubmitRequest is the public job submission contract (POST /api/v1/jobs).
type SubmitRequest struct {
	Name           string          `json:"name"`
	Type           string          `json:"type"`
	Queue          string          `json:"queue"`
	Payload        json.RawMessage `json:"payload"`
	Priority       string          `json:"priority"`
	MaxRetries     *int            `json:"max_retries"`
	Timeout        *int            `json:"timeout"` // seconds
	RunAt          *time.Time      `json:"run_at"`
	DelaySeconds   *int            `json:"delay_seconds"`
	IdempotencyKey string          `json:"idempotency_key"`
	Retry          *RetryPolicy    `json:"retry"`
	DeadLetter     *bool           `json:"dead_letter"`
}

var (
	typeRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_.\-]{0,99}$`)
	// MaxDelay bounds how far in the future a job may be scheduled.
	MaxDelay = 365 * 24 * time.Hour
)

// Submit validates req, persists the job and its creation events in one
// transaction, and only then hands it to the dispatcher. It returns the
// stored job and whether it was newly created (false = idempotent replay).
func (s *Service) Submit(ctx context.Context, req SubmitRequest) (*domain.Job, bool, error) {
	now := s.now().UTC()
	job, err := s.build(ctx, req, now)
	if err != nil {
		return nil, false, err
	}

	events := []domain.Event{{
		Time: now, Component: "api", Type: "job.created",
		Message:  fmt.Sprintf("Job %s (%s) submitted to queue %s with %s priority", job.ID, job.Name, job.QueueName, job.Priority),
		Metadata: mustJSON(map[string]any{"priority": job.Priority.String(), "type": job.Type, "max_attempts": job.MaxAttempts}),
	}}
	if job.Status == domain.StatusScheduled {
		events = append(events, domain.Event{Time: now, Component: "api", Type: "job.scheduled",
			Message: fmt.Sprintf("Job %s scheduled for %s", job.ID, job.RunAt.Format(time.RFC3339))})
	} else {
		events = append(events, domain.Event{Time: now, Component: "api", Type: "job.queued",
			Message: fmt.Sprintf("Job %s queued", job.ID)})
	}

	stored, created, err := s.repo.CreateJob(ctx, job, events)
	if err != nil {
		return nil, false, err
	}
	if created && s.enqueuer != nil && stored.Status == domain.StatusQueued {
		s.enqueuer.Enqueue(stored)
	}
	if created {
		s.log.Info("job submitted", "job_id", stored.ID, "type", stored.Type,
			"queue", stored.QueueName, "priority", stored.Priority.String(), "status", stored.Status)
	} else {
		s.log.Info("idempotent submission returned existing job", "job_id", stored.ID)
	}
	return stored, created, nil
}

func (s *Service) build(ctx context.Context, req SubmitRequest, now time.Time) (*domain.Job, error) {
	name := strings.TrimSpace(req.Name)
	if name == "" {
		return nil, domain.Invalid("name", "is required")
	}
	if len(name) > 200 {
		return nil, domain.Invalid("name", "must be at most 200 characters")
	}
	typ := strings.TrimSpace(req.Type)
	if !typeRe.MatchString(typ) {
		return nil, domain.Invalid("type", "must match %s", typeRe.String())
	}

	payload, err := normalisePayload(req.Payload, s.defaults.MaxPayloadBytes)
	if err != nil {
		return nil, err
	}

	prio, err := domain.ParsePriority(req.Priority)
	if err != nil {
		return nil, domain.Invalid("priority", "%v", err)
	}

	retries := s.defaults.MaxRetries
	if req.MaxRetries != nil {
		retries = *req.MaxRetries
	}
	if retries < 0 || retries > 25 {
		return nil, domain.Invalid("max_retries", "must be between 0 and 25")
	}

	timeout := s.defaults.TimeoutSeconds
	if req.Timeout != nil {
		timeout = *req.Timeout
	}
	if timeout < 1 || timeout > 3600 {
		return nil, domain.Invalid("timeout", "must be between 1 and 3600 seconds")
	}

	strategy := domain.DefaultRetryStrategy
	baseDelay := domain.DefaultRetryBaseDelayMs
	if req.Retry != nil {
		if strategy, err = domain.ParseRetryStrategy(req.Retry.Strategy); err != nil {
			return nil, domain.Invalid("retry.strategy", "%v", err)
		}
		if req.Retry.BaseDelayMs != nil {
			baseDelay = *req.Retry.BaseDelayMs
		}
	}
	if baseDelay < 10 || baseDelay > int64(time.Hour/time.Millisecond) {
		return nil, domain.Invalid("retry.base_delay_ms", "must be between 10 and 3600000")
	}

	runAt := now
	switch {
	case req.RunAt != nil && req.DelaySeconds != nil:
		return nil, domain.Invalid("run_at", "set either run_at or delay_seconds, not both")
	case req.DelaySeconds != nil:
		if *req.DelaySeconds < 0 || time.Duration(*req.DelaySeconds)*time.Second > MaxDelay {
			return nil, domain.Invalid("delay_seconds", "must be between 0 and %d", int(MaxDelay.Seconds()))
		}
		runAt = now.Add(time.Duration(*req.DelaySeconds) * time.Second)
	case req.RunAt != nil:
		if req.RunAt.Sub(now) > MaxDelay {
			return nil, domain.Invalid("run_at", "must be within %s", MaxDelay)
		}
		if req.RunAt.After(now) {
			runAt = req.RunAt.UTC()
		}
	}
	status := domain.StatusQueued
	// Anything due more than a second out is SCHEDULED; the scheduler
	// promotes it to QUEUED when due, so dispatch never happens early.
	if runAt.Sub(now) > time.Second {
		status = domain.StatusScheduled
	}

	key := strings.TrimSpace(req.IdempotencyKey)
	if len(key) > 200 {
		return nil, domain.Invalid("idempotency_key", "must be at most 200 characters")
	}
	for _, r := range key {
		if !unicode.IsPrint(r) {
			return nil, domain.Invalid("idempotency_key", "must contain printable characters only")
		}
	}

	queueName := strings.TrimSpace(req.Queue)
	if queueName == "" {
		queueName = domain.DefaultQueueName
	}
	q, err := s.repo.GetQueue(ctx, queueName)
	if errors.Is(err, domain.ErrNotFound) {
		return nil, domain.Invalid("queue", "queue %q does not exist", queueName)
	}
	if err != nil {
		return nil, err
	}

	deadLetter := true
	if req.DeadLetter != nil {
		deadLetter = *req.DeadLetter
	}

	job := &domain.Job{
		ID: domain.NewID("job"), QueueID: q.ID, QueueName: q.Name, Name: name, Type: typ,
		Payload: payload, Priority: prio, Status: status,
		MaxAttempts: retries + 1, TimeoutSeconds: timeout,
		RetryStrategy: strategy, RetryBaseDelayMs: baseDelay, DeadLetter: deadLetter,
		IdempotencyKey: key, RunAt: runAt, CreatedAt: now, UpdatedAt: now,
	}
	job.RequestHash = requestHash(job)
	return job, nil
}

// normalisePayload requires a JSON object (null/absent becomes {}) and stores
// it compacted.
func normalisePayload(raw json.RawMessage, maxBytes int) (json.RawMessage, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return json.RawMessage(`{}`), nil
	}
	if len(trimmed) > maxBytes {
		return nil, domain.Invalid("payload", "must be at most %d bytes", maxBytes)
	}
	// UseNumber keeps large integers (e.g. 64-bit IDs) exact instead of
	// rounding them through float64.
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.UseNumber()
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil || obj == nil || dec.More() {
		return nil, domain.Invalid("payload", "must be a JSON object")
	}
	out, err := json.Marshal(obj) // compact, sorted keys
	if err != nil {
		return nil, domain.Invalid("payload", "%v", err)
	}
	return out, nil
}

// requestHash fingerprints the fields that define "the same request" for
// idempotency. Scheduling time is excluded because relative delays differ on
// client retries.
func requestHash(j *domain.Job) string {
	h := sha256.New()
	fmt.Fprintf(h, "%s\x00%s\x00%s\x00%s\x00%d\x00%d\x00%d\x00%s\x00%d\x00%t",
		j.QueueID, j.Name, j.Type, j.Payload, j.Priority, j.MaxAttempts, j.TimeoutSeconds,
		j.RetryStrategy, j.RetryBaseDelayMs, j.DeadLetter)
	return hex.EncodeToString(h.Sum(nil))
}

func (s *Service) Get(ctx context.Context, id string) (*domain.Job, error) {
	return s.repo.GetJob(ctx, id)
}

func (s *Service) List(ctx context.Context, f store.JobFilter) (store.JobPage, error) {
	return s.repo.ListJobs(ctx, f)
}

func (s *Service) Timeline(ctx context.Context, id string) ([]domain.Event, error) {
	if _, err := s.repo.GetJob(ctx, id); err != nil {
		return nil, err
	}
	return s.repo.ListEvents(ctx, store.EventFilter{JobID: id, Ascending: true, Limit: 1000})
}

func (s *Service) Attempts(ctx context.Context, id string) ([]domain.Attempt, error) {
	if _, err := s.repo.GetJob(ctx, id); err != nil {
		return nil, err
	}
	return s.repo.ListAttempts(ctx, id)
}

// Cancel cancels a job that has not started (cancelled=true) or asks the
// worker running it to stop cooperatively (cancelled=false, the job stays
// PROCESSING until the handler returns).
func (s *Service) Cancel(ctx context.Context, id string) (*domain.Job, bool, error) {
	job, cancelled, err := s.repo.CancelJob(ctx, id, domain.Event{Component: "api"})
	if err != nil {
		return nil, false, err
	}
	if cancelled && s.enqueuer != nil {
		s.enqueuer.Withdraw(id)
	}
	s.log.Info("job cancel", "job_id", id, "cancelled", cancelled, "status", job.Status)
	return job, cancelled, nil
}

func mustJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
