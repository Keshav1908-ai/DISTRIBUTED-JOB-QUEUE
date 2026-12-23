// Package store defines the persistence contracts. The SQLite implementation
// lives in store/sqlite; a PostgreSQL implementation can satisfy the same
// interfaces later without touching services or handlers.
//
// Contract for every implementation:
//   - State changes are compare-and-set on the current status, driven by
//     domain.SourcesOf, so illegal or racing transitions fail with
//     domain.ErrConflict instead of overwriting.
//   - A state change and the event describing it commit atomically.
//   - Not-found is reported as domain.ErrNotFound.
package store

import (
	"context"
	"time"

	"queueflow/internal/domain"
)

// JobRepository is the durable source of truth for jobs, attempts and their
// timeline. Lease operations (claim, renew, ack, recover) are added to this
// interface in Phase 2/3 alongside the worker pool that uses them.
type JobRepository interface {
	// CreateJob inserts job together with events. When job.IdempotencyKey is
	// set and a job with that key exists, the existing job is returned with
	// created=false (or ErrIdempotencyMismatch if the request hash differs).
	CreateJob(ctx context.Context, job *domain.Job, events []domain.Event) (stored *domain.Job, created bool, err error)
	GetJob(ctx context.Context, id string) (*domain.Job, error)
	ListJobs(ctx context.Context, f JobFilter) (JobPage, error)
	// TransitionJob moves a job to `to` if its current status allows it, and
	// records ev in the same transaction.
	TransitionJob(ctx context.Context, id string, to domain.Status, ev domain.Event) (*domain.Job, error)
	ListAttempts(ctx context.Context, jobID string) ([]domain.Attempt, error)
	// LastAttempts returns the most recent attempt of each given job.
	LastAttempts(ctx context.Context, jobIDs []string) (map[string]domain.Attempt, error)
	// RetryJob re-queues a FAILED or DEAD_LETTER job and grants it another
	// attempt budget. Attempt history is kept.
	RetryJob(ctx context.Context, id string, ev domain.Event) (*domain.Job, error)
	// DeleteJob removes a job that is not active (with its attempts and
	// timeline); active jobs must be cancelled first.
	DeleteJob(ctx context.Context, id string, ev domain.Event) error
	// ListWorkerAttempts is a worker's execution history (newest first).
	ListWorkerAttempts(ctx context.Context, workerID string, limit int) ([]WorkerAttempt, error)
	// CountByStatus counts jobs per status; queueID "" means all queues.
	CountByStatus(ctx context.Context, queueID string) (map[domain.Status]int, error)
}

type QueueRepository interface {
	CreateQueue(ctx context.Context, q *domain.Queue, ev domain.Event) (*domain.Queue, error)
	// GetQueue resolves by ID or by name.
	GetQueue(ctx context.Context, idOrName string) (*domain.Queue, error)
	ListQueues(ctx context.Context) ([]domain.Queue, error)
	UpdateQueue(ctx context.Context, id string, p QueuePatch, ev domain.Event) (*domain.Queue, error)
	// DeleteQueue always refuses while any job is PROCESSING. Pending jobs
	// block deletion unless force is set, in which case they are removed with
	// the queue. The default queue is protected.
	DeleteQueue(ctx context.Context, id string, force bool, ev domain.Event) error
	QueueStats(ctx context.Context) (map[string]*domain.QueueStats, error)
}

type EventRepository interface {
	AppendEvent(ctx context.Context, ev domain.Event) (domain.Event, error)
	ListEvents(ctx context.Context, f EventFilter) ([]domain.Event, error)
}

// Lease identifies who is claiming a job and for how long.
type Lease struct {
	WorkerID string
	// Token is the fencing token; every later write by this owner must
	// present it.
	Token string
	TTL   time.Duration
}

// Finish closes the current attempt of a PROCESSING job and moves the job to
// To. It is fenced: it only applies while Token still owns the job.
type Finish struct {
	JobID   string
	Token   string
	To      domain.Status
	Attempt domain.AttemptStatus
	// RunAt is the next eligibility time (RETRYING / QUEUED); nil = now.
	RunAt *time.Time
	Error string
	Stack string
	// Result is stored on COMPLETED.
	Result []byte
	// RefundAttempt grants one extra attempt (used when the attempt was cut
	// short by a graceful shutdown, which is not the job's fault).
	RefundAttempt bool
	Event         domain.Event
}

// LeaseRepository holds the ownership protocol: claim (compare-and-set),
// renew, finish, cancel request, plus the sweeps that the scheduler and the
// lease reaper run. See docs/ARCHITECTURE.md D3–D6.
type LeaseRepository interface {
	// ClaimJob moves a specific QUEUED job to PROCESSING under lease l and
	// opens attempt N+1. ErrConflict if the job is no longer QUEUED.
	ClaimJob(ctx context.Context, jobID string, l Lease) (*domain.Job, error)
	// ClaimNext atomically picks and claims the most eligible QUEUED job
	// (active queue, under its concurrency cap, aged priority order). Used
	// by standalone workers that have no in-memory dispatcher. ErrNotFound
	// when nothing is ready.
	ClaimNext(ctx context.Context, l Lease, agingInterval time.Duration) (*domain.Job, error)
	// RenewLease extends the lease; reports whether cancellation was
	// requested. ErrLeaseLost if token no longer owns the job.
	RenewLease(ctx context.Context, jobID, token string, ttl time.Duration) (cancelRequested bool, err error)
	FinishAttempt(ctx context.Context, f Finish) (*domain.Job, error)
	// CancelJob cancels a not-yet-running job outright (cancelled=true) or
	// flags a PROCESSING job for cooperative cancellation (cancelled=false).
	CancelJob(ctx context.Context, jobID string, ev domain.Event) (job *domain.Job, cancelled bool, err error)
	// PromoteDue moves SCHEDULED/RETRYING jobs whose run_at <= now to QUEUED.
	PromoteDue(ctx context.Context, now time.Time, limit int) ([]domain.Job, error)
	// RecoverableJobs lists PROCESSING jobs whose lease expired or whose
	// worker is OFFLINE/unknown.
	RecoverableJobs(ctx context.Context, now time.Time, limit int) ([]domain.Job, error)
	// ListReady returns QUEUED jobs (dispatcher rebuild / reconcile).
	ListReady(ctx context.Context, limit int) ([]domain.JobRef, error)
}

// WorkerRegistry persists worker registrations and heartbeats.
type WorkerRegistry interface {
	RegisterWorker(ctx context.Context, w *domain.Worker) error
	// Heartbeat refreshes liveness; a worker previously marked DEGRADED or
	// OFFLINE is revived (its old jobs have been recovered meanwhile).
	Heartbeat(ctx context.Context, id string, hb domain.HeartbeatInfo) error
	DeregisterWorker(ctx context.Context, id string, reason string) error
	GetWorker(ctx context.Context, id string) (*domain.Worker, error)
	ListWorkers(ctx context.Context, includeOffline bool) ([]domain.Worker, error)
	// MarkStaleWorkers degrades/offlines workers whose heartbeat is older
	// than the thresholds and returns the workers that changed.
	MarkStaleWorkers(ctx context.Context, now time.Time, degradedAfter, offlineAfter time.Duration) ([]domain.Worker, error)
	// MarkModeOffline marks every live worker of a mode OFFLINE (startup:
	// embedded workers died with the previous process).
	MarkModeOffline(ctx context.Context, mode, reason string) (int, error)
}

// ScheduleRepository persists recurring job definitions.
type ScheduleRepository interface {
	CreateSchedule(ctx context.Context, s *domain.Schedule, ev domain.Event) (*domain.Schedule, error)
	GetSchedule(ctx context.Context, idOrName string) (*domain.Schedule, error)
	ListSchedules(ctx context.Context) ([]domain.Schedule, error)
	UpdateSchedule(ctx context.Context, id string, p SchedulePatch, ev domain.Event) (*domain.Schedule, error)
	DeleteSchedule(ctx context.Context, id string, ev domain.Event) error
	// DueSchedules lists enabled schedules with next_run_at <= now.
	DueSchedules(ctx context.Context, now time.Time, limit int) ([]domain.Schedule, error)
	// AdvanceSchedule records a firing and moves next_run_at forward. It is
	// a compare-and-set on the expected next_run_at so a firing is recorded
	// once even if two schedulers race. Returns false if it lost.
	AdvanceSchedule(ctx context.Context, f ScheduleFiring) (bool, error)
}

// SchedulePatch: nil fields are unchanged. NextRunAt is recomputed by the
// caller whenever the expression, timezone or enabled flag changes.
type SchedulePatch struct {
	JobType        *string
	QueueID        *string
	Payload        []byte
	Priority       *domain.Priority
	MaxAttempts    *int
	TimeoutSeconds *int
	CronExpression *string
	Timezone       *string
	Enabled        *bool
	NextRunAt      **time.Time
}

type ScheduleFiring struct {
	ScheduleID   string
	ExpectedNext time.Time
	Next         *time.Time
	FiredAt      time.Time
	JobID        string
	Error        string
}

// MetricsRepository exposes the raw read models analytics are computed from.
type MetricsRepository interface {
	// FinishedAttempts in [from, to) joined with job attributes.
	FinishedAttempts(ctx context.Context, from, to time.Time, f MetricsFilter, limit int) ([]AttemptRow, error)
	// FirstAttemptWaits returns queue wait (ms) of first attempts started in range.
	FirstAttemptWaits(ctx context.Context, from, to time.Time, f MetricsFilter, limit int) ([]WaitRow, error)
	// CreatedJobs in [from, to).
	CreatedJobs(ctx context.Context, from, to time.Time, f MetricsFilter, limit int) ([]CreatedRow, error)
	// DeadLetterFacts summarises current DLQ contents.
	DeadLetterFacts(ctx context.Context, limit int) ([]DeadLetterFact, error)
	// DurationHistogram counts successful attempts with duration <= each bound (ms), all time.
	DurationHistogram(ctx context.Context, boundsMs []int64) (counts []int64, sumMs int64, total int64, err error)
	AttemptTotals(ctx context.Context) (map[domain.AttemptStatus]int64, error)
	WriteSamples(ctx context.Context, ts time.Time, queues []MetricSample, workers []WorkerSample, retain time.Duration) error
	MetricSamples(ctx context.Context, queueID string, from, to time.Time) ([]MetricSample, error)
	WorkerSamples(ctx context.Context, workerID string, from, to time.Time) ([]WorkerSample, error)
}

type MetricsFilter struct {
	QueueID  string
	Type     string
	WorkerID string
}

type AttemptRow struct {
	JobID      string
	Attempt    int
	WorkerID   string
	Status     domain.AttemptStatus
	StartedAt  time.Time
	FinishedAt time.Time
	DurationMs int64
	Type       string
	QueueID    string
	Priority   domain.Priority
	Error      string
}

type WaitRow struct {
	StartedAt time.Time
	WaitMs    int64
	Priority  domain.Priority
}

type CreatedRow struct {
	CreatedAt time.Time
	Priority  domain.Priority
	Type      string
	QueueID   string
	Status    domain.Status
}

type DeadLetterFact struct {
	JobID         string
	Type          string
	QueueID       string
	Attempts      int
	MaxAttempts   int
	LastError     string
	AttemptStatus domain.AttemptStatus
}

type MetricSample struct {
	Time         time.Time `json:"time"`
	QueueID      string    `json:"queue_id"`
	Pending      int       `json:"pending"`
	Processing   int       `json:"processing"`
	WorkersTotal int       `json:"workers_total"`
	WorkersBusy  int       `json:"workers_busy"`
	SlotsTotal   int       `json:"slots_total"`
	SlotsBusy    int       `json:"slots_busy"`
}

type WorkerSample struct {
	Time        time.Time           `json:"time"`
	WorkerID    string              `json:"worker_id"`
	Status      domain.WorkerStatus `json:"status"`
	ActiveJobs  int                 `json:"active_jobs"`
	Concurrency int                 `json:"concurrency"`
	CPUPercent  float64             `json:"cpu_percent"`
	MemBytes    int64               `json:"mem_bytes"`
}

// WorkerAttempt is an attempt row enriched with the job it belonged to.
type WorkerAttempt struct {
	domain.Attempt
	JobName string `json:"job_name"`
	JobType string `json:"job_type"`
	Queue   string `json:"queue"`
}

// Store bundles all repositories plus lifecycle hooks.
type Store interface {
	JobRepository
	QueueRepository
	EventRepository
	LeaseRepository
	WorkerRegistry
	ScheduleRepository
	MetricsRepository
	Ping(ctx context.Context) error
	Close() error
}

// JobSort is a whitelisted sort column.
type JobSort string

const (
	SortCreatedAt JobSort = "created_at"
	SortUpdatedAt JobSort = "updated_at"
	SortPriority  JobSort = "priority"
	SortStatus    JobSort = "status"
	SortName      JobSort = "name"
	SortAttempts  JobSort = "attempts"
	SortRunAt     JobSort = "run_at"
)

type JobFilter struct {
	Statuses   []domain.Status
	Priorities []domain.Priority
	QueueID    string
	Type       string
	WorkerID   string
	ScheduleID string
	// Search matches a job ID prefix or a substring of the name.
	Search        string
	CreatedAfter  *time.Time
	CreatedBefore *time.Time
	Sort          JobSort
	Desc          bool
	Limit         int
	Offset        int
}

type JobPage struct {
	Jobs   []domain.Job `json:"jobs"`
	Total  int          `json:"total"`
	Limit  int          `json:"limit"`
	Offset int          `json:"offset"`
}

// QueuePatch: nil fields are left unchanged.
type QueuePatch struct {
	Description     *string
	Status          *domain.QueueStatus
	PriorityPolicy  *domain.PriorityPolicy
	MaxConcurrency  *int
	RateLimitPerSec *float64
	MaxDepth        *int
}

type EventFilter struct {
	JobID      string
	WorkerID   string
	QueueID    string
	Component  string
	Severities []domain.Severity
	// TypePrefix matches events whose type starts with it, e.g. "job.".
	TypePrefix string
	Search     string
	Since      *time.Time
	Until      *time.Time
	// BeforeID pages backwards from an event ID (keyset pagination).
	BeforeID int64
	// AfterID returns events newer than this ID (live tailing).
	AfterID int64
	Limit   int
	// Ascending returns oldest first (used for job timelines).
	Ascending bool
}
