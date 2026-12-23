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

// Store bundles all repositories plus lifecycle hooks.
type Store interface {
	JobRepository
	QueueRepository
	EventRepository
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
	Limit    int
	// Ascending returns oldest first (used for job timelines).
	Ascending bool
}
