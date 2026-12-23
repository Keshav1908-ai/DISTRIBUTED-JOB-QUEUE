package domain

import (
	"encoding/json"
	"fmt"
	"time"
)

// RetryStrategy selects how the delay between attempts is computed.
type RetryStrategy string

const (
	RetryFixed              RetryStrategy = "fixed"
	RetryExponential        RetryStrategy = "exponential"
	RetryExponentialJitter  RetryStrategy = "exponential_jitter"
	DefaultRetryStrategy                  = RetryExponentialJitter
	DefaultRetryBaseDelayMs int64         = 2000
)

func ParseRetryStrategy(s string) (RetryStrategy, error) {
	switch RetryStrategy(s) {
	case "":
		return DefaultRetryStrategy, nil
	case RetryFixed, RetryExponential, RetryExponentialJitter:
		return RetryStrategy(s), nil
	}
	return "", fmt.Errorf("unknown retry strategy %q (want fixed, exponential or exponential_jitter)", s)
}

// Job is the durable record of a unit of work. SQLite holds the source of
// truth; any in-memory queue is an index that can be rebuilt from it.
type Job struct {
	ID        string          `json:"id"`
	QueueID   string          `json:"queue_id"`
	QueueName string          `json:"queue"`
	Name      string          `json:"name"`
	Type      string          `json:"type"`
	Payload   json.RawMessage `json:"payload"`
	Priority  Priority        `json:"priority"`
	Status    Status          `json:"status"`

	MaxAttempts int `json:"max_attempts"`
	Attempts    int `json:"attempts"`
	// AttemptBudget is the attempts granted per round (max_retries + 1);
	// a manual retry grants another budget.
	AttemptBudget    int           `json:"attempt_budget"`
	TimeoutSeconds   int           `json:"timeout_seconds"`
	RetryStrategy    RetryStrategy `json:"retry_strategy"`
	RetryBaseDelayMs int64         `json:"retry_base_delay_ms"`
	// DeadLetter: when attempts are exhausted the job goes to DEAD_LETTER
	// (true, the default) or FAILED (false).
	DeadLetter bool `json:"dead_letter"`

	IdempotencyKey string `json:"idempotency_key,omitempty"`
	// RequestHash fingerprints the submission so a reused idempotency key
	// with a different body is detected.
	RequestHash string `json:"-"`

	// RunAt is the earliest time the job may be dispatched (scheduled jobs and
	// retry backoff both move it forward).
	RunAt time.Time `json:"run_at"`
	// EnqueuedAt is when the job first became eligible this round (queue
	// wait is measured from here).
	EnqueuedAt  time.Time  `json:"enqueued_at"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
	StartedAt   *time.Time `json:"started_at,omitempty"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`

	// Lease fields. LeaseToken is a fencing token: acks and state changes
	// from a worker must present it, so a worker that lost its lease (and
	// whose job was recovered) cannot complete the job.
	WorkerID       string     `json:"worker_id,omitempty"`
	LeaseToken     string     `json:"-"`
	LeaseExpiresAt *time.Time `json:"lease_expires_at,omitempty"`

	CancelRequested bool            `json:"cancel_requested"`
	LastError       string          `json:"last_error,omitempty"`
	Result          json.RawMessage `json:"result,omitempty"`
	ReplayOf        string          `json:"replay_of,omitempty"`
	ScheduleID      string          `json:"schedule_id,omitempty"`
}

// Duration is the wall time of the job from first start to completion.
func (j *Job) Duration() *int64 {
	if j.StartedAt == nil || j.CompletedAt == nil {
		return nil
	}
	d := j.CompletedAt.Sub(*j.StartedAt).Milliseconds()
	return &d
}

// JobRef is the minimal, immutable view of a ready job that the dispatcher
// keeps in memory. The full record is always re-read from the store on claim.
type JobRef struct {
	ID       string
	QueueID  string
	Priority Priority
	// ReadyAt is when the job became eligible (its run_at); used for FIFO
	// order within a priority and for aging.
	ReadyAt time.Time
}

// Ref returns the dispatcher view of j.
func (j *Job) Ref() JobRef {
	return JobRef{ID: j.ID, QueueID: j.QueueID, Priority: j.Priority, ReadyAt: j.RunAt}
}

// QueueStatus is whether a queue's jobs are dispatched.
type QueueStatus string

const (
	QueueActive QueueStatus = "ACTIVE"
	QueuePaused QueueStatus = "PAUSED"
)

// PriorityPolicy selects how the dispatcher orders priorities.
type PriorityPolicy string

const (
	// PolicyStrict always serves the most urgent non-empty priority level.
	PolicyStrict PriorityPolicy = "strict"
	// PolicyAging promotes a job one level per aging interval of waiting,
	// which bounds starvation of low-priority work.
	PolicyAging PriorityPolicy = "aging"
	// PolicyWeighted serves levels in a weighted round robin (8:4:2:1).
	PolicyWeighted PriorityPolicy = "weighted"
)

func ParsePriorityPolicy(s string) (PriorityPolicy, error) {
	switch PriorityPolicy(s) {
	case "":
		return PolicyAging, nil
	case PolicyStrict, PolicyAging, PolicyWeighted:
		return PriorityPolicy(s), nil
	}
	return "", fmt.Errorf("unknown priority policy %q (want strict, aging or weighted)", s)
}

// DefaultQueueID is the seeded queue jobs land in when none is given. It
// cannot be deleted.
const (
	DefaultQueueID   = "q_default"
	DefaultQueueName = "default"
)

type Queue struct {
	ID             string         `json:"id"`
	Name           string         `json:"name"`
	Description    string         `json:"description"`
	Status         QueueStatus    `json:"status"`
	PriorityPolicy PriorityPolicy `json:"priority_policy"`
	// MaxConcurrency caps jobs of this queue in PROCESSING at once (0 = no cap).
	MaxConcurrency int `json:"max_concurrency"`
	// RateLimitPerSec caps dispatches per second (0 = unlimited).
	RateLimitPerSec float64 `json:"rate_limit_per_sec"`
	// MaxDepth rejects new submissions above this many pending jobs (0 = no cap).
	MaxDepth  int       `json:"max_depth"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`

	// Stats is filled by list/get endpoints.
	Stats *QueueStats `json:"stats,omitempty"`
}

type QueueStats struct {
	Pending    int `json:"pending"` // QUEUED + SCHEDULED + RETRYING
	Queued     int `json:"queued"`
	Scheduled  int `json:"scheduled"`
	Retrying   int `json:"retrying"`
	Processing int `json:"processing"`
	Completed  int `json:"completed"`
	Failed     int `json:"failed"` // FAILED + DEAD_LETTER
	Cancelled  int `json:"cancelled"`
	Total      int `json:"total"`
}

// Severity of an Event.
type Severity string

const (
	SeverityDebug Severity = "debug"
	SeverityInfo  Severity = "info"
	SeverityWarn  Severity = "warn"
	SeverityError Severity = "error"
)

// Event is an append-only record used for both a job's execution timeline and
// the system-wide event log.
type Event struct {
	ID        int64           `json:"id"`
	Time      time.Time       `json:"time"`
	Severity  Severity        `json:"severity"`
	Component string          `json:"component"` // api, scheduler, worker, queue, recovery, ...
	Type      string          `json:"type"`      // job.created, job.queued, worker.registered, ...
	Message   string          `json:"message"`
	JobID     string          `json:"job_id,omitempty"`
	WorkerID  string          `json:"worker_id,omitempty"`
	QueueID   string          `json:"queue_id,omitempty"`
	Metadata  json.RawMessage `json:"metadata,omitempty"`
}

// AttemptStatus is the outcome of one execution attempt.
type AttemptStatus string

const (
	AttemptRunning   AttemptStatus = "RUNNING"
	AttemptSucceeded AttemptStatus = "SUCCEEDED"
	AttemptFailed    AttemptStatus = "FAILED"
	AttemptTimedOut  AttemptStatus = "TIMED_OUT"
	AttemptCancelled AttemptStatus = "CANCELLED"
	// AttemptAbandoned: the worker lost its lease (crash, stall) and the job
	// was recovered.
	AttemptAbandoned AttemptStatus = "ABANDONED"
)

type Attempt struct {
	ID           int64         `json:"id"`
	JobID        string        `json:"job_id"`
	Number       int           `json:"attempt"`
	WorkerID     string        `json:"worker_id"`
	Status       AttemptStatus `json:"status"`
	StartedAt    time.Time     `json:"started_at"`
	FinishedAt   *time.Time    `json:"finished_at,omitempty"`
	DurationMs   *int64        `json:"duration_ms,omitempty"`
	ErrorMessage string        `json:"error_message,omitempty"`
	ErrorStack   string        `json:"error_stack,omitempty"`
}

// WorkerStatus is the health/occupancy of a worker.
type WorkerStatus string

const (
	WorkerOnline   WorkerStatus = "ONLINE"
	WorkerBusy     WorkerStatus = "BUSY"
	WorkerIdle     WorkerStatus = "IDLE"
	WorkerDegraded WorkerStatus = "DEGRADED"
	WorkerOffline  WorkerStatus = "OFFLINE"
)

type Worker struct {
	ID            string       `json:"id"`
	Hostname      string       `json:"hostname"`
	PID           int          `json:"pid"`
	Mode          string       `json:"mode"` // embedded | standalone
	Status        WorkerStatus `json:"status"`
	Concurrency   int          `json:"concurrency"`
	ActiveJobs    int          `json:"active_jobs"`
	JobsCompleted int64        `json:"jobs_completed"`
	JobsFailed    int64        `json:"jobs_failed"`
	LastHeartbeat time.Time    `json:"last_heartbeat"`
	StartedAt     time.Time    `json:"started_at"`
	StoppedAt     *time.Time   `json:"stopped_at,omitempty"`
	// Resource usage of the worker's process, reported with heartbeats.
	CPUPercent float64 `json:"cpu_percent"`
	MemBytes   int64   `json:"mem_bytes"`
	Goroutines int     `json:"goroutines"`
}

// HeartbeatInfo is what a worker reports on every beat.
type HeartbeatInfo struct {
	Status     WorkerStatus
	ActiveJobs int
	CPUPercent float64
	MemBytes   int64
	Goroutines int
}

// Schedule is a recurring job definition driven by a cron expression.
type Schedule struct {
	ID             string          `json:"id"`
	Name           string          `json:"name"`
	QueueID        string          `json:"queue_id"`
	QueueName      string          `json:"queue"`
	JobType        string          `json:"job_type"`
	Payload        json.RawMessage `json:"payload"`
	Priority       Priority        `json:"priority"`
	MaxAttempts    int             `json:"max_attempts"`
	TimeoutSeconds int             `json:"timeout_seconds"`
	CronExpression string          `json:"cron_expression"`
	Timezone       string          `json:"timezone"`
	Enabled        bool            `json:"enabled"`
	NextRunAt      *time.Time      `json:"next_run_at,omitempty"`
	LastRunAt      *time.Time      `json:"last_run_at,omitempty"`
	LastJobID      string          `json:"last_job_id,omitempty"`
	LastError      string          `json:"last_error,omitempty"`
	FireCount      int             `json:"fire_count"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
	// Description is a human-readable rendering of CronExpression.
	Description string `json:"description,omitempty"`
}
