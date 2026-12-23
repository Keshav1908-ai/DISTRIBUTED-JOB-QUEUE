-- QueueFlow initial schema.
-- All timestamps are INTEGER unix milliseconds (UTC): compact, index-friendly
-- and unambiguous across drivers. The same layout maps 1:1 to PostgreSQL
-- (BIGINT / TIMESTAMPTZ) when that backend is added.

CREATE TABLE queues (
    id                 TEXT PRIMARY KEY,
    name               TEXT NOT NULL UNIQUE,
    description        TEXT NOT NULL DEFAULT '',
    status             TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'PAUSED')),
    priority_policy    TEXT NOT NULL DEFAULT 'aging' CHECK (priority_policy IN ('strict', 'aging', 'weighted')),
    max_concurrency    INTEGER NOT NULL DEFAULT 0 CHECK (max_concurrency >= 0),
    rate_limit_per_sec REAL NOT NULL DEFAULT 0 CHECK (rate_limit_per_sec >= 0),
    max_depth          INTEGER NOT NULL DEFAULT 0 CHECK (max_depth >= 0),
    created_at         INTEGER NOT NULL,
    updated_at         INTEGER NOT NULL
);

INSERT INTO queues (id, name, description, created_at, updated_at)
VALUES ('q_default', 'default', 'Default queue for jobs submitted without a queue',
        CAST(unixepoch('subsec') * 1000 AS INTEGER), CAST(unixepoch('subsec') * 1000 AS INTEGER));

CREATE TABLE jobs (
    id                  TEXT PRIMARY KEY,
    queue_id            TEXT NOT NULL REFERENCES queues (id) ON DELETE CASCADE,
    name                TEXT NOT NULL,
    job_type            TEXT NOT NULL,
    payload             TEXT NOT NULL DEFAULT '{}',
    priority            INTEGER NOT NULL CHECK (priority BETWEEN 0 AND 3),
    status              TEXT NOT NULL CHECK (status IN ('CREATED', 'QUEUED', 'SCHEDULED', 'PROCESSING', 'RETRYING',
                                                        'COMPLETED', 'FAILED', 'CANCELLED', 'DEAD_LETTER')),
    max_attempts        INTEGER NOT NULL CHECK (max_attempts >= 1),
    attempts            INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    timeout_seconds     INTEGER NOT NULL CHECK (timeout_seconds > 0),
    retry_strategy      TEXT NOT NULL DEFAULT 'exponential_jitter',
    retry_base_delay_ms INTEGER NOT NULL DEFAULT 2000,
    dead_letter         INTEGER NOT NULL DEFAULT 1,
    idempotency_key     TEXT,
    request_hash        TEXT NOT NULL DEFAULT '',
    run_at              INTEGER NOT NULL,
    created_at          INTEGER NOT NULL,
    updated_at          INTEGER NOT NULL,
    started_at          INTEGER,
    completed_at        INTEGER,
    worker_id           TEXT,
    lease_token         TEXT,
    lease_expires_at    INTEGER,
    cancel_requested    INTEGER NOT NULL DEFAULT 0,
    last_error          TEXT NOT NULL DEFAULT '',
    result              TEXT,
    replay_of           TEXT REFERENCES jobs (id) ON DELETE SET NULL,
    schedule_id         TEXT
);

-- Idempotency keys are unique while set (single-tenant prototype; a tenant
-- column would join this index when multi-tenancy is added).
CREATE UNIQUE INDEX ux_jobs_idempotency ON jobs (idempotency_key) WHERE idempotency_key IS NOT NULL;
-- Dispatch index: ready work ordered by urgency then readiness.
CREATE INDEX ix_jobs_dispatch ON jobs (status, priority, run_at, created_at);
-- Lease recovery sweep: PROCESSING jobs whose lease has expired.
CREATE INDEX ix_jobs_lease ON jobs (status, lease_expires_at);
CREATE INDEX ix_jobs_queue_status ON jobs (queue_id, status);
CREATE INDEX ix_jobs_created ON jobs (created_at);
CREATE INDEX ix_jobs_type ON jobs (job_type);
CREATE INDEX ix_jobs_worker ON jobs (worker_id) WHERE worker_id IS NOT NULL;

CREATE TABLE job_attempts (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id         TEXT NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    attempt_number INTEGER NOT NULL,
    worker_id      TEXT NOT NULL,
    lease_token    TEXT NOT NULL,
    status         TEXT NOT NULL CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'TIMED_OUT', 'CANCELLED', 'ABANDONED')),
    started_at     INTEGER NOT NULL,
    finished_at    INTEGER,
    duration_ms    INTEGER,
    error_message  TEXT NOT NULL DEFAULT '',
    error_stack    TEXT NOT NULL DEFAULT '',
    UNIQUE (job_id, attempt_number)
);
CREATE INDEX ix_attempts_worker ON job_attempts (worker_id, started_at);
CREATE INDEX ix_attempts_finished ON job_attempts (finished_at);

-- One append-only table serves both the per-job timeline and the system
-- event log (job_id is NULL for worker/queue/system events).
CREATE TABLE events (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at INTEGER NOT NULL,
    severity   TEXT NOT NULL CHECK (severity IN ('debug', 'info', 'warn', 'error')),
    component  TEXT NOT NULL,
    type       TEXT NOT NULL,
    message    TEXT NOT NULL,
    job_id     TEXT REFERENCES jobs (id) ON DELETE CASCADE,
    worker_id  TEXT,
    queue_id   TEXT,
    metadata   TEXT
);
CREATE INDEX ix_events_job ON events (job_id, id) WHERE job_id IS NOT NULL;
CREATE INDEX ix_events_created ON events (created_at);
CREATE INDEX ix_events_worker ON events (worker_id, id) WHERE worker_id IS NOT NULL;

CREATE TABLE workers (
    id              TEXT PRIMARY KEY,
    hostname        TEXT NOT NULL,
    pid             INTEGER NOT NULL,
    mode            TEXT NOT NULL DEFAULT 'embedded',
    status          TEXT NOT NULL CHECK (status IN ('ONLINE', 'BUSY', 'IDLE', 'DEGRADED', 'OFFLINE')),
    concurrency     INTEGER NOT NULL CHECK (concurrency >= 1),
    active_jobs     INTEGER NOT NULL DEFAULT 0,
    jobs_completed  INTEGER NOT NULL DEFAULT 0,
    jobs_failed     INTEGER NOT NULL DEFAULT 0,
    last_heartbeat  INTEGER NOT NULL,
    started_at      INTEGER NOT NULL,
    stopped_at      INTEGER
);
CREATE INDEX ix_workers_status ON workers (status, last_heartbeat);

CREATE TABLE schedules (
    id              TEXT PRIMARY KEY,
    name            TEXT NOT NULL UNIQUE,
    queue_id        TEXT NOT NULL REFERENCES queues (id) ON DELETE CASCADE,
    job_type        TEXT NOT NULL,
    payload         TEXT NOT NULL DEFAULT '{}',
    priority        INTEGER NOT NULL DEFAULT 2,
    max_attempts    INTEGER NOT NULL DEFAULT 4,
    timeout_seconds INTEGER NOT NULL DEFAULT 60,
    cron_expression TEXT NOT NULL,
    timezone        TEXT NOT NULL DEFAULT 'UTC',
    enabled         INTEGER NOT NULL DEFAULT 1,
    next_run_at     INTEGER,
    last_run_at     INTEGER,
    last_job_id     TEXT,
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL
);
CREATE INDEX ix_schedules_due ON schedules (enabled, next_run_at);
