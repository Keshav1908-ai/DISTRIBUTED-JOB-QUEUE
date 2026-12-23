-- Phase 4: scheduling, analytics and observability.

-- When the job last became eligible to run as a fresh submission (creation
-- time, or the scheduled time for delayed jobs; reset by manual retry).
-- Queue wait = first attempt start - enqueued_at.
ALTER TABLE jobs ADD COLUMN enqueued_at INTEGER;
UPDATE jobs SET enqueued_at = run_at WHERE enqueued_at IS NULL;

CREATE INDEX ix_jobs_schedule ON jobs (schedule_id, created_at) WHERE schedule_id IS NOT NULL;
CREATE INDEX ix_jobs_completed ON jobs (completed_at) WHERE completed_at IS NOT NULL;
CREATE INDEX ix_attempts_started ON job_attempts (started_at);

-- Process resource usage reported with each heartbeat.
ALTER TABLE workers ADD COLUMN cpu_percent REAL NOT NULL DEFAULT 0;
ALTER TABLE workers ADD COLUMN mem_bytes INTEGER NOT NULL DEFAULT 0;
ALTER TABLE workers ADD COLUMN goroutines INTEGER NOT NULL DEFAULT 0;

ALTER TABLE schedules ADD COLUMN last_error TEXT NOT NULL DEFAULT '';
ALTER TABLE schedules ADD COLUMN fire_count INTEGER NOT NULL DEFAULT 0;

-- Periodic samples for time-series charts that cannot be derived from job
-- records (queue depth, fleet occupancy). queue_id '*' is the global row.
CREATE TABLE metric_samples (
    ts            INTEGER NOT NULL,
    queue_id      TEXT NOT NULL,
    pending       INTEGER NOT NULL,
    processing    INTEGER NOT NULL,
    workers_total INTEGER NOT NULL DEFAULT 0,
    workers_busy  INTEGER NOT NULL DEFAULT 0,
    slots_total   INTEGER NOT NULL DEFAULT 0,
    slots_busy    INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (queue_id, ts)
);
CREATE INDEX ix_metric_samples_ts ON metric_samples (ts);

-- Per-worker timeline (status, load, resources) for the worker detail page.
CREATE TABLE worker_samples (
    ts          INTEGER NOT NULL,
    worker_id   TEXT NOT NULL,
    status      TEXT NOT NULL,
    active_jobs INTEGER NOT NULL,
    concurrency INTEGER NOT NULL,
    cpu_percent REAL NOT NULL DEFAULT 0,
    mem_bytes   INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (worker_id, ts)
);
CREATE INDEX ix_worker_samples_ts ON worker_samples (ts);
