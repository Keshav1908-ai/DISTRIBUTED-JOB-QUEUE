-- Phase 2/3: execution support.

-- attempt_budget is the number of attempts a job is granted per "round"
-- (max_retries + 1 at submission). A manual retry from FAILED/DEAD_LETTER
-- grants another budget on top of the attempts already used, so attempt
-- numbers keep increasing and history is never overwritten.
ALTER TABLE jobs ADD COLUMN attempt_budget INTEGER NOT NULL DEFAULT 1;
UPDATE jobs SET attempt_budget = max_attempts;

-- Promotion sweep: SCHEDULED/RETRYING jobs whose run_at has passed.
CREATE INDEX ix_jobs_due ON jobs (status, run_at);
