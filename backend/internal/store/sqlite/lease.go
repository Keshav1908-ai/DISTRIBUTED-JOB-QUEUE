package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/store"
)

const (
	maxErrorLen = 8 << 10
	maxStackLen = 32 << 10
)

// claimSet is the shared SET clause of both claim paths. A fresh lease token
// is installed, the attempt counter advances, and any stale cancel flag from a
// previous round is cleared.
const claimSet = `UPDATE jobs SET status = 'PROCESSING', worker_id = ?, lease_token = ?, lease_expires_at = ?,
	attempts = attempts + 1, started_at = COALESCE(started_at, ?), updated_at = ?, cancel_requested = 0 `

func (db *DB) ClaimJob(ctx context.Context, jobID string, l store.Lease) (*domain.Job, error) {
	if l.Token == "" || l.WorkerID == "" || l.TTL <= 0 {
		return nil, errors.New("sqlite: ClaimJob requires worker, token and ttl")
	}
	var out *domain.Job
	err := db.tx(ctx, func(tx *sql.Tx) error {
		now := db.now()
		var attempts int
		// Compare-and-set on status = 'QUEUED': of any number of concurrent
		// claimers (goroutines or processes), exactly one gets a row back.
		err := tx.QueryRowContext(ctx, claimSet+`WHERE id = ? AND status = 'QUEUED' RETURNING attempts`,
			l.WorkerID, l.Token, ms(now.Add(l.TTL)), ms(now), ms(now), jobID).Scan(&attempts)
		if errors.Is(err, sql.ErrNoRows) {
			cur, gerr := getJob(ctx, tx, jobID)
			if gerr != nil {
				return gerr
			}
			return &domain.ConflictError{Resource: "job", ID: jobID, Current: string(cur.Status), Reason: "not claimable"}
		}
		if err != nil {
			return err
		}
		out, err = db.openAttempt(ctx, tx, jobID, attempts, l, now)
		return err
	})
	return out, err
}

func (db *DB) ClaimNext(ctx context.Context, l store.Lease, aging time.Duration) (*domain.Job, error) {
	if l.Token == "" || l.WorkerID == "" || l.TTL <= 0 {
		return nil, errors.New("sqlite: ClaimNext requires worker, token and ttl")
	}
	order := `j.priority, j.run_at, j.id`
	var orderArgs []any
	if aging > 0 {
		// Continuous aging: run_at + rank × interval. A job waiting k
		// intervals longer competes as if it were k levels more urgent.
		order = `j.run_at + j.priority * ?, j.id`
		orderArgs = append(orderArgs, aging.Milliseconds())
	}
	var out *domain.Job
	err := db.tx(ctx, func(tx *sql.Tx) error {
		now := db.now()
		args := []any{l.WorkerID, l.Token, ms(now.Add(l.TTL)), ms(now), ms(now), ms(now)}
		args = append(args, orderArgs...)
		var (
			id       string
			attempts int
		)
		// Pick-and-claim in ONE statement under SQLite's write lock, so two
		// standalone worker processes can never claim the same row.
		err := tx.QueryRowContext(ctx, claimSet+`WHERE status = 'QUEUED' AND id = (
				SELECT j.id FROM jobs j JOIN queues q ON q.id = j.queue_id
				WHERE j.status = 'QUEUED' AND j.run_at <= ? AND q.status = 'ACTIVE'
				  AND (q.max_concurrency = 0 OR
				       (SELECT COUNT(*) FROM jobs p WHERE p.queue_id = q.id AND p.status = 'PROCESSING') < q.max_concurrency)
				ORDER BY `+order+` LIMIT 1)
			RETURNING id, attempts`, args...).Scan(&id, &attempts)
		if errors.Is(err, sql.ErrNoRows) {
			return domain.ErrNotFound
		}
		if err != nil {
			return err
		}
		out, err = db.openAttempt(ctx, tx, id, attempts, l, now)
		return err
	})
	return out, err
}

func (db *DB) openAttempt(ctx context.Context, tx *sql.Tx, jobID string, n int, l store.Lease, now time.Time) (*domain.Job, error) {
	if _, err := tx.ExecContext(ctx, `INSERT INTO job_attempts
		(job_id, attempt_number, worker_id, lease_token, status, started_at) VALUES (?, ?, ?, ?, 'RUNNING', ?)`,
		jobID, n, l.WorkerID, l.Token, ms(now)); err != nil {
		return nil, fmt.Errorf("open attempt: %w", err)
	}
	j, err := getJob(ctx, tx, jobID)
	if err != nil {
		return nil, err
	}
	_, err = insertEvent(ctx, tx, domain.Event{
		Time: now, Component: "worker", Type: "job.started", JobID: jobID, WorkerID: l.WorkerID, QueueID: j.QueueID,
		Message: fmt.Sprintf("Attempt %d/%d of job %s started on %s", n, j.MaxAttempts, jobID, l.WorkerID),
	}, now)
	return j, err
}

func (db *DB) RenewLease(ctx context.Context, jobID, token string, ttl time.Duration) (bool, error) {
	var cancel int
	err := db.w.QueryRowContext(ctx, `UPDATE jobs SET lease_expires_at = ?
		WHERE id = ? AND lease_token = ? AND status = 'PROCESSING' RETURNING cancel_requested`,
		ms(db.now().Add(ttl)), jobID, token).Scan(&cancel)
	if errors.Is(err, sql.ErrNoRows) {
		return false, domain.ErrLeaseLost
	}
	return cancel != 0, err
}

func (db *DB) FinishAttempt(ctx context.Context, f store.Finish) (*domain.Job, error) {
	if err := domain.ValidateTransition(domain.StatusProcessing, f.To); err != nil {
		return nil, err
	}
	var out *domain.Job
	err := db.tx(ctx, func(tx *sql.Tx) error {
		now := db.now()
		var runAt, completedAt any
		switch f.To {
		case domain.StatusQueued, domain.StatusRetrying:
			r := now
			if f.RunAt != nil {
				r = *f.RunAt
			}
			runAt = ms(r)
		default:
			completedAt = ms(now)
		}
		var result any
		if f.Result != nil {
			result = string(f.Result)
		}
		errMsg := truncate(f.Error, maxErrorLen)
		refund := 0
		if f.RefundAttempt {
			refund = 1
		}
		var (
			workerID sql.NullString
			attempts int
		)
		// Fenced write: only the current lease holder can finish the job.
		err := tx.QueryRowContext(ctx, `UPDATE jobs SET status = ?, run_at = COALESCE(?, run_at), updated_at = ?,
				completed_at = ?, lease_token = NULL, lease_expires_at = NULL, cancel_requested = 0,
				last_error = CASE WHEN ? = '' THEN last_error ELSE ? END,
				result = COALESCE(?, result), max_attempts = max_attempts + ?
			WHERE id = ? AND status = 'PROCESSING' AND lease_token = ?
			RETURNING worker_id, attempts`,
			f.To, runAt, ms(now), completedAt, errMsg, errMsg, result, refund, f.JobID, f.Token).Scan(&workerID, &attempts)
		if errors.Is(err, sql.ErrNoRows) {
			if _, gerr := getJob(ctx, tx, f.JobID); gerr != nil {
				return gerr
			}
			return domain.ErrLeaseLost
		}
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE job_attempts SET status = ?, finished_at = ?,
				duration_ms = ? - started_at, error_message = ?, error_stack = ?
			WHERE job_id = ? AND lease_token = ? AND status = 'RUNNING'`,
			f.Attempt, ms(now), ms(now), errMsg, truncate(f.Stack, maxStackLen), f.JobID, f.Token); err != nil {
			return err
		}
		if workerID.Valid {
			var col string
			switch {
			case f.To == domain.StatusCompleted:
				col = "jobs_completed"
			case f.Attempt == domain.AttemptFailed || f.Attempt == domain.AttemptTimedOut:
				col = "jobs_failed"
			}
			if col != "" {
				if _, err := tx.ExecContext(ctx, `UPDATE workers SET `+col+` = `+col+` + 1 WHERE id = ?`, workerID.String); err != nil {
					return err
				}
			}
		}
		out, err = getJob(ctx, tx, f.JobID)
		if err != nil {
			return err
		}
		ev := f.Event
		ev.JobID, ev.QueueID = f.JobID, out.QueueID
		if ev.WorkerID == "" {
			ev.WorkerID = workerID.String
		}
		_, err = insertEvent(ctx, tx, ev, now)
		return err
	})
	return out, err
}

func (db *DB) CancelJob(ctx context.Context, jobID string, ev domain.Event) (*domain.Job, bool, error) {
	var (
		out       *domain.Job
		cancelled bool
	)
	err := db.tx(ctx, func(tx *sql.Tx) error {
		cur, err := getJob(ctx, tx, jobID)
		if err != nil {
			return err
		}
		now := db.now()
		switch cur.Status {
		case domain.StatusCancelled:
			out, cancelled = cur, true // idempotent
			return nil
		case domain.StatusProcessing:
			if cur.CancelRequested {
				out = cur
				return nil
			}
			// Cooperative: the owning worker sees the flag on its next lease
			// renewal and cancels the handler's context.
			if _, err := tx.ExecContext(ctx, `UPDATE jobs SET cancel_requested = 1, updated_at = ?
				WHERE id = ? AND status = 'PROCESSING'`, ms(now), jobID); err != nil {
				return err
			}
			ev.Type, ev.Severity = "job.cancel_requested", domain.SeverityWarn
			ev.Message = fmt.Sprintf("Cancellation requested for running job %s (worker %s)", jobID, cur.WorkerID)
			ev.WorkerID = cur.WorkerID
		case domain.StatusCreated, domain.StatusQueued, domain.StatusScheduled, domain.StatusRetrying:
			// The status guard keeps this atomic even though the write lock
			// is already held: belt and braces for other backends.
			res, err := tx.ExecContext(ctx, `UPDATE jobs SET status = 'CANCELLED', completed_at = ?, updated_at = ?
				WHERE id = ? AND status = ?`, ms(now), ms(now), jobID, cur.Status)
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n == 0 {
				return &domain.ConflictError{Resource: "job", ID: jobID, Current: string(cur.Status), Reason: "changed concurrently"}
			}
			cancelled = true
			ev.Type = "job.cancelled"
			ev.Message = fmt.Sprintf("Job %s cancelled while %s", jobID, cur.Status)
		default:
			return &domain.ConflictError{Resource: "job", ID: jobID, Current: string(cur.Status),
				Reason: "only queued, scheduled, retrying or processing jobs can be cancelled"}
		}
		ev.JobID, ev.QueueID = jobID, cur.QueueID
		if _, err := insertEvent(ctx, tx, ev, now); err != nil {
			return err
		}
		out, err = getJob(ctx, tx, jobID)
		return err
	})
	return out, cancelled, err
}

func (db *DB) PromoteDue(ctx context.Context, now time.Time, limit int) ([]domain.Job, error) {
	if limit <= 0 {
		limit = 500
	}
	var out []domain.Job
	err := db.tx(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `SELECT id, status FROM jobs
			WHERE status IN ('SCHEDULED', 'RETRYING') AND run_at <= ? ORDER BY run_at LIMIT ?`, ms(now), limit)
		if err != nil {
			return err
		}
		type due struct {
			id   string
			from domain.Status
		}
		var list []due
		for rows.Next() {
			var d due
			if err := rows.Scan(&d.id, &d.from); err != nil {
				rows.Close()
				return err
			}
			list = append(list, d)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, d := range list {
			res, err := tx.ExecContext(ctx, `UPDATE jobs SET status = 'QUEUED', updated_at = ? WHERE id = ? AND status = ?`,
				ms(db.now()), d.id, d.from)
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n == 0 {
				continue
			}
			j, err := getJob(ctx, tx, d.id)
			if err != nil {
				return err
			}
			msg := fmt.Sprintf("Scheduled job %s is due and was queued", d.id)
			if d.from == domain.StatusRetrying {
				msg = fmt.Sprintf("Backoff elapsed; job %s re-queued for attempt %d", d.id, j.Attempts+1)
			}
			if _, err := insertEvent(ctx, tx, domain.Event{Component: "scheduler", Type: "job.queued",
				JobID: d.id, QueueID: j.QueueID, Message: msg}, db.now()); err != nil {
				return err
			}
			out = append(out, *j)
		}
		return nil
	})
	return out, err
}

func (db *DB) RecoverableJobs(ctx context.Context, now time.Time, limit int) ([]domain.Job, error) {
	if limit <= 0 {
		limit = 200
	}
	rows, err := db.r.QueryContext(ctx, `SELECT `+jobColumns+jobFrom+`
		WHERE j.status = 'PROCESSING' AND (
			j.lease_expires_at IS NULL OR j.lease_expires_at < ? OR
			NOT EXISTS (SELECT 1 FROM workers w WHERE w.id = j.worker_id AND w.status <> 'OFFLINE'))
		ORDER BY j.lease_expires_at LIMIT ?`, ms(now), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *j)
	}
	return out, rows.Err()
}

func (db *DB) ListReady(ctx context.Context, limit int) ([]domain.JobRef, error) {
	if limit <= 0 {
		limit = 10000
	}
	rows, err := db.r.QueryContext(ctx, `SELECT id, queue_id, priority, run_at FROM jobs
		WHERE status = 'QUEUED' ORDER BY priority, run_at LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.JobRef
	for rows.Next() {
		var (
			r  domain.JobRef
			at int64
		)
		if err := rows.Scan(&r.ID, &r.QueueID, &r.Priority, &at); err != nil {
			return nil, err
		}
		r.ReadyAt = fromMs(at)
		out = append(out, r)
	}
	return out, rows.Err()
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…[truncated]"
}
