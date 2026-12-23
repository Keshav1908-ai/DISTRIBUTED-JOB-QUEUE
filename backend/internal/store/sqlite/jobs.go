package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"queueflow/internal/domain"
	"queueflow/internal/store"
)

// jobColumns is the canonical projection for scanJob. Jobs are always read
// joined with their queue so responses carry the queue name.
const jobColumns = `j.id, j.queue_id, q.name, j.name, j.job_type, j.payload, j.priority, j.status,
	j.max_attempts, j.attempts, j.timeout_seconds, j.retry_strategy, j.retry_base_delay_ms, j.dead_letter,
	j.idempotency_key, j.request_hash, j.run_at, j.created_at, j.updated_at, j.started_at, j.completed_at,
	j.worker_id, j.lease_token, j.lease_expires_at, j.cancel_requested, j.last_error, j.result,
	j.replay_of, j.schedule_id, j.attempt_budget, j.enqueued_at`

const jobFrom = ` FROM jobs j JOIN queues q ON q.id = j.queue_id `

type scanner interface{ Scan(dest ...any) error }

func scanJob(s scanner) (*domain.Job, error) {
	var (
		j                                       domain.Job
		payload                                 string
		idem, workerID, lease, replay, schedule sql.NullString
		result                                  sql.NullString
		runAt, createdAt, updatedAt             int64
		started, completed, leaseExp            sql.NullInt64
		deadLetter, cancelReq                   int
		enqueued                                sql.NullInt64
	)
	err := s.Scan(&j.ID, &j.QueueID, &j.QueueName, &j.Name, &j.Type, &payload, &j.Priority, &j.Status,
		&j.MaxAttempts, &j.Attempts, &j.TimeoutSeconds, &j.RetryStrategy, &j.RetryBaseDelayMs, &deadLetter,
		&idem, &j.RequestHash, &runAt, &createdAt, &updatedAt, &started, &completed,
		&workerID, &lease, &leaseExp, &cancelReq, &j.LastError, &result,
		&replay, &schedule, &j.AttemptBudget, &enqueued)
	if err != nil {
		return nil, err
	}
	j.Payload = []byte(payload)
	if result.Valid {
		j.Result = []byte(result.String)
	}
	j.DeadLetter = deadLetter != 0
	j.CancelRequested = cancelReq != 0
	j.IdempotencyKey = idem.String
	j.WorkerID = workerID.String
	j.LeaseToken = lease.String
	j.ReplayOf = replay.String
	j.ScheduleID = schedule.String
	j.RunAt = fromMs(runAt)
	j.CreatedAt = fromMs(createdAt)
	j.UpdatedAt = fromMs(updatedAt)
	j.StartedAt = fromNullMs(started)
	j.CompletedAt = fromNullMs(completed)
	j.LeaseExpiresAt = fromNullMs(leaseExp)
	j.EnqueuedAt = j.RunAt
	if enqueued.Valid {
		j.EnqueuedAt = fromMs(enqueued.Int64)
	}
	return &j, nil
}

func getJob(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, id string) (*domain.Job, error) {
	j, err := scanJob(q.QueryRowContext(ctx, `SELECT `+jobColumns+jobFrom+`WHERE j.id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	return j, err
}

func (db *DB) GetJob(ctx context.Context, id string) (*domain.Job, error) {
	return getJob(ctx, db.r, id)
}

func (db *DB) CreateJob(ctx context.Context, job *domain.Job, events []domain.Event) (*domain.Job, bool, error) {
	if err := domain.ValidateTransition(domain.StatusCreated, job.Status); err != nil {
		return nil, false, err
	}
	var (
		stored  *domain.Job
		created bool
	)
	err := db.tx(ctx, func(tx *sql.Tx) error {
		// The single writer connection + BEGIN IMMEDIATE serialises this
		// check-then-insert; the partial unique index is a second line of
		// defence should another backend relax that.
		if job.IdempotencyKey != "" {
			existing, err := scanJob(tx.QueryRowContext(ctx,
				`SELECT `+jobColumns+jobFrom+`WHERE j.idempotency_key = ?`, job.IdempotencyKey))
			switch {
			case err == nil:
				if existing.RequestHash != job.RequestHash {
					return domain.ErrIdempotencyMismatch
				}
				stored = existing
				return nil
			case !errors.Is(err, sql.ErrNoRows):
				return err
			}
		}

		if err := db.admit(ctx, tx, job.QueueID); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO jobs (
			id, queue_id, name, job_type, payload, priority, status, max_attempts, attempts, timeout_seconds,
			retry_strategy, retry_base_delay_ms, dead_letter, idempotency_key, request_hash, run_at,
			created_at, updated_at, replay_of, schedule_id, attempt_budget, enqueued_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			job.ID, job.QueueID, job.Name, job.Type, string(job.Payload), int(job.Priority), job.Status,
			job.MaxAttempts, job.TimeoutSeconds, job.RetryStrategy, job.RetryBaseDelayMs, boolInt(job.DeadLetter),
			nullStr(job.IdempotencyKey), job.RequestHash, ms(job.RunAt), ms(job.CreatedAt), ms(job.UpdatedAt),
			nullStr(job.ReplayOf), nullStr(job.ScheduleID), job.MaxAttempts, ms(job.RunAt))
		if err != nil {
			if isConstraint(err, "FOREIGN KEY") {
				return domain.Invalid("queue", "queue %s does not exist", job.QueueID)
			}
			return fmt.Errorf("insert job: %w", err)
		}
		for _, ev := range events {
			ev.JobID = job.ID
			if ev.QueueID == "" {
				ev.QueueID = job.QueueID
			}
			if _, err := insertEvent(ctx, tx, ev, db.now()); err != nil {
				return err
			}
		}
		stored, err = getJob(ctx, tx, job.ID)
		created = true
		return err
	})
	if err != nil {
		return nil, false, err
	}
	return stored, created, nil
}

func (db *DB) TransitionJob(ctx context.Context, id string, to domain.Status, ev domain.Event) (*domain.Job, error) {
	from := domain.SourcesOf(to)
	if len(from) == 0 {
		return nil, &domain.TransitionError{From: "*", To: to}
	}
	var out *domain.Job
	err := db.tx(ctx, func(tx *sql.Tx) error {
		now := ms(db.now())
		args := []any{to, now}
		for _, s := range from {
			args = append(args, s)
		}
		args = append(args, id)

		// Compare-and-set: the status guard makes the transition atomic with
		// respect to every other writer.
		res, err := tx.ExecContext(ctx, `UPDATE jobs SET status = ?, updated_at = ?
			WHERE status IN (`+placeholders(len(from))+`) AND id = ?`, args...)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			cur, err := getJob(ctx, tx, id)
			if err != nil {
				return err
			}
			return &domain.ConflictError{Resource: "job", ID: id, Current: string(cur.Status),
				Reason: (&domain.TransitionError{From: cur.Status, To: to}).Error()}
		}
		out, err = getJob(ctx, tx, id)
		if err != nil {
			return err
		}
		ev.JobID = id
		if ev.QueueID == "" {
			ev.QueueID = out.QueueID
		}
		_, err = insertEvent(ctx, tx, ev, db.now())
		return err
	})
	return out, err
}

func (db *DB) ListJobs(ctx context.Context, f store.JobFilter) (store.JobPage, error) {
	where, args := jobWhere(f)

	limit := f.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}
	offset := max(f.Offset, 0)

	page := store.JobPage{Limit: limit, Offset: offset, Jobs: []domain.Job{}}
	if err := db.r.QueryRowContext(ctx, `SELECT COUNT(*)`+jobFrom+where, args...).Scan(&page.Total); err != nil {
		return page, err
	}

	col := map[store.JobSort]string{
		store.SortCreatedAt: "j.created_at", store.SortUpdatedAt: "j.updated_at",
		store.SortPriority: "j.priority", store.SortStatus: "j.status", store.SortName: "j.name",
		store.SortAttempts: "j.attempts", store.SortRunAt: "j.run_at",
	}[f.Sort]
	if col == "" {
		col = "j.created_at"
	}
	dir := "ASC"
	if f.Desc {
		dir = "DESC"
	}
	// j.id is a ULID, so it is a stable, time-ordered tiebreaker.
	q := `SELECT ` + jobColumns + jobFrom + where +
		fmt.Sprintf(` ORDER BY %s %s, j.id %s LIMIT ? OFFSET ?`, col, dir, dir)
	rows, err := db.r.QueryContext(ctx, q, append(args, limit, offset)...)
	if err != nil {
		return page, err
	}
	defer rows.Close()
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return page, err
		}
		page.Jobs = append(page.Jobs, *j)
	}
	return page, rows.Err()
}

func jobWhere(f store.JobFilter) (string, []any) {
	var (
		conds []string
		args  []any
	)
	if len(f.Statuses) > 0 {
		conds = append(conds, "j.status IN ("+placeholders(len(f.Statuses))+")")
		for _, s := range f.Statuses {
			args = append(args, s)
		}
	}
	if len(f.Priorities) > 0 {
		conds = append(conds, "j.priority IN ("+placeholders(len(f.Priorities))+")")
		for _, p := range f.Priorities {
			args = append(args, int(p))
		}
	}
	if f.QueueID != "" {
		conds = append(conds, "j.queue_id = ?")
		args = append(args, f.QueueID)
	}
	if f.Type != "" {
		conds = append(conds, "j.job_type = ?")
		args = append(args, f.Type)
	}
	if f.WorkerID != "" {
		conds = append(conds, "j.worker_id = ?")
		args = append(args, f.WorkerID)
	}
	if f.ScheduleID != "" {
		conds = append(conds, "j.schedule_id = ?")
		args = append(args, f.ScheduleID)
	}
	if s := strings.TrimSpace(f.Search); s != "" {
		conds = append(conds, `(j.id LIKE ? ESCAPE '\' OR j.name LIKE ? ESCAPE '\')`)
		esc := likeEscape(s)
		args = append(args, esc+"%", "%"+esc+"%")
	}
	if f.CreatedAfter != nil {
		conds = append(conds, "j.created_at >= ?")
		args = append(args, ms(*f.CreatedAfter))
	}
	if f.CreatedBefore != nil {
		conds = append(conds, "j.created_at < ?")
		args = append(args, ms(*f.CreatedBefore))
	}
	if len(conds) == 0 {
		return "", nil
	}
	return " WHERE " + strings.Join(conds, " AND "), args
}

func (db *DB) ListAttempts(ctx context.Context, jobID string) ([]domain.Attempt, error) {
	rows, err := db.r.QueryContext(ctx, `SELECT id, job_id, attempt_number, worker_id, status, started_at,
		finished_at, duration_ms, error_message, error_stack
		FROM job_attempts WHERE job_id = ? ORDER BY attempt_number`, jobID)
	if err != nil {
		return nil, err
	}
	return scanAttempts(rows)
}

func (db *DB) CountByStatus(ctx context.Context, queueID string) (map[domain.Status]int, error) {
	q := `SELECT status, COUNT(*) FROM jobs`
	var args []any
	if queueID != "" {
		q += ` WHERE queue_id = ?`
		args = append(args, queueID)
	}
	q += ` GROUP BY status`
	rows, err := db.r.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[domain.Status]int, len(domain.AllStatuses))
	for _, s := range domain.AllStatuses {
		out[s] = 0
	}
	for rows.Next() {
		var (
			s domain.Status
			n int
		)
		if err := rows.Scan(&s, &n); err != nil {
			return nil, err
		}
		out[s] = n
	}
	return out, rows.Err()
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func likeEscape(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(s)
}

func isConstraint(err error, kind string) bool {
	return err != nil && strings.Contains(err.Error(), "constraint failed") &&
		strings.Contains(strings.ToUpper(err.Error()), kind)
}

// admit enforces admission control inside the write transaction, so the
// depth check and the insert are atomic (no overshoot under concurrency).
func (db *DB) admit(ctx context.Context, tx *sql.Tx, queueID string) error {
	var maxDepth int
	err := tx.QueryRowContext(ctx, `SELECT max_depth FROM queues WHERE id = ?`, queueID).Scan(&maxDepth)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Invalid("queue", "queue %s does not exist", queueID)
	}
	if err != nil {
		return err
	}
	if maxDepth > 0 {
		var n int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM jobs
			WHERE queue_id = ? AND status IN ('QUEUED', 'SCHEDULED', 'RETRYING')`, queueID).Scan(&n); err != nil {
			return err
		}
		if n >= maxDepth {
			return fmt.Errorf("%w: queue has %d pending jobs (max_depth %d)", domain.ErrBackpressure, n, maxDepth)
		}
	}
	if db.maxPending > 0 {
		var n int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM jobs
			WHERE status IN ('QUEUED', 'SCHEDULED', 'RETRYING')`).Scan(&n); err != nil {
			return err
		}
		if n >= db.maxPending {
			return fmt.Errorf("%w: system has %d pending jobs (limit %d)", domain.ErrBackpressure, n, db.maxPending)
		}
	}
	return nil
}

func (db *DB) LastAttempts(ctx context.Context, jobIDs []string) (map[string]domain.Attempt, error) {
	out := map[string]domain.Attempt{}
	for start := 0; start < len(jobIDs); start += 500 {
		chunk := jobIDs[start:min(start+500, len(jobIDs))]
		args := make([]any, len(chunk))
		for i, id := range chunk {
			args[i] = id
		}
		rows, err := db.r.QueryContext(ctx, `SELECT a.id, a.job_id, a.attempt_number, a.worker_id, a.status, a.started_at,
				a.finished_at, a.duration_ms, a.error_message, a.error_stack
			FROM job_attempts a
			JOIN (SELECT job_id, MAX(attempt_number) AS n FROM job_attempts
			      WHERE job_id IN (`+placeholders(len(chunk))+`) GROUP BY job_id) m
			  ON m.job_id = a.job_id AND m.n = a.attempt_number`, args...)
		if err != nil {
			return nil, err
		}
		list, err := scanAttempts(rows)
		if err != nil {
			return nil, err
		}
		for _, a := range list {
			out[a.JobID] = a
		}
	}
	return out, nil
}

func scanAttempts(rows *sql.Rows) ([]domain.Attempt, error) {
	defer rows.Close()
	out := []domain.Attempt{}
	for rows.Next() {
		var (
			a        domain.Attempt
			started  int64
			finished sql.NullInt64
			dur      sql.NullInt64
		)
		if err := rows.Scan(&a.ID, &a.JobID, &a.Number, &a.WorkerID, &a.Status, &started,
			&finished, &dur, &a.ErrorMessage, &a.ErrorStack); err != nil {
			return nil, err
		}
		a.StartedAt = fromMs(started)
		a.FinishedAt = fromNullMs(finished)
		if dur.Valid {
			d := dur.Int64
			a.DurationMs = &d
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (db *DB) RetryJob(ctx context.Context, id string, ev domain.Event) (*domain.Job, error) {
	var out *domain.Job
	err := db.tx(ctx, func(tx *sql.Tx) error {
		cur, err := getJob(ctx, tx, id)
		if err != nil {
			return err
		}
		if cur.Status != domain.StatusFailed && cur.Status != domain.StatusDeadLetter {
			return &domain.ConflictError{Resource: "job", ID: id, Current: string(cur.Status),
				Reason: "only FAILED or DEAD_LETTER jobs can be retried"}
		}
		now := ms(db.now())
		res, err := tx.ExecContext(ctx, `UPDATE jobs SET status = 'QUEUED', max_attempts = attempts + attempt_budget,
				run_at = ?, enqueued_at = ?, completed_at = NULL, updated_at = ?, cancel_requested = 0
			WHERE id = ? AND status = ?`, now, now, now, id, cur.Status)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return &domain.ConflictError{Resource: "job", ID: id, Current: string(cur.Status), Reason: "changed concurrently"}
		}
		out, err = getJob(ctx, tx, id)
		if err != nil {
			return err
		}
		ev.JobID, ev.QueueID = id, cur.QueueID
		if ev.Type == "" {
			ev.Type = "job.retried"
		}
		if ev.Message == "" {
			ev.Message = fmt.Sprintf("Job %s manually retried from %s; %d more attempt(s) granted",
				id, cur.Status, out.MaxAttempts-out.Attempts)
		}
		_, err = insertEvent(ctx, tx, ev, db.now())
		return err
	})
	return out, err
}

func (db *DB) DeleteJob(ctx context.Context, id string, ev domain.Event) error {
	return db.tx(ctx, func(tx *sql.Tx) error {
		cur, err := getJob(ctx, tx, id)
		if err != nil {
			return err
		}
		if !cur.Status.Terminal() {
			return &domain.ConflictError{Resource: "job", ID: id, Current: string(cur.Status),
				Reason: "only finished jobs can be deleted; cancel it first"}
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM jobs WHERE id = ? AND status = ?`, id, cur.Status); err != nil {
			return err
		}
		// The job's own timeline is deleted with it, so the deletion is
		// recorded as a system event that keeps the ID in its metadata.
		ev.QueueID = cur.QueueID
		ev.Metadata = mustMeta(map[string]any{"job_id": id, "name": cur.Name, "status": cur.Status})
		if ev.Type == "" {
			ev.Type = "job.deleted"
		}
		if ev.Message == "" {
			ev.Message = fmt.Sprintf("Job %s (%s, %s) deleted", id, cur.Name, cur.Status)
		}
		_, err = insertEvent(ctx, tx, ev, db.now())
		return err
	})
}

func (db *DB) ListWorkerAttempts(ctx context.Context, workerID string, limit int) ([]store.WorkerAttempt, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := db.r.QueryContext(ctx, `SELECT a.id, a.job_id, a.attempt_number, a.worker_id, a.status, a.started_at,
			a.finished_at, a.duration_ms, a.error_message, '', j.name, j.job_type, q.name
		FROM job_attempts a JOIN jobs j ON j.id = a.job_id JOIN queues q ON q.id = j.queue_id
		WHERE a.worker_id = ? ORDER BY a.started_at DESC, a.id DESC LIMIT ?`, workerID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []store.WorkerAttempt{}
	for rows.Next() {
		var (
			w        store.WorkerAttempt
			started  int64
			finished sql.NullInt64
			dur      sql.NullInt64
		)
		if err := rows.Scan(&w.ID, &w.JobID, &w.Number, &w.WorkerID, &w.Status, &started, &finished, &dur,
			&w.ErrorMessage, &w.ErrorStack, &w.JobName, &w.JobType, &w.Queue); err != nil {
			return nil, err
		}
		w.StartedAt = fromMs(started)
		w.FinishedAt = fromNullMs(finished)
		if dur.Valid {
			d := dur.Int64
			w.DurationMs = &d
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

func mustMeta(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}
