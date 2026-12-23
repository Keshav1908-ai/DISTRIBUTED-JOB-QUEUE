package sqlite

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/store"
)

func metricsWhere(f store.MetricsFilter, jobAlias string) (string, []any) {
	var (
		conds []string
		args  []any
	)
	if f.QueueID != "" {
		conds = append(conds, jobAlias+".queue_id = ?")
		args = append(args, f.QueueID)
	}
	if f.Type != "" {
		conds = append(conds, jobAlias+".job_type = ?")
		args = append(args, f.Type)
	}
	if len(conds) == 0 {
		return "", nil
	}
	return " AND " + strings.Join(conds, " AND "), args
}

func (db *DB) FinishedAttempts(ctx context.Context, from, to time.Time, f store.MetricsFilter, limit int) ([]store.AttemptRow, error) {
	where, args := metricsWhere(f, "j")
	if f.WorkerID != "" {
		where += " AND a.worker_id = ?"
		args = append(args, f.WorkerID)
	}
	rows, err := db.r.QueryContext(ctx, `SELECT a.job_id, a.attempt_number, a.worker_id, a.status, a.started_at,
			a.finished_at, COALESCE(a.duration_ms, 0), j.job_type, j.queue_id, j.priority, a.error_message
		FROM job_attempts a JOIN jobs j ON j.id = a.job_id
		WHERE a.finished_at >= ? AND a.finished_at < ?`+where+`
		ORDER BY a.finished_at LIMIT ?`, append([]any{ms(from), ms(to)}, append(args, limit)...)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.AttemptRow
	for rows.Next() {
		var (
			r                 store.AttemptRow
			started, finished int64
		)
		if err := rows.Scan(&r.JobID, &r.Attempt, &r.WorkerID, &r.Status, &started, &finished, &r.DurationMs,
			&r.Type, &r.QueueID, &r.Priority, &r.Error); err != nil {
			return nil, err
		}
		r.StartedAt, r.FinishedAt = fromMs(started), fromMs(finished)
		out = append(out, r)
	}
	return out, rows.Err()
}

func (db *DB) FirstAttemptWaits(ctx context.Context, from, to time.Time, f store.MetricsFilter, limit int) ([]store.WaitRow, error) {
	where, args := metricsWhere(f, "j")
	rows, err := db.r.QueryContext(ctx, `SELECT a.started_at, MAX(0, a.started_at - COALESCE(j.enqueued_at, j.created_at)), j.priority
		FROM job_attempts a JOIN jobs j ON j.id = a.job_id
		WHERE a.attempt_number = 1 AND a.started_at >= ? AND a.started_at < ?`+where+`
		ORDER BY a.started_at LIMIT ?`, append([]any{ms(from), ms(to)}, append(args, limit)...)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.WaitRow
	for rows.Next() {
		var (
			r  store.WaitRow
			at int64
		)
		if err := rows.Scan(&at, &r.WaitMs, &r.Priority); err != nil {
			return nil, err
		}
		r.StartedAt = fromMs(at)
		out = append(out, r)
	}
	return out, rows.Err()
}

func (db *DB) CreatedJobs(ctx context.Context, from, to time.Time, f store.MetricsFilter, limit int) ([]store.CreatedRow, error) {
	where, args := metricsWhere(f, "j")
	rows, err := db.r.QueryContext(ctx, `SELECT j.created_at, j.priority, j.job_type, j.queue_id, j.status
		FROM jobs j WHERE j.created_at >= ? AND j.created_at < ?`+where+`
		ORDER BY j.created_at LIMIT ?`, append([]any{ms(from), ms(to)}, append(args, limit)...)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.CreatedRow
	for rows.Next() {
		var (
			r  store.CreatedRow
			at int64
		)
		if err := rows.Scan(&at, &r.Priority, &r.Type, &r.QueueID, &r.Status); err != nil {
			return nil, err
		}
		r.CreatedAt = fromMs(at)
		out = append(out, r)
	}
	return out, rows.Err()
}

func (db *DB) DeadLetterFacts(ctx context.Context, limit int) ([]store.DeadLetterFact, error) {
	rows, err := db.r.QueryContext(ctx, `SELECT j.id, j.job_type, j.queue_id, j.attempts, j.max_attempts, j.last_error,
			COALESCE((SELECT a.status FROM job_attempts a WHERE a.job_id = j.id ORDER BY a.attempt_number DESC LIMIT 1), '')
		FROM jobs j WHERE j.status = 'DEAD_LETTER' ORDER BY j.updated_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.DeadLetterFact
	for rows.Next() {
		var f store.DeadLetterFact
		if err := rows.Scan(&f.JobID, &f.Type, &f.QueueID, &f.Attempts, &f.MaxAttempts, &f.LastError, &f.AttemptStatus); err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

func (db *DB) DurationHistogram(ctx context.Context, bounds []int64) ([]int64, int64, int64, error) {
	var sb strings.Builder
	sb.WriteString(`SELECT COUNT(*), COALESCE(SUM(duration_ms), 0)`)
	args := make([]any, 0, len(bounds))
	for _, b := range bounds {
		sb.WriteString(`, COALESCE(SUM(duration_ms <= ?), 0)`)
		args = append(args, b)
	}
	sb.WriteString(` FROM job_attempts WHERE status = 'SUCCEEDED'`)
	dest := make([]any, 2+len(bounds))
	var total, sum int64
	counts := make([]int64, len(bounds))
	dest[0], dest[1] = &total, &sum
	for i := range counts {
		dest[2+i] = &counts[i]
	}
	if err := db.r.QueryRowContext(ctx, sb.String(), args...).Scan(dest...); err != nil {
		return nil, 0, 0, err
	}
	return counts, sum, total, nil
}

func (db *DB) AttemptTotals(ctx context.Context) (map[domain.AttemptStatus]int64, error) {
	rows, err := db.r.QueryContext(ctx, `SELECT status, COUNT(*) FROM job_attempts GROUP BY status`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[domain.AttemptStatus]int64{}
	for rows.Next() {
		var (
			s domain.AttemptStatus
			n int64
		)
		if err := rows.Scan(&s, &n); err != nil {
			return nil, err
		}
		out[s] = n
	}
	return out, rows.Err()
}

func (db *DB) WriteSamples(ctx context.Context, ts time.Time, qs []store.MetricSample, ws []store.WorkerSample, retain time.Duration) error {
	return db.tx(ctx, func(tx *sql.Tx) error {
		for _, s := range qs {
			if _, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO metric_samples
				(ts, queue_id, pending, processing, workers_total, workers_busy, slots_total, slots_busy)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, ms(ts), s.QueueID, s.Pending, s.Processing,
				s.WorkersTotal, s.WorkersBusy, s.SlotsTotal, s.SlotsBusy); err != nil {
				return err
			}
		}
		for _, w := range ws {
			if _, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO worker_samples
				(ts, worker_id, status, active_jobs, concurrency, cpu_percent, mem_bytes) VALUES (?, ?, ?, ?, ?, ?, ?)`,
				ms(ts), w.WorkerID, w.Status, w.ActiveJobs, w.Concurrency, w.CPUPercent, w.MemBytes); err != nil {
				return err
			}
		}
		cut := ms(ts.Add(-retain))
		if _, err := tx.ExecContext(ctx, `DELETE FROM metric_samples WHERE ts < ?`, cut); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `DELETE FROM worker_samples WHERE ts < ?`, cut)
		return err
	})
}

func (db *DB) MetricSamples(ctx context.Context, queueID string, from, to time.Time) ([]store.MetricSample, error) {
	if queueID == "" {
		queueID = "*"
	}
	rows, err := db.r.QueryContext(ctx, `SELECT ts, queue_id, pending, processing, workers_total, workers_busy,
			slots_total, slots_busy FROM metric_samples WHERE queue_id = ? AND ts >= ? AND ts < ? ORDER BY ts`,
		queueID, ms(from), ms(to))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []store.MetricSample{}
	for rows.Next() {
		var (
			s  store.MetricSample
			ts int64
		)
		if err := rows.Scan(&ts, &s.QueueID, &s.Pending, &s.Processing, &s.WorkersTotal, &s.WorkersBusy,
			&s.SlotsTotal, &s.SlotsBusy); err != nil {
			return nil, err
		}
		s.Time = fromMs(ts)
		out = append(out, s)
	}
	return out, rows.Err()
}

func (db *DB) WorkerSamples(ctx context.Context, workerID string, from, to time.Time) ([]store.WorkerSample, error) {
	rows, err := db.r.QueryContext(ctx, `SELECT ts, worker_id, status, active_jobs, concurrency, cpu_percent, mem_bytes
		FROM worker_samples WHERE worker_id = ? AND ts >= ? AND ts < ? ORDER BY ts`, workerID, ms(from), ms(to))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []store.WorkerSample{}
	for rows.Next() {
		var (
			s  store.WorkerSample
			ts int64
		)
		if err := rows.Scan(&ts, &s.WorkerID, &s.Status, &s.ActiveJobs, &s.Concurrency, &s.CPUPercent, &s.MemBytes); err != nil {
			return nil, err
		}
		s.Time = fromMs(ts)
		out = append(out, s)
	}
	return out, rows.Err()
}
