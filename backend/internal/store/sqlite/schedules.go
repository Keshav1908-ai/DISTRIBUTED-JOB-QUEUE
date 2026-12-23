package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/store"
)

const scheduleColumns = `s.id, s.name, s.queue_id, q.name, s.job_type, s.payload, s.priority, s.max_attempts,
	s.timeout_seconds, s.cron_expression, s.timezone, s.enabled, s.next_run_at, s.last_run_at, s.last_job_id,
	s.last_error, s.fire_count, s.created_at, s.updated_at`

const scheduleFrom = ` FROM schedules s JOIN queues q ON q.id = s.queue_id `

func scanSchedule(sc scanner) (*domain.Schedule, error) {
	var (
		s                domain.Schedule
		payload          string
		enabled          int
		next, last       sql.NullInt64
		lastJob          sql.NullString
		created, updated int64
	)
	if err := sc.Scan(&s.ID, &s.Name, &s.QueueID, &s.QueueName, &s.JobType, &payload, &s.Priority, &s.MaxAttempts,
		&s.TimeoutSeconds, &s.CronExpression, &s.Timezone, &enabled, &next, &last, &lastJob,
		&s.LastError, &s.FireCount, &created, &updated); err != nil {
		return nil, err
	}
	s.Payload = []byte(payload)
	s.Enabled = enabled != 0
	s.NextRunAt, s.LastRunAt = fromNullMs(next), fromNullMs(last)
	s.LastJobID = lastJob.String
	s.CreatedAt, s.UpdatedAt = fromMs(created), fromMs(updated)
	return &s, nil
}

func getSchedule(ctx context.Context, rq rowQuerier, idOrName string) (*domain.Schedule, error) {
	s, err := scanSchedule(rq.QueryRowContext(ctx, `SELECT `+scheduleColumns+scheduleFrom+
		`WHERE s.id = ? OR s.name = ? LIMIT 1`, idOrName, idOrName))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	return s, err
}

func (db *DB) GetSchedule(ctx context.Context, idOrName string) (*domain.Schedule, error) {
	return getSchedule(ctx, db.r, idOrName)
}

func (db *DB) CreateSchedule(ctx context.Context, s *domain.Schedule, ev domain.Event) (*domain.Schedule, error) {
	var out *domain.Schedule
	err := db.tx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO schedules (id, name, queue_id, job_type, payload, priority,
				max_attempts, timeout_seconds, cron_expression, timezone, enabled, next_run_at, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			s.ID, s.Name, s.QueueID, s.JobType, string(s.Payload), int(s.Priority), s.MaxAttempts, s.TimeoutSeconds,
			s.CronExpression, s.Timezone, boolInt(s.Enabled), msPtr(s.NextRunAt), ms(s.CreatedAt), ms(s.UpdatedAt))
		if err != nil {
			switch {
			case isConstraint(err, "UNIQUE"):
				return &domain.ConflictError{Resource: "schedule", ID: s.Name, Current: "existing",
					Reason: "a schedule with this name already exists"}
			case isConstraint(err, "FOREIGN KEY"):
				return domain.Invalid("queue", "queue does not exist")
			}
			return err
		}
		ev.QueueID = s.QueueID
		if _, err := insertEvent(ctx, tx, ev, db.now()); err != nil {
			return err
		}
		out, err = getSchedule(ctx, tx, s.ID)
		return err
	})
	return out, err
}

func (db *DB) ListSchedules(ctx context.Context) ([]domain.Schedule, error) {
	rows, err := db.r.QueryContext(ctx, `SELECT `+scheduleColumns+scheduleFrom+` ORDER BY s.name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []domain.Schedule{}
	for rows.Next() {
		s, err := scanSchedule(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *s)
	}
	return out, rows.Err()
}

func (db *DB) UpdateSchedule(ctx context.Context, id string, p store.SchedulePatch, ev domain.Event) (*domain.Schedule, error) {
	var (
		sets []string
		args []any
	)
	add := func(col string, v any) { sets = append(sets, col+" = ?"); args = append(args, v) }
	if p.JobType != nil {
		add("job_type", *p.JobType)
	}
	if p.QueueID != nil {
		add("queue_id", *p.QueueID)
	}
	if p.Payload != nil {
		add("payload", string(p.Payload))
	}
	if p.Priority != nil {
		add("priority", int(*p.Priority))
	}
	if p.MaxAttempts != nil {
		add("max_attempts", *p.MaxAttempts)
	}
	if p.TimeoutSeconds != nil {
		add("timeout_seconds", *p.TimeoutSeconds)
	}
	if p.CronExpression != nil {
		add("cron_expression", *p.CronExpression)
	}
	if p.Timezone != nil {
		add("timezone", *p.Timezone)
	}
	if p.Enabled != nil {
		add("enabled", boolInt(*p.Enabled))
	}
	if p.NextRunAt != nil {
		add("next_run_at", msPtr(*p.NextRunAt))
	}
	var out *domain.Schedule
	err := db.tx(ctx, func(tx *sql.Tx) error {
		cur, err := getSchedule(ctx, tx, id)
		if err != nil {
			return err
		}
		if len(sets) > 0 {
			add("updated_at", ms(db.now()))
			if _, err := tx.ExecContext(ctx, `UPDATE schedules SET `+strings.Join(sets, ", ")+` WHERE id = ?`,
				append(args, cur.ID)...); err != nil {
				if isConstraint(err, "FOREIGN KEY") {
					return domain.Invalid("queue", "queue does not exist")
				}
				return err
			}
			ev.QueueID = cur.QueueID
			if _, err := insertEvent(ctx, tx, ev, db.now()); err != nil {
				return err
			}
		}
		out, err = getSchedule(ctx, tx, cur.ID)
		return err
	})
	return out, err
}

func (db *DB) DeleteSchedule(ctx context.Context, id string, ev domain.Event) error {
	return db.tx(ctx, func(tx *sql.Tx) error {
		cur, err := getSchedule(ctx, tx, id)
		if err != nil {
			return err
		}
		// Jobs already created by the schedule keep their history; only the
		// definition goes away.
		if _, err := tx.ExecContext(ctx, `DELETE FROM schedules WHERE id = ?`, cur.ID); err != nil {
			return err
		}
		ev.QueueID = cur.QueueID
		_, err = insertEvent(ctx, tx, ev, db.now())
		return err
	})
}

func (db *DB) DueSchedules(ctx context.Context, now time.Time, limit int) ([]domain.Schedule, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := db.r.QueryContext(ctx, `SELECT `+scheduleColumns+scheduleFrom+`
		WHERE s.enabled = 1 AND s.next_run_at IS NOT NULL AND s.next_run_at <= ?
		ORDER BY s.next_run_at LIMIT ?`, ms(now), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Schedule
	for rows.Next() {
		s, err := scanSchedule(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *s)
	}
	return out, rows.Err()
}

func (db *DB) AdvanceSchedule(ctx context.Context, f store.ScheduleFiring) (bool, error) {
	won := false
	err := db.tx(ctx, func(tx *sql.Tx) error {
		inc := 0
		if f.JobID != "" {
			inc = 1
		}
		res, err := tx.ExecContext(ctx, `UPDATE schedules SET next_run_at = ?, last_run_at = ?,
				last_job_id = COALESCE(?, last_job_id), last_error = ?, fire_count = fire_count + ?, updated_at = ?
			WHERE id = ? AND next_run_at = ?`,
			msPtr(f.Next), ms(f.FiredAt), nullStr(f.JobID), f.Error, inc, ms(db.now()), f.ScheduleID, ms(f.ExpectedNext))
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		won = n == 1
		return nil
	})
	return won, err
}
