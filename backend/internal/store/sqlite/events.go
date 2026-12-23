package sqlite

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/store"
)

type execer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func insertEvent(ctx context.Context, x execer, ev domain.Event, now time.Time) (domain.Event, error) {
	if ev.Time.IsZero() {
		ev.Time = now
	}
	if ev.Severity == "" {
		ev.Severity = domain.SeverityInfo
	}
	var meta any
	if len(ev.Metadata) > 0 {
		meta = string(ev.Metadata)
	}
	res, err := x.ExecContext(ctx, `INSERT INTO events
		(created_at, severity, component, type, message, job_id, worker_id, queue_id, metadata)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		ms(ev.Time), ev.Severity, ev.Component, ev.Type, ev.Message,
		nullStr(ev.JobID), nullStr(ev.WorkerID), nullStr(ev.QueueID), meta)
	if err != nil {
		return ev, err
	}
	ev.ID, _ = res.LastInsertId()
	return ev, nil
}

func (db *DB) AppendEvent(ctx context.Context, ev domain.Event) (domain.Event, error) {
	return insertEvent(ctx, db.w, ev, db.now())
}

func (db *DB) ListEvents(ctx context.Context, f store.EventFilter) ([]domain.Event, error) {
	var (
		conds []string
		args  []any
	)
	eq := func(col, v string) {
		if v != "" {
			conds = append(conds, col+" = ?")
			args = append(args, v)
		}
	}
	eq("job_id", f.JobID)
	eq("worker_id", f.WorkerID)
	eq("queue_id", f.QueueID)
	eq("component", f.Component)
	if len(f.Severities) > 0 {
		conds = append(conds, "severity IN ("+placeholders(len(f.Severities))+")")
		for _, s := range f.Severities {
			args = append(args, s)
		}
	}
	if f.TypePrefix != "" {
		conds = append(conds, `type LIKE ? ESCAPE '\'`)
		args = append(args, likeEscape(f.TypePrefix)+"%")
	}
	if s := strings.TrimSpace(f.Search); s != "" {
		conds = append(conds, `(message LIKE ? ESCAPE '\' OR job_id LIKE ? ESCAPE '\' OR type LIKE ? ESCAPE '\')`)
		esc := "%" + likeEscape(s) + "%"
		args = append(args, esc, esc, esc)
	}
	if f.Since != nil {
		conds = append(conds, "created_at >= ?")
		args = append(args, ms(*f.Since))
	}
	if f.Until != nil {
		conds = append(conds, "created_at < ?")
		args = append(args, ms(*f.Until))
	}
	if f.AfterID > 0 {
		conds = append(conds, "id > ?")
		args = append(args, f.AfterID)
	}
	if f.BeforeID > 0 {
		conds = append(conds, "id < ?")
		args = append(args, f.BeforeID)
	}
	q := `SELECT id, created_at, severity, component, type, message, job_id, worker_id, queue_id, metadata FROM events`
	if len(conds) > 0 {
		q += " WHERE " + strings.Join(conds, " AND ")
	}
	if f.Ascending {
		q += " ORDER BY id ASC"
	} else {
		q += " ORDER BY id DESC"
	}
	limit := f.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	q += " LIMIT ?"
	args = append(args, limit)

	rows, err := db.r.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []domain.Event{}
	for rows.Next() {
		var (
			ev                     domain.Event
			at                     int64
			job, worker, queue, md sql.NullString
		)
		if err := rows.Scan(&ev.ID, &at, &ev.Severity, &ev.Component, &ev.Type, &ev.Message,
			&job, &worker, &queue, &md); err != nil {
			return nil, err
		}
		ev.Time = fromMs(at)
		ev.JobID, ev.WorkerID, ev.QueueID = job.String, worker.String, queue.String
		if md.Valid {
			ev.Metadata = []byte(md.String)
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}
