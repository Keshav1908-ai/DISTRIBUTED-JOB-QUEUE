package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"queueflow/internal/domain"
)

const workerColumns = `id, hostname, pid, mode, status, concurrency, active_jobs, jobs_completed, jobs_failed,
	last_heartbeat, started_at, stopped_at, cpu_percent, mem_bytes, goroutines`

func scanWorker(s scanner) (*domain.Worker, error) {
	var (
		w           domain.Worker
		hb, started int64
		stopped     sql.NullInt64
	)
	if err := s.Scan(&w.ID, &w.Hostname, &w.PID, &w.Mode, &w.Status, &w.Concurrency, &w.ActiveJobs,
		&w.JobsCompleted, &w.JobsFailed, &hb, &started, &stopped, &w.CPUPercent, &w.MemBytes, &w.Goroutines); err != nil {
		return nil, err
	}
	w.LastHeartbeat, w.StartedAt, w.StoppedAt = fromMs(hb), fromMs(started), fromNullMs(stopped)
	return &w, nil
}

func (db *DB) RegisterWorker(ctx context.Context, w *domain.Worker) error {
	return db.tx(ctx, func(tx *sql.Tx) error {
		now := db.now()
		if _, err := tx.ExecContext(ctx, `INSERT INTO workers (`+workerColumns+`)
			VALUES (?, ?, ?, ?, 'ONLINE', ?, 0, 0, 0, ?, ?, NULL, 0, 0, 0)
			ON CONFLICT (id) DO UPDATE SET hostname = excluded.hostname, pid = excluded.pid, mode = excluded.mode,
				status = 'ONLINE', concurrency = excluded.concurrency, active_jobs = 0,
				last_heartbeat = excluded.last_heartbeat, started_at = excluded.started_at, stopped_at = NULL`,
			w.ID, w.Hostname, w.PID, w.Mode, w.Concurrency, ms(now), ms(now)); err != nil {
			return err
		}
		_, err := insertEvent(ctx, tx, domain.Event{Component: "worker", Type: "worker.registered", WorkerID: w.ID,
			Message: fmt.Sprintf("Worker %s registered (%s, pid %d, concurrency %d, %s)", w.ID, w.Hostname, w.PID, w.Concurrency, w.Mode),
		}, now)
		return err
	})
}

func (db *DB) Heartbeat(ctx context.Context, id string, hb domain.HeartbeatInfo) error {
	return db.tx(ctx, func(tx *sql.Tx) error {
		var prev domain.WorkerStatus
		if err := tx.QueryRowContext(ctx, `SELECT status FROM workers WHERE id = ?`, id).Scan(&prev); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return domain.ErrNotFound
			}
			return err
		}
		now := db.now()
		if _, err := tx.ExecContext(ctx, `UPDATE workers SET last_heartbeat = ?, status = ?, active_jobs = ?, stopped_at = NULL,
				cpu_percent = ?, mem_bytes = ?, goroutines = ?
			WHERE id = ?`, ms(now), hb.Status, hb.ActiveJobs, hb.CPUPercent, hb.MemBytes, hb.Goroutines, id); err != nil {
			return err
		}
		if prev == domain.WorkerDegraded || prev == domain.WorkerOffline {
			_, err := insertEvent(ctx, tx, domain.Event{Component: "monitor", Type: "worker.recovered", WorkerID: id,
				Message: fmt.Sprintf("Worker %s heartbeat resumed (was %s)", id, prev)}, now)
			return err
		}
		return nil
	})
}

func (db *DB) DeregisterWorker(ctx context.Context, id, reason string) error {
	return db.tx(ctx, func(tx *sql.Tx) error {
		now := db.now()
		res, err := tx.ExecContext(ctx, `UPDATE workers SET status = 'OFFLINE', active_jobs = 0, stopped_at = ?
			WHERE id = ? AND status <> 'OFFLINE'`, ms(now), id)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return nil
		}
		_, err = insertEvent(ctx, tx, domain.Event{Component: "worker", Type: "worker.deregistered", WorkerID: id,
			Message: fmt.Sprintf("Worker %s deregistered: %s", id, reason)}, now)
		return err
	})
}

func (db *DB) GetWorker(ctx context.Context, id string) (*domain.Worker, error) {
	w, err := scanWorker(db.r.QueryRowContext(ctx, `SELECT `+workerColumns+` FROM workers WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	return w, err
}

func (db *DB) ListWorkers(ctx context.Context, includeOffline bool) ([]domain.Worker, error) {
	q := `SELECT ` + workerColumns + ` FROM workers`
	if !includeOffline {
		q += ` WHERE status <> 'OFFLINE'`
	}
	q += ` ORDER BY status = 'OFFLINE', started_at DESC, id`
	rows, err := db.r.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []domain.Worker{}
	for rows.Next() {
		w, err := scanWorker(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *w)
	}
	return out, rows.Err()
}

func (db *DB) MarkStaleWorkers(ctx context.Context, now time.Time, degradedAfter, offlineAfter time.Duration) ([]domain.Worker, error) {
	var changed []domain.Worker
	err := db.tx(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `SELECT `+workerColumns+` FROM workers
			WHERE status <> 'OFFLINE' AND last_heartbeat < ?`, ms(now.Add(-degradedAfter)))
		if err != nil {
			return err
		}
		var stale []domain.Worker
		for rows.Next() {
			w, err := scanWorker(rows)
			if err != nil {
				rows.Close()
				return err
			}
			stale = append(stale, *w)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, w := range stale {
			silent := now.Sub(w.LastHeartbeat).Round(100 * time.Millisecond)
			next, sev, typ := domain.WorkerDegraded, domain.SeverityWarn, "worker.degraded"
			msg := fmt.Sprintf("Worker %s missed heartbeats for %s", w.ID, silent)
			if now.Sub(w.LastHeartbeat) >= offlineAfter {
				next, sev, typ = domain.WorkerOffline, domain.SeverityError, "worker.offline"
				msg = fmt.Sprintf("Worker %s declared OFFLINE after %s without a heartbeat; its jobs will be recovered", w.ID, silent)
			} else if w.Status == domain.WorkerDegraded {
				continue
			}
			if _, err := tx.ExecContext(ctx, `UPDATE workers SET status = ?, stopped_at = CASE WHEN ? = 'OFFLINE' THEN ? ELSE stopped_at END
				WHERE id = ?`, next, next, ms(now), w.ID); err != nil {
				return err
			}
			if _, err := insertEvent(ctx, tx, domain.Event{Severity: sev, Component: "monitor", Type: typ,
				WorkerID: w.ID, Message: msg}, now); err != nil {
				return err
			}
			w.Status = next
			changed = append(changed, w)
		}
		return nil
	})
	return changed, err
}

func (db *DB) MarkModeOffline(ctx context.Context, mode, reason string) (int, error) {
	n := 0
	err := db.tx(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `SELECT id FROM workers WHERE mode = ? AND status <> 'OFFLINE'`, mode)
		if err != nil {
			return err
		}
		var ids []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, id)
		}
		rows.Close()
		now := db.now()
		for _, id := range ids {
			if _, err := tx.ExecContext(ctx, `UPDATE workers SET status = 'OFFLINE', active_jobs = 0, stopped_at = ? WHERE id = ?`,
				ms(now), id); err != nil {
				return err
			}
			if _, err := insertEvent(ctx, tx, domain.Event{Severity: domain.SeverityWarn, Component: "recovery",
				Type: "worker.offline", WorkerID: id, Message: fmt.Sprintf("Worker %s marked OFFLINE: %s", id, reason)}, now); err != nil {
				return err
			}
		}
		n = len(ids)
		return rows.Err()
	})
	return n, err
}
