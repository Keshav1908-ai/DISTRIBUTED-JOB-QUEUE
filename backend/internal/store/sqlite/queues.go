package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"queueflow/internal/domain"
	"queueflow/internal/store"
)

const queueColumns = `id, name, description, status, priority_policy, max_concurrency, rate_limit_per_sec,
	max_depth, created_at, updated_at`

func scanQueue(s scanner) (*domain.Queue, error) {
	var (
		q                domain.Queue
		created, updated int64
	)
	if err := s.Scan(&q.ID, &q.Name, &q.Description, &q.Status, &q.PriorityPolicy, &q.MaxConcurrency,
		&q.RateLimitPerSec, &q.MaxDepth, &created, &updated); err != nil {
		return nil, err
	}
	q.CreatedAt = fromMs(created)
	q.UpdatedAt = fromMs(updated)
	return &q, nil
}

type rowQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func getQueue(ctx context.Context, rq rowQuerier, idOrName string) (*domain.Queue, error) {
	q, err := scanQueue(rq.QueryRowContext(ctx,
		`SELECT `+queueColumns+` FROM queues WHERE id = ? OR name = ? LIMIT 1`, idOrName, idOrName))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	return q, err
}

func (db *DB) GetQueue(ctx context.Context, idOrName string) (*domain.Queue, error) {
	return getQueue(ctx, db.r, idOrName)
}

func (db *DB) CreateQueue(ctx context.Context, q *domain.Queue, ev domain.Event) (*domain.Queue, error) {
	var out *domain.Queue
	err := db.tx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO queues (`+queueColumns+`) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			q.ID, q.Name, q.Description, q.Status, q.PriorityPolicy, q.MaxConcurrency, q.RateLimitPerSec,
			q.MaxDepth, ms(q.CreatedAt), ms(q.UpdatedAt))
		if err != nil {
			if isConstraint(err, "UNIQUE") {
				return &domain.ConflictError{Resource: "queue", ID: q.Name, Current: "existing",
					Reason: "a queue with this name already exists"}
			}
			return err
		}
		ev.QueueID = q.ID
		if _, err := insertEvent(ctx, tx, ev, db.now()); err != nil {
			return err
		}
		out, err = getQueue(ctx, tx, q.ID)
		return err
	})
	return out, err
}

func (db *DB) ListQueues(ctx context.Context) ([]domain.Queue, error) {
	rows, err := db.r.QueryContext(ctx, `SELECT `+queueColumns+` FROM queues ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []domain.Queue{}
	for rows.Next() {
		q, err := scanQueue(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *q)
	}
	return out, rows.Err()
}

func (db *DB) UpdateQueue(ctx context.Context, id string, p store.QueuePatch, ev domain.Event) (*domain.Queue, error) {
	var (
		sets []string
		args []any
	)
	add := func(col string, v any) { sets = append(sets, col+" = ?"); args = append(args, v) }
	if p.Description != nil {
		add("description", *p.Description)
	}
	if p.Status != nil {
		add("status", *p.Status)
	}
	if p.PriorityPolicy != nil {
		add("priority_policy", *p.PriorityPolicy)
	}
	if p.MaxConcurrency != nil {
		add("max_concurrency", *p.MaxConcurrency)
	}
	if p.RateLimitPerSec != nil {
		add("rate_limit_per_sec", *p.RateLimitPerSec)
	}
	if p.MaxDepth != nil {
		add("max_depth", *p.MaxDepth)
	}

	var out *domain.Queue
	err := db.tx(ctx, func(tx *sql.Tx) error {
		cur, err := getQueue(ctx, tx, id)
		if err != nil {
			return err
		}
		if len(sets) == 0 {
			out = cur
			return nil
		}
		add("updated_at", ms(db.now()))
		if _, err := tx.ExecContext(ctx, `UPDATE queues SET `+strings.Join(sets, ", ")+` WHERE id = ?`,
			append(args, cur.ID)...); err != nil {
			return err
		}
		ev.QueueID = cur.ID
		if _, err := insertEvent(ctx, tx, ev, db.now()); err != nil {
			return err
		}
		out, err = getQueue(ctx, tx, cur.ID)
		return err
	})
	return out, err
}

func (db *DB) DeleteQueue(ctx context.Context, id string, force bool, ev domain.Event) error {
	return db.tx(ctx, func(tx *sql.Tx) error {
		q, err := getQueue(ctx, tx, id)
		if err != nil {
			return err
		}
		if q.ID == domain.DefaultQueueID {
			return fmt.Errorf("%w: the default queue cannot be deleted", domain.ErrProtected)
		}
		var processing, pending int
		if err := tx.QueryRowContext(ctx, `SELECT
				COALESCE(SUM(status = 'PROCESSING'), 0),
				COALESCE(SUM(status IN ('QUEUED', 'SCHEDULED', 'RETRYING', 'CREATED')), 0)
			FROM jobs WHERE queue_id = ?`, q.ID).Scan(&processing, &pending); err != nil {
			return err
		}
		// Running jobs are never discarded: an operator must cancel them and
		// let the workers acknowledge first.
		if processing > 0 {
			return fmt.Errorf("%w: %d job(s) are PROCESSING; cancel them and retry", domain.ErrQueueNotEmpty, processing)
		}
		if pending > 0 && !force {
			return fmt.Errorf("%w: %d pending job(s); pass force=true to cancel them and delete", domain.ErrQueueNotEmpty, pending)
		}
		// The queue's jobs (and their history) are removed with it via
		// ON DELETE CASCADE; the event below records the deletion durably.
		if _, err := tx.ExecContext(ctx, `DELETE FROM queues WHERE id = ?`, q.ID); err != nil {
			return err
		}
		ev.QueueID = q.ID
		_, err = insertEvent(ctx, tx, ev, db.now())
		return err
	})
}

func (db *DB) QueueStats(ctx context.Context) (map[string]*domain.QueueStats, error) {
	rows, err := db.r.QueryContext(ctx, `SELECT queue_id, status, COUNT(*) FROM jobs GROUP BY queue_id, status`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]*domain.QueueStats{}
	for rows.Next() {
		var (
			qid string
			s   domain.Status
			n   int
		)
		if err := rows.Scan(&qid, &s, &n); err != nil {
			return nil, err
		}
		st := out[qid]
		if st == nil {
			st = &domain.QueueStats{}
			out[qid] = st
		}
		st.Total += n
		switch s {
		case domain.StatusQueued, domain.StatusCreated:
			st.Queued += n
			st.Pending += n
		case domain.StatusScheduled:
			st.Scheduled += n
			st.Pending += n
		case domain.StatusRetrying:
			st.Retrying += n
			st.Pending += n
		case domain.StatusProcessing:
			st.Processing += n
		case domain.StatusCompleted:
			st.Completed += n
		case domain.StatusFailed, domain.StatusDeadLetter:
			st.Failed += n
		case domain.StatusCancelled:
			st.Cancelled += n
		}
	}
	return out, rows.Err()
}
