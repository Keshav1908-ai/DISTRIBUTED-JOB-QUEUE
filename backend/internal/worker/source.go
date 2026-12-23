package worker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/queue"
	"queueflow/internal/store"
)

// Source hands a worker slot its next claimed job. The returned release
// func must be called once the job is finished.
type Source interface {
	Acquire(ctx context.Context, workerID string) (*domain.Job, func(), error)
}

func newToken() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}

// DispatchSource is used by embedded workers: the in-memory dispatcher picks
// the job (priority, aging, pause, concurrency, rate limits), then the
// database CAS decides ownership.
type DispatchSource struct {
	Backend queue.QueueBackend
	Store   store.LeaseRepository
	TTL     time.Duration
	Log     *slog.Logger
}

func (s *DispatchSource) Acquire(ctx context.Context, workerID string) (*domain.Job, func(), error) {
	for {
		ref, err := s.Backend.Pop(ctx)
		if err != nil {
			return nil, nil, err
		}
		// Claim even if ctx is cancelled right now: the job is already
		// popped, and running it to completion is part of draining.
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		job, err := s.Store.ClaimJob(cctx, ref.ID, store.Lease{WorkerID: workerID, Token: newToken(), TTL: s.TTL})
		cancel()
		if err == nil {
			return job, func() { s.Backend.Done(ref) }, nil
		}
		s.Backend.Done(ref)
		if errors.Is(err, domain.ErrConflict) || errors.Is(err, domain.ErrNotFound) {
			// Lost the race (another worker/process claimed it, or it was
			// cancelled/deleted). The CAS did its job; move on.
			s.Log.Debug("claim lost", "job_id", ref.ID, "worker_id", workerID, "reason", err)
			continue
		}
		s.Backend.Push(ref) // transient DB error: keep the job dispatchable
		return nil, nil, err
	}
}

// PollSource is used by standalone worker processes that share only the
// database: each Acquire is a single atomic pick-and-claim statement.
type PollSource struct {
	Store         store.LeaseRepository
	TTL           time.Duration
	AgingInterval time.Duration
	MinPoll       time.Duration
	MaxPoll       time.Duration
}

func (s *PollSource) Acquire(ctx context.Context, workerID string) (*domain.Job, func(), error) {
	wait := s.MinPoll
	if wait <= 0 {
		wait = 100 * time.Millisecond
	}
	maxWait := s.MaxPoll
	if maxWait <= 0 {
		maxWait = time.Second
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		job, err := s.Store.ClaimNext(cctx, store.Lease{WorkerID: workerID, Token: newToken(), TTL: s.TTL}, s.AgingInterval)
		cancel()
		if err == nil {
			return job, func() {}, nil
		}
		if !errors.Is(err, domain.ErrNotFound) {
			return nil, nil, err
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, nil, ctx.Err()
		case <-t.C:
		}
		if wait *= 2; wait > maxWait {
			wait = maxWait
		}
	}
}
