// Package queues manages queue definitions: creation, configuration,
// pause/resume and safe deletion.
package queues

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/store"
)

var nameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_.\-]{0,62}$`)

// Observer is told about every committed queue change so the dispatcher can
// apply pause/limits immediately (it also re-syncs periodically).
type Observer func(q *domain.Queue, deleted bool)

type Service struct {
	repo     store.Store
	log      *slog.Logger
	now      func() time.Time
	observer Observer
}

func NewService(repo store.Store, log *slog.Logger) *Service {
	return &Service{repo: repo, log: log, now: time.Now}
}

// SetObserver registers the dispatcher hook.
func (s *Service) SetObserver(o Observer) { s.observer = o }

func (s *Service) notify(q *domain.Queue, deleted bool) {
	if s.observer != nil && q != nil {
		s.observer(q, deleted)
	}
}

type CreateRequest struct {
	Name            string   `json:"name"`
	Description     string   `json:"description"`
	PriorityPolicy  string   `json:"priority_policy"`
	MaxConcurrency  *int     `json:"max_concurrency"`
	RateLimitPerSec *float64 `json:"rate_limit_per_sec"`
	MaxDepth        *int     `json:"max_depth"`
}

type UpdateRequest struct {
	Description     *string  `json:"description"`
	PriorityPolicy  *string  `json:"priority_policy"`
	MaxConcurrency  *int     `json:"max_concurrency"`
	RateLimitPerSec *float64 `json:"rate_limit_per_sec"`
	MaxDepth        *int     `json:"max_depth"`
}

func (s *Service) Create(ctx context.Context, req CreateRequest) (*domain.Queue, error) {
	name := strings.ToLower(strings.TrimSpace(req.Name))
	if !nameRe.MatchString(name) {
		return nil, domain.Invalid("name", "must match %s", nameRe.String())
	}
	if len(req.Description) > 500 {
		return nil, domain.Invalid("description", "must be at most 500 characters")
	}
	policy, err := domain.ParsePriorityPolicy(req.PriorityPolicy)
	if err != nil {
		return nil, domain.Invalid("priority_policy", "%v", err)
	}
	now := s.now().UTC()
	q := &domain.Queue{
		ID: domain.NewID("q"), Name: name, Description: strings.TrimSpace(req.Description),
		Status: domain.QueueActive, PriorityPolicy: policy, CreatedAt: now, UpdatedAt: now,
	}
	if err := applyLimits(&q.MaxConcurrency, &q.RateLimitPerSec, &q.MaxDepth,
		req.MaxConcurrency, req.RateLimitPerSec, req.MaxDepth); err != nil {
		return nil, err
	}
	out, err := s.repo.CreateQueue(ctx, q, domain.Event{
		Component: "queue", Type: "queue.created", Message: fmt.Sprintf("Queue %q created", name),
	})
	if err == nil {
		s.log.Info("queue created", "queue_id", out.ID, "queue", out.Name)
		s.notify(out, false)
	}
	return out, err
}

func applyLimits(conc *int, rate *float64, depth *int, c *int, r *float64, d *int) error {
	if c != nil {
		if *c < 0 || *c > 10000 {
			return domain.Invalid("max_concurrency", "must be between 0 (unlimited) and 10000")
		}
		*conc = *c
	}
	if r != nil {
		if *r < 0 || *r > 100000 {
			return domain.Invalid("rate_limit_per_sec", "must be between 0 (unlimited) and 100000")
		}
		*rate = *r
	}
	if d != nil {
		if *d < 0 || *d > 10_000_000 {
			return domain.Invalid("max_depth", "must be between 0 (unlimited) and 10000000")
		}
		*depth = *d
	}
	return nil
}

func (s *Service) Get(ctx context.Context, idOrName string) (*domain.Queue, error) {
	q, err := s.repo.GetQueue(ctx, idOrName)
	if err != nil {
		return nil, err
	}
	stats, err := s.repo.QueueStats(ctx)
	if err != nil {
		return nil, err
	}
	q.Stats = statsOrZero(stats[q.ID])
	return q, nil
}

func (s *Service) List(ctx context.Context) ([]domain.Queue, error) {
	qs, err := s.repo.ListQueues(ctx)
	if err != nil {
		return nil, err
	}
	stats, err := s.repo.QueueStats(ctx)
	if err != nil {
		return nil, err
	}
	for i := range qs {
		qs[i].Stats = statsOrZero(stats[qs[i].ID])
	}
	return qs, nil
}

func statsOrZero(s *domain.QueueStats) *domain.QueueStats {
	if s == nil {
		return &domain.QueueStats{}
	}
	return s
}

func (s *Service) Update(ctx context.Context, id string, req UpdateRequest) (*domain.Queue, error) {
	var p store.QueuePatch
	if req.Description != nil {
		d := strings.TrimSpace(*req.Description)
		if len(d) > 500 {
			return nil, domain.Invalid("description", "must be at most 500 characters")
		}
		p.Description = &d
	}
	if req.PriorityPolicy != nil {
		pol, err := domain.ParsePriorityPolicy(*req.PriorityPolicy)
		if err != nil {
			return nil, domain.Invalid("priority_policy", "%v", err)
		}
		p.PriorityPolicy = &pol
	}
	var (
		conc, depth int
		rate        float64
	)
	if err := applyLimits(&conc, &rate, &depth, req.MaxConcurrency, req.RateLimitPerSec, req.MaxDepth); err != nil {
		return nil, err
	}
	if req.MaxConcurrency != nil {
		p.MaxConcurrency = &conc
	}
	if req.RateLimitPerSec != nil {
		p.RateLimitPerSec = &rate
	}
	if req.MaxDepth != nil {
		p.MaxDepth = &depth
	}
	q, err := s.repo.UpdateQueue(ctx, id, p, domain.Event{
		Component: "queue", Type: "queue.updated", Message: fmt.Sprintf("Queue %s configuration updated", id),
	})
	if err != nil {
		return nil, err
	}
	out, err := s.Get(ctx, q.ID)
	if err == nil {
		s.notify(out, false)
	}
	return out, err
}

// SetPaused pauses or resumes dispatch. Submissions are still accepted while
// paused; jobs simply wait.
func (s *Service) SetPaused(ctx context.Context, id string, paused bool) (*domain.Queue, error) {
	st, verb, sev := domain.QueueActive, "resumed", domain.SeverityInfo
	if paused {
		st, verb, sev = domain.QueuePaused, "paused", domain.SeverityWarn
	}
	q, err := s.repo.GetQueue(ctx, id)
	if err != nil {
		return nil, err
	}
	if _, err := s.repo.UpdateQueue(ctx, q.ID, store.QueuePatch{Status: &st}, domain.Event{
		Severity: sev, Component: "queue", Type: "queue." + verb, Message: fmt.Sprintf("Queue %q %s", q.Name, verb),
	}); err != nil {
		return nil, err
	}
	s.log.Info("queue "+verb, "queue_id", q.ID, "queue", q.Name)
	out, err := s.Get(ctx, q.ID)
	if err == nil {
		s.notify(out, false)
	}
	return out, err
}

func (s *Service) Delete(ctx context.Context, id string, force bool) error {
	q, err := s.repo.GetQueue(ctx, id)
	if err != nil {
		return err
	}
	err = s.repo.DeleteQueue(ctx, q.ID, force, domain.Event{
		Severity: domain.SeverityWarn, Component: "queue", Type: "queue.deleted",
		Message: fmt.Sprintf("Queue %q deleted (force=%t)", q.Name, force),
	})
	if err == nil {
		s.log.Warn("queue deleted", "queue_id", q.ID, "queue", q.Name, "force", force)
		s.notify(q, true)
	}
	return err
}
