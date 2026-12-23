package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/jobs"
	"queueflow/internal/store"
)

// Scheduler fires recurring work. The engine calls Tick periodically; a
// distributed implementation would add leader election around it.
type Scheduler interface {
	Tick(ctx context.Context, now time.Time) (fired int, err error)
}

// Submitter creates the job for one firing (jobs.Service implements it).
type Submitter interface {
	SubmitScheduled(ctx context.Context, s *domain.Schedule, fireAt time.Time) (*domain.Job, error)
}

type Repo interface {
	store.ScheduleRepository
	store.EventRepository
	GetQueue(ctx context.Context, idOrName string) (*domain.Queue, error)
}

// CronScheduler fires due schedules.
//
// Missed windows (server down) fire once on catch-up, then the schedule
// continues from the present: a schedule never produces a burst of stale
// jobs after downtime. Each firing is idempotent (its job's idempotency key
// is schedule+fire time) and recorded by a compare-and-set on next_run_at.
type CronScheduler struct {
	repo   Repo
	submit Submitter
	log    *slog.Logger
}

var _ Scheduler = (*CronScheduler)(nil)

func NewCronScheduler(repo Repo, submit Submitter, log *slog.Logger) *CronScheduler {
	return &CronScheduler{repo: repo, submit: submit, log: log}
}

func (c *CronScheduler) Tick(ctx context.Context, now time.Time) (int, error) {
	due, err := c.repo.DueSchedules(ctx, now, 100)
	if err != nil {
		return 0, err
	}
	fired := 0
	for i := range due {
		s := &due[i]
		fireAt := *s.NextRunAt
		f := store.ScheduleFiring{ScheduleID: s.ID, ExpectedNext: fireAt, FiredAt: now}

		cron, err := Parse(s.CronExpression)
		loc, lerr := time.LoadLocation(s.Timezone)
		if err != nil || lerr != nil {
			// Unreachable for validated schedules; park it instead of looping.
			f.Error = fmt.Sprintf("invalid schedule: %v %v", err, lerr)
			_, _ = c.repo.AdvanceSchedule(ctx, f)
			continue
		}
		if next := cron.Next(now, loc); !next.IsZero() {
			f.Next = &next
		}

		job, err := c.submit.SubmitScheduled(ctx, s, fireAt)
		if err != nil {
			// e.g. backpressure: skip this window rather than retry-storming.
			f.Error = err.Error()
			c.log.Warn("schedule firing failed", "schedule", s.Name, "error", err)
		} else {
			f.JobID = job.ID
		}
		won, err := c.repo.AdvanceSchedule(ctx, f)
		if err != nil {
			return fired, err
		}
		if !won {
			continue // another scheduler recorded this window
		}
		fired++
		ev := domain.Event{Component: "scheduler", Type: "schedule.fired", QueueID: s.QueueID,
			Message: fmt.Sprintf("Schedule %q fired (window %s)", s.Name, fireAt.Format(time.RFC3339))}
		if job != nil {
			ev.JobID = job.ID
			ev.Message += " → job " + job.ID
		} else {
			ev.Severity, ev.Type = domain.SeverityWarn, "schedule.skipped"
			ev.Message = fmt.Sprintf("Schedule %q window %s skipped: %s", s.Name, fireAt.Format(time.RFC3339), f.Error)
		}
		_, _ = c.repo.AppendEvent(ctx, ev)
	}
	return fired, nil
}

// ---- management service ----

var nameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_.\-]{0,99}$`)

type Service struct {
	repo       Repo
	maxPayload int
	log        *slog.Logger
	now        func() time.Time
}

func NewService(repo Repo, maxPayload int, log *slog.Logger) *Service {
	return &Service{repo: repo, maxPayload: maxPayload, log: log, now: time.Now}
}

type CreateRequest struct {
	Name           string          `json:"name"`
	Queue          string          `json:"queue"`
	JobType        string          `json:"job_type"`
	Payload        json.RawMessage `json:"payload"`
	Priority       string          `json:"priority"`
	MaxRetries     *int            `json:"max_retries"`
	Timeout        *int            `json:"timeout"`
	CronExpression string          `json:"cron_expression"`
	Timezone       string          `json:"timezone"`
	Enabled        *bool           `json:"enabled"`
}

type UpdateRequest struct {
	Queue          *string         `json:"queue"`
	JobType        *string         `json:"job_type"`
	Payload        json.RawMessage `json:"payload"`
	Priority       *string         `json:"priority"`
	MaxRetries     *int            `json:"max_retries"`
	Timeout        *int            `json:"timeout"`
	CronExpression *string         `json:"cron_expression"`
	Timezone       *string         `json:"timezone"`
	Enabled        *bool           `json:"enabled"`
}

// Preview describes an expression and lists its next runs (for the UI).
type Preview struct {
	Description string      `json:"description"`
	NextRuns    []time.Time `json:"next_runs"`
}

func (s *Service) Preview(expr, tz string) (*Preview, error) {
	c, loc, err := compile(expr, tz)
	if err != nil {
		return nil, err
	}
	return &Preview{Description: Describe(expr), NextRuns: c.NextN(s.now(), loc, 5)}, nil
}

func compile(expr, tz string) (*Cron, *time.Location, error) {
	c, err := Parse(expr)
	if err != nil {
		return nil, nil, domain.Invalid("cron_expression", "%v", err)
	}
	if tz == "" {
		tz = "UTC"
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return nil, nil, domain.Invalid("timezone", "unknown IANA timezone %q", tz)
	}
	return c, loc, nil
}

func (s *Service) Create(ctx context.Context, req CreateRequest) (*domain.Schedule, error) {
	name := strings.ToLower(strings.TrimSpace(req.Name))
	if !nameRe.MatchString(name) {
		return nil, domain.Invalid("name", "must match %s", nameRe.String())
	}
	if !jobs.ValidType(req.JobType) {
		return nil, domain.Invalid("job_type", "invalid job type")
	}
	payload, err := jobs.NormalisePayload(req.Payload, s.maxPayload)
	if err != nil {
		return nil, err
	}
	prio, err := domain.ParsePriority(req.Priority)
	if err != nil {
		return nil, domain.Invalid("priority", "%v", err)
	}
	retries, timeout := 3, 60
	if req.MaxRetries != nil {
		retries = *req.MaxRetries
	}
	if req.Timeout != nil {
		timeout = *req.Timeout
	}
	if retries < 0 || retries > 25 {
		return nil, domain.Invalid("max_retries", "must be between 0 and 25")
	}
	if timeout < 1 || timeout > 3600 {
		return nil, domain.Invalid("timeout", "must be between 1 and 3600 seconds")
	}
	tz := req.Timezone
	if tz == "" {
		tz = "UTC"
	}
	cron, loc, err := compile(req.CronExpression, tz)
	if err != nil {
		return nil, err
	}
	qn := req.Queue
	if qn == "" {
		qn = domain.DefaultQueueName
	}
	q, err := s.repo.GetQueue(ctx, qn)
	if errors.Is(err, domain.ErrNotFound) {
		return nil, domain.Invalid("queue", "queue %q does not exist", qn)
	}
	if err != nil {
		return nil, err
	}
	enabled := req.Enabled == nil || *req.Enabled
	now := s.now().UTC()
	sc := &domain.Schedule{ID: domain.NewID("sch"), Name: name, QueueID: q.ID, JobType: req.JobType, Payload: payload,
		Priority: prio, MaxAttempts: retries + 1, TimeoutSeconds: timeout, CronExpression: strings.TrimSpace(req.CronExpression),
		Timezone: tz, Enabled: enabled, CreatedAt: now, UpdatedAt: now}
	if enabled {
		if next := cron.Next(now, loc); !next.IsZero() {
			sc.NextRunAt = &next
		}
	}
	out, err := s.repo.CreateSchedule(ctx, sc, domain.Event{Component: "scheduler", Type: "schedule.created",
		Message: fmt.Sprintf("Schedule %q created: %s (%s)", name, sc.CronExpression, Describe(sc.CronExpression))})
	if err != nil {
		return nil, err
	}
	return withDescription(out), nil
}

func withDescription(s *domain.Schedule) *domain.Schedule {
	s.Description = Describe(s.CronExpression)
	return s
}

func (s *Service) Get(ctx context.Context, id string) (*domain.Schedule, error) {
	sc, err := s.repo.GetSchedule(ctx, id)
	if err != nil {
		return nil, err
	}
	return withDescription(sc), nil
}

func (s *Service) List(ctx context.Context) ([]domain.Schedule, error) {
	list, err := s.repo.ListSchedules(ctx)
	if err != nil {
		return nil, err
	}
	for i := range list {
		withDescription(&list[i])
	}
	return list, nil
}

func (s *Service) Update(ctx context.Context, id string, req UpdateRequest) (*domain.Schedule, error) {
	cur, err := s.repo.GetSchedule(ctx, id)
	if err != nil {
		return nil, err
	}
	var p store.SchedulePatch
	if req.JobType != nil {
		if !jobs.ValidType(*req.JobType) {
			return nil, domain.Invalid("job_type", "invalid job type")
		}
		p.JobType = req.JobType
	}
	if req.Queue != nil {
		q, err := s.repo.GetQueue(ctx, *req.Queue)
		if err != nil {
			return nil, domain.Invalid("queue", "queue %q does not exist", *req.Queue)
		}
		p.QueueID = &q.ID
	}
	if req.Payload != nil {
		pl, err := jobs.NormalisePayload(req.Payload, s.maxPayload)
		if err != nil {
			return nil, err
		}
		p.Payload = pl
	}
	if req.Priority != nil {
		pr, err := domain.ParsePriority(*req.Priority)
		if err != nil {
			return nil, domain.Invalid("priority", "%v", err)
		}
		p.Priority = &pr
	}
	if req.MaxRetries != nil {
		if *req.MaxRetries < 0 || *req.MaxRetries > 25 {
			return nil, domain.Invalid("max_retries", "must be between 0 and 25")
		}
		n := *req.MaxRetries + 1
		p.MaxAttempts = &n
	}
	if req.Timeout != nil {
		if *req.Timeout < 1 || *req.Timeout > 3600 {
			return nil, domain.Invalid("timeout", "must be between 1 and 3600 seconds")
		}
		p.TimeoutSeconds = req.Timeout
	}
	expr, tz, enabled := cur.CronExpression, cur.Timezone, cur.Enabled
	if req.CronExpression != nil {
		expr = strings.TrimSpace(*req.CronExpression)
		p.CronExpression = &expr
	}
	if req.Timezone != nil {
		tz = *req.Timezone
		p.Timezone = &tz
	}
	if req.Enabled != nil {
		enabled = *req.Enabled
		p.Enabled = &enabled
	}
	if req.CronExpression != nil || req.Timezone != nil || req.Enabled != nil {
		cron, loc, err := compile(expr, tz)
		if err != nil {
			return nil, err
		}
		var next *time.Time
		if enabled {
			if n := cron.Next(s.now(), loc); !n.IsZero() {
				next = &n
			}
		}
		p.NextRunAt = &next
	}
	verb := "updated"
	if req.Enabled != nil && req.CronExpression == nil && req.Timezone == nil {
		verb = map[bool]string{true: "enabled", false: "disabled"}[enabled]
	}
	out, err := s.repo.UpdateSchedule(ctx, cur.ID, p, domain.Event{Component: "scheduler", Type: "schedule." + verb,
		Message: fmt.Sprintf("Schedule %q %s", cur.Name, verb)})
	if err != nil {
		return nil, err
	}
	return withDescription(out), nil
}

func (s *Service) SetEnabled(ctx context.Context, id string, enabled bool) (*domain.Schedule, error) {
	return s.Update(ctx, id, UpdateRequest{Enabled: &enabled})
}

func (s *Service) Delete(ctx context.Context, id string) error {
	cur, err := s.repo.GetSchedule(ctx, id)
	if err != nil {
		return err
	}
	return s.repo.DeleteSchedule(ctx, cur.ID, domain.Event{Severity: domain.SeverityWarn, Component: "scheduler",
		Type: "schedule.deleted", Message: fmt.Sprintf("Schedule %q deleted", cur.Name)})
}
