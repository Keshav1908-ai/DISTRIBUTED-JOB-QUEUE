package scheduler

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/jobs"
	"queueflow/internal/logging"
	"queueflow/internal/store"
	"queueflow/internal/store/sqlite"
)

type fixture struct {
	db   *sqlite.DB
	svc  *Service
	jobs *jobs.Service
	cron *CronScheduler
}

func setup(t *testing.T) *fixture {
	t.Helper()
	db, err := sqlite.Open(context.Background(), filepath.Join(t.TempDir(), "sched.db"), sqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	log := logging.Discard()
	js := jobs.NewService(db, jobs.Defaults{MaxRetries: 3, TimeoutSeconds: 60, MaxPayloadBytes: 4096}, log)
	return &fixture{db: db, svc: NewService(db, 4096, log), jobs: js, cron: NewCronScheduler(db, js, log)}
}

// createAt creates a schedule as if it were "now" = at, so its first run is
// due shortly after at.
func (f *fixture) createAt(t *testing.T, at time.Time, req CreateRequest) *domain.Schedule {
	t.Helper()
	f.svc.now = func() time.Time { return at }
	defer func() { f.svc.now = time.Now }()
	sc, err := f.svc.Create(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	return sc
}

func (f *fixture) scheduledJobs(t *testing.T, id string) []domain.Job {
	t.Helper()
	page, err := f.db.ListJobs(context.Background(), store.JobFilter{ScheduleID: id, Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	return page.Jobs
}

func TestTickFiresDueScheduleOnce(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	now := time.Now()
	sc := f.createAt(t, now.Add(-90*time.Second), CreateRequest{Name: "every-minute", JobType: "email.send",
		CronExpression: "* * * * *", Priority: "high"})
	if sc.NextRunAt == nil || sc.NextRunAt.After(now) {
		t.Fatalf("expected a due next_run_at, got %v", sc.NextRunAt)
	}
	if sc.Description == "" {
		t.Fatal("description missing")
	}

	n, err := f.cron.Tick(ctx, now)
	if err != nil || n != 1 {
		t.Fatalf("tick: fired=%d err=%v", n, err)
	}
	js := f.scheduledJobs(t, sc.ID)
	if len(js) != 1 || js[0].Priority != domain.PriorityHigh || js[0].Type != "email.send" || js[0].Status != domain.StatusQueued {
		t.Fatalf("scheduled jobs: %+v", js)
	}
	got, _ := f.svc.Get(ctx, sc.ID)
	if got.FireCount != 1 || got.LastJobID != js[0].ID || got.NextRunAt == nil || !got.NextRunAt.After(now) {
		t.Fatalf("schedule after firing: %+v", got)
	}
	// Not due again in the same minute.
	if n, _ := f.cron.Tick(ctx, now); n != 0 {
		t.Fatalf("fired twice: %d", n)
	}
}

func TestMissedWindowsFireOnce(t *testing.T) {
	f := setup(t)
	now := time.Now()
	// Down for 3 hours with a per-minute schedule: one catch-up job, not 180.
	sc := f.createAt(t, now.Add(-3*time.Hour), CreateRequest{Name: "catch-up", JobType: "email.send", CronExpression: "* * * * *"})
	for i := 0; i < 3; i++ {
		if _, err := f.cron.Tick(context.Background(), now); err != nil {
			t.Fatal(err)
		}
	}
	if js := f.scheduledJobs(t, sc.ID); len(js) != 1 {
		t.Fatalf("missed windows produced %d jobs, want 1", len(js))
	}
}

func TestConcurrentSchedulersFireOnce(t *testing.T) {
	f := setup(t)
	now := time.Now()
	sc := f.createAt(t, now.Add(-2*time.Minute), CreateRequest{Name: "raced", JobType: "email.send", CronExpression: "* * * * *"})
	// Two scheduler instances over two DB handles (two processes).
	db2, err := sqlite.Open(context.Background(), f.db.Path(), sqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	js2 := jobs.NewService(db2, jobs.Defaults{MaxRetries: 3, TimeoutSeconds: 60, MaxPayloadBytes: 4096}, logging.Discard())
	scheds := []*CronScheduler{f.cron, NewCronScheduler(db2, js2, logging.Discard())}
	var wg sync.WaitGroup
	fired := make([]int, 8)
	for i := range fired {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			fired[i], _ = scheds[i%2].Tick(context.Background(), now)
		}(i)
	}
	wg.Wait()
	total := 0
	for _, n := range fired {
		total += n
	}
	if js := f.scheduledJobs(t, sc.ID); len(js) != 1 || total != 1 {
		t.Fatalf("jobs=%d recorded firings=%d, want 1/1", len(js), total)
	}
}

func TestDisabledScheduleDoesNotFire(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	now := time.Now()
	off := false
	sc := f.createAt(t, now.Add(-time.Hour), CreateRequest{Name: "paused", JobType: "email.send",
		CronExpression: "*/5 * * * *", Enabled: &off})
	if sc.NextRunAt != nil {
		t.Fatalf("disabled schedule has next_run_at %v", sc.NextRunAt)
	}
	if n, _ := f.cron.Tick(ctx, now); n != 0 {
		t.Fatal("disabled schedule fired")
	}
	on, err := f.svc.SetEnabled(ctx, sc.ID, true)
	if err != nil || !on.Enabled || on.NextRunAt == nil || !on.NextRunAt.After(now) {
		t.Fatalf("enable: %+v %v", on, err)
	}
}

func TestScheduleValidationAndUpdate(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	bad := []CreateRequest{
		{Name: "x", JobType: "email.send", CronExpression: "61 * * * *"},
		{Name: "x", JobType: "email.send", CronExpression: "* * * * *", Timezone: "Mars/Olympus"},
		{Name: "Bad Name!", JobType: "email.send", CronExpression: "* * * * *"},
		{Name: "x", JobType: "", CronExpression: "* * * * *"},
		{Name: "x", JobType: "email.send", CronExpression: "* * * * *", Queue: "missing"},
		{Name: "x", JobType: "email.send", CronExpression: "* * * * *", Payload: []byte(`[1]`)},
	}
	for i, req := range bad {
		var ve *domain.ValidationError
		if _, err := f.svc.Create(ctx, req); !errors.As(err, &ve) {
			t.Errorf("case %d: want validation error, got %v", i, err)
		}
	}
	sc, err := f.svc.Create(ctx, CreateRequest{Name: "nightly", JobType: "report.generate", CronExpression: "0 2 * * *",
		Timezone: "Asia/Kolkata", Payload: []byte(`{"report_id":"R-1"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if loc, _ := time.LoadLocation("Asia/Kolkata"); sc.NextRunAt.In(loc).Hour() != 2 {
		t.Fatalf("next run not at 02:00 Kolkata: %v", sc.NextRunAt.In(loc))
	}
	if _, err := f.svc.Create(ctx, CreateRequest{Name: "nightly", JobType: "email.send", CronExpression: "@daily"}); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("duplicate name: %v", err)
	}
	expr := "@hourly"
	up, err := f.svc.Update(ctx, sc.ID, UpdateRequest{CronExpression: &expr})
	kolkata, _ := time.LoadLocation("Asia/Kolkata") // UTC+5:30: its hours start at :30 UTC
	if err != nil || up.CronExpression != "@hourly" || up.NextRunAt.In(kolkata).Minute() != 0 || up.Description == "" {
		t.Fatalf("update: %+v %v", up, err)
	}
	p, err := f.svc.Preview("*/15 9-17 * * mon-fri", "UTC")
	if err != nil || len(p.NextRuns) != 5 || p.Description == "" {
		t.Fatalf("preview: %+v %v", p, err)
	}
	if err := f.svc.Delete(ctx, sc.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Get(ctx, sc.ID); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("get after delete: %v", err)
	}
}
