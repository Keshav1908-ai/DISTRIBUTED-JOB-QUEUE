package sqlite

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/store"
)

func openTest(t *testing.T) *DB {
	t.Helper()
	db, err := Open(context.Background(), filepath.Join(t.TempDir(), "q & test", "test.db"), Options{})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func newJob(name string, p domain.Priority) *domain.Job {
	now := time.Now().UTC()
	return &domain.Job{
		ID: domain.NewID("job"), QueueID: domain.DefaultQueueID, Name: name, Type: "test",
		Payload: json.RawMessage(`{"n":1}`), Priority: p, Status: domain.StatusQueued,
		MaxAttempts: 3, TimeoutSeconds: 30, RetryStrategy: domain.RetryExponential,
		RetryBaseDelayMs: 1000, DeadLetter: true, RunAt: now, CreatedAt: now, UpdatedAt: now,
	}
}

func created(id string) []domain.Event {
	return []domain.Event{{Component: "api", Type: "job.created", Message: "created " + id}}
}

func TestMigrationsAreIdempotent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "m.db")
	for i := 0; i < 3; i++ {
		db, err := Open(context.Background(), path, Options{})
		if err != nil {
			t.Fatalf("open #%d: %v", i, err)
		}
		q, err := db.GetQueue(context.Background(), domain.DefaultQueueName)
		if err != nil || q.ID != domain.DefaultQueueID {
			t.Fatalf("default queue missing after open #%d: %v %v", i, q, err)
		}
		db.Close()
	}
}

func TestCreateGetJobAndEvents(t *testing.T) {
	db := openTest(t)
	ctx := context.Background()
	j := newJob("report", domain.PriorityHigh)
	got, isNew, err := db.CreateJob(ctx, j, created(j.ID))
	if err != nil || !isNew {
		t.Fatalf("create: %v new=%v", err, isNew)
	}
	if got.QueueName != domain.DefaultQueueName || got.Priority != domain.PriorityHigh || got.Status != domain.StatusQueued {
		t.Fatalf("unexpected stored job: %+v", got)
	}
	if string(got.Payload) != `{"n":1}` {
		t.Fatalf("payload = %s", got.Payload)
	}
	if !got.RunAt.Equal(j.RunAt.Truncate(time.Millisecond)) {
		t.Fatalf("run_at round trip: %v vs %v", got.RunAt, j.RunAt)
	}
	evs, err := db.ListEvents(ctx, store.EventFilter{JobID: j.ID, Ascending: true})
	if err != nil || len(evs) != 1 || evs[0].Type != "job.created" || evs[0].QueueID != domain.DefaultQueueID {
		t.Fatalf("events = %+v, %v", evs, err)
	}
	if _, err := db.GetJob(ctx, "job_missing"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing job err = %v", err)
	}
}

func TestCreateJobRejectsIllegalInitialStatus(t *testing.T) {
	db := openTest(t)
	j := newJob("x", domain.PriorityLow)
	j.Status = domain.StatusCompleted
	if _, _, err := db.CreateJob(context.Background(), j, nil); !errors.Is(err, domain.ErrInvalidTransition) {
		t.Fatalf("want ErrInvalidTransition, got %v", err)
	}
}

func TestCreateJobUnknownQueue(t *testing.T) {
	db := openTest(t)
	j := newJob("x", domain.PriorityLow)
	j.QueueID = "q_nope"
	var ve *domain.ValidationError
	if _, _, err := db.CreateJob(context.Background(), j, nil); !errors.As(err, &ve) {
		t.Fatalf("want ValidationError, got %v", err)
	}
}

// Many goroutines submit the same idempotency key at once: exactly one row
// may be created and every caller must get that same job back.
func TestIdempotencyUnderConcurrency(t *testing.T) {
	db := openTest(t)
	ctx := context.Background()
	const n = 50
	var (
		wg       sync.WaitGroup
		creators atomic.Int32
		ids      sync.Map
	)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			j := newJob("dup", domain.PriorityNormal)
			j.IdempotencyKey = "order-42"
			j.RequestHash = "h1"
			got, isNew, err := db.CreateJob(ctx, j, created(j.ID))
			if err != nil {
				t.Errorf("create: %v", err)
				return
			}
			if isNew {
				creators.Add(1)
			}
			ids.Store(got.ID, true)
		}()
	}
	wg.Wait()
	if c := creators.Load(); c != 1 {
		t.Fatalf("%d creators, want exactly 1", c)
	}
	distinct := 0
	ids.Range(func(_, _ any) bool { distinct++; return true })
	if distinct != 1 {
		t.Fatalf("callers saw %d distinct jobs, want 1", distinct)
	}
	page, _ := db.ListJobs(ctx, store.JobFilter{})
	if page.Total != 1 {
		t.Fatalf("%d rows stored, want 1", page.Total)
	}

	// Same key, different request body -> mismatch.
	j := newJob("dup", domain.PriorityNormal)
	j.IdempotencyKey = "order-42"
	j.RequestHash = "h2"
	if _, _, err := db.CreateJob(ctx, j, nil); !errors.Is(err, domain.ErrIdempotencyMismatch) {
		t.Fatalf("want ErrIdempotencyMismatch, got %v", err)
	}
}

// Concurrent CAS transitions on one job: exactly one QUEUED -> PROCESSING
// may win; the rest must see ErrConflict.
func TestTransitionCompareAndSet(t *testing.T) {
	db := openTest(t)
	ctx := context.Background()
	j := newJob("cas", domain.PriorityNormal)
	if _, _, err := db.CreateJob(ctx, j, nil); err != nil {
		t.Fatal(err)
	}
	const n = 20
	var (
		wg        sync.WaitGroup
		wins      atomic.Int32
		conflicts atomic.Int32
	)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := db.TransitionJob(ctx, j.ID, domain.StatusProcessing,
				domain.Event{Component: "test", Type: "job.started", Message: "go"})
			switch {
			case err == nil:
				wins.Add(1)
			case errors.Is(err, domain.ErrConflict):
				conflicts.Add(1)
			default:
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 || conflicts.Load() != n-1 {
		t.Fatalf("wins=%d conflicts=%d", wins.Load(), conflicts.Load())
	}

	// PROCESSING -> COMPLETED, then COMPLETED must never return to QUEUED.
	if _, err := db.TransitionJob(ctx, j.ID, domain.StatusCompleted, domain.Event{Component: "test", Type: "job.completed", Message: "ok"}); err != nil {
		t.Fatal(err)
	}
	_, err := db.TransitionJob(ctx, j.ID, domain.StatusQueued, domain.Event{Component: "test", Type: "x", Message: "x"})
	var ce *domain.ConflictError
	if !errors.As(err, &ce) || ce.Current != string(domain.StatusCompleted) {
		t.Fatalf("completed job re-queued or wrong error: %v", err)
	}
	evs, _ := db.ListEvents(ctx, store.EventFilter{JobID: j.ID})
	if len(evs) != 2 {
		t.Fatalf("expected exactly 2 events (one per successful transition), got %d", len(evs))
	}
	if _, err := db.TransitionJob(ctx, "job_missing", domain.StatusCancelled, domain.Event{Component: "t", Type: "t", Message: "t"}); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing job transition err = %v", err)
	}
}

func TestListJobsFiltersSortAndPaging(t *testing.T) {
	db := openTest(t)
	ctx := context.Background()
	prios := []domain.Priority{domain.PriorityLow, domain.PriorityCritical, domain.PriorityNormal, domain.PriorityHigh}
	for i := 0; i < 12; i++ {
		j := newJob("email-"+string(rune('a'+i)), prios[i%4])
		if i%3 == 0 {
			j.Type = "email"
		}
		if _, _, err := db.CreateJob(ctx, j, nil); err != nil {
			t.Fatal(err)
		}
	}
	page, err := db.ListJobs(ctx, store.JobFilter{Sort: store.SortPriority, Limit: 5})
	if err != nil {
		t.Fatal(err)
	}
	if page.Total != 12 || len(page.Jobs) != 5 {
		t.Fatalf("total=%d len=%d", page.Total, len(page.Jobs))
	}
	for i := 1; i < len(page.Jobs); i++ {
		if page.Jobs[i-1].Priority > page.Jobs[i].Priority {
			t.Fatalf("not sorted by priority: %v", page.Jobs)
		}
	}
	page, _ = db.ListJobs(ctx, store.JobFilter{Offset: 10, Limit: 5})
	if len(page.Jobs) != 2 {
		t.Fatalf("last page len=%d", len(page.Jobs))
	}
	page, _ = db.ListJobs(ctx, store.JobFilter{Type: "email"})
	if page.Total != 4 {
		t.Fatalf("type filter total=%d", page.Total)
	}
	page, _ = db.ListJobs(ctx, store.JobFilter{Priorities: []domain.Priority{domain.PriorityCritical}})
	if page.Total != 3 {
		t.Fatalf("priority filter total=%d", page.Total)
	}
	page, _ = db.ListJobs(ctx, store.JobFilter{Search: "email-c"})
	if page.Total != 1 {
		t.Fatalf("search total=%d", page.Total)
	}
	page, _ = db.ListJobs(ctx, store.JobFilter{Search: "%"}) // LIKE wildcard must be escaped
	if page.Total != 0 {
		t.Fatalf("wildcard search matched %d", page.Total)
	}
	page, _ = db.ListJobs(ctx, store.JobFilter{Statuses: []domain.Status{domain.StatusCompleted}})
	if page.Total != 0 {
		t.Fatalf("status filter total=%d", page.Total)
	}
	counts, _ := db.CountByStatus(ctx, "")
	if counts[domain.StatusQueued] != 12 || counts[domain.StatusCompleted] != 0 {
		t.Fatalf("counts=%v", counts)
	}
}

func TestQueueLifecycle(t *testing.T) {
	db := openTest(t)
	ctx := context.Background()
	now := time.Now()
	ev := domain.Event{Component: "api", Type: "queue.created", Message: "q"}
	q := &domain.Queue{ID: domain.NewID("q"), Name: "emails", Status: domain.QueueActive,
		PriorityPolicy: domain.PolicyAging, CreatedAt: now, UpdatedAt: now}
	if _, err := db.CreateQueue(ctx, q, ev); err != nil {
		t.Fatal(err)
	}
	dup := *q
	dup.ID = domain.NewID("q")
	if _, err := db.CreateQueue(ctx, &dup, ev); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("duplicate name err = %v", err)
	}
	paused := domain.QueuePaused
	conc := 4
	got, err := db.UpdateQueue(ctx, "emails", store.QueuePatch{Status: &paused, MaxConcurrency: &conc}, ev)
	if err != nil || got.Status != domain.QueuePaused || got.MaxConcurrency != 4 {
		t.Fatalf("update: %+v %v", got, err)
	}

	j := newJob("mail", domain.PriorityNormal)
	j.QueueID = q.ID
	if _, _, err := db.CreateJob(ctx, j, nil); err != nil {
		t.Fatal(err)
	}
	stats, _ := db.QueueStats(ctx)
	if stats[q.ID] == nil || stats[q.ID].Pending != 1 {
		t.Fatalf("stats = %+v", stats[q.ID])
	}
	if err := db.DeleteQueue(ctx, q.ID, false, ev); !errors.Is(err, domain.ErrQueueNotEmpty) {
		t.Fatalf("delete non-empty err = %v", err)
	}
	if _, err := db.TransitionJob(ctx, j.ID, domain.StatusProcessing, ev); err != nil {
		t.Fatal(err)
	}
	if err := db.DeleteQueue(ctx, q.ID, true, ev); !errors.Is(err, domain.ErrQueueNotEmpty) {
		t.Fatalf("force delete with PROCESSING job must fail, got %v", err)
	}
	if _, err := db.TransitionJob(ctx, j.ID, domain.StatusCompleted, ev); err != nil {
		t.Fatal(err)
	}
	if err := db.DeleteQueue(ctx, q.ID, false, ev); err != nil {
		t.Fatalf("delete drained queue: %v", err)
	}
	if err := db.DeleteQueue(ctx, domain.DefaultQueueID, true, ev); !errors.Is(err, domain.ErrProtected) {
		t.Fatalf("default queue delete err = %v", err)
	}
}

func TestEventFilters(t *testing.T) {
	db := openTest(t)
	ctx := context.Background()
	for i, sev := range []domain.Severity{domain.SeverityInfo, domain.SeverityWarn, domain.SeverityError} {
		if _, err := db.AppendEvent(ctx, domain.Event{Severity: sev, Component: "worker",
			Type: "worker.heartbeat", Message: "hb", WorkerID: "w" + string(rune('1'+i))}); err != nil {
			t.Fatal(err)
		}
	}
	evs, _ := db.ListEvents(ctx, store.EventFilter{Severities: []domain.Severity{domain.SeverityWarn, domain.SeverityError}})
	if len(evs) != 2 || evs[0].ID < evs[1].ID {
		t.Fatalf("severity filter / desc order: %+v", evs)
	}
	evs, _ = db.ListEvents(ctx, store.EventFilter{BeforeID: evs[1].ID})
	if len(evs) != 1 || evs[0].WorkerID != "w1" {
		t.Fatalf("keyset paging: %+v", evs)
	}
}
