package sqlite

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/store"
)

func registerWorker(t testing.TB, db *DB, id string) {
	t.Helper()
	if err := db.RegisterWorker(context.Background(), &domain.Worker{ID: id, Hostname: "test", PID: os.Getpid(),
		Mode: "embedded", Concurrency: 4}); err != nil {
		t.Fatal(err)
	}
}

func lease(worker, token string) store.Lease {
	return store.Lease{WorkerID: worker, Token: token, TTL: time.Minute}
}

func TestClaimRenewFinishFencing(t *testing.T) {
	db := openTest(t)
	ctx := context.Background()
	registerWorker(t, db, "w1")
	j := newJob("fence", domain.PriorityNormal)
	db.CreateJob(ctx, j, nil)

	got, err := db.ClaimJob(ctx, j.ID, lease("w1", "T1"))
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != domain.StatusProcessing || got.Attempts != 1 || got.WorkerID != "w1" || got.LeaseExpiresAt == nil {
		t.Fatalf("claimed job: %+v", got)
	}
	if _, err := db.ClaimJob(ctx, j.ID, lease("w2", "T2")); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("second claim err = %v", err)
	}
	if cr, err := db.RenewLease(ctx, j.ID, "T1", time.Minute); err != nil || cr {
		t.Fatalf("renew: %v %v", cr, err)
	}
	if _, err := db.RenewLease(ctx, j.ID, "WRONG", time.Minute); !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("renew with wrong token err = %v", err)
	}
	// A stale token cannot finish the job.
	_, err = db.FinishAttempt(ctx, store.Finish{JobID: j.ID, Token: "WRONG", To: domain.StatusCompleted,
		Attempt: domain.AttemptSucceeded, Event: domain.Event{Component: "t", Type: "t", Message: "t"}})
	if !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("stale finish err = %v", err)
	}
	done, err := db.FinishAttempt(ctx, store.Finish{JobID: j.ID, Token: "T1", To: domain.StatusCompleted,
		Attempt: domain.AttemptSucceeded, Result: []byte(`{"ok":true}`),
		Event: domain.Event{Component: "worker", Type: "job.completed", Message: "done"}})
	if err != nil {
		t.Fatal(err)
	}
	if done.Status != domain.StatusCompleted || done.CompletedAt == nil || string(done.Result) != `{"ok":true}` || done.LeaseToken != "" {
		t.Fatalf("completed job: %+v", done)
	}
	// Finishing twice with the old token is rejected (no double ack).
	if _, err := db.FinishAttempt(ctx, store.Finish{JobID: j.ID, Token: "T1", To: domain.StatusCompleted,
		Attempt: domain.AttemptSucceeded}); !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("double ack err = %v", err)
	}
	as, _ := db.ListAttempts(ctx, j.ID)
	if len(as) != 1 || as[0].Status != domain.AttemptSucceeded || as[0].DurationMs == nil || as[0].FinishedAt == nil {
		t.Fatalf("attempts: %+v", as)
	}
	w, _ := db.GetWorker(ctx, "w1")
	if w.JobsCompleted != 1 {
		t.Fatalf("worker counter: %+v", w)
	}
	// Illegal finish target is rejected before touching the DB.
	if _, err := db.FinishAttempt(ctx, store.Finish{JobID: j.ID, Token: "x", To: domain.StatusScheduled}); !errors.Is(err, domain.ErrInvalidTransition) {
		t.Fatalf("illegal target err = %v", err)
	}
}

func TestFinishRetryRefundAndAttemptHistory(t *testing.T) {
	db := openTest(t)
	ctx := context.Background()
	registerWorker(t, db, "w1")
	j := newJob("retry", domain.PriorityNormal)
	db.CreateJob(ctx, j, nil)
	db.ClaimJob(ctx, j.ID, lease("w1", "A"))
	later := time.Now().Add(time.Hour)
	got, err := db.FinishAttempt(ctx, store.Finish{JobID: j.ID, Token: "A", To: domain.StatusRetrying,
		Attempt: domain.AttemptFailed, RunAt: &later, Error: "boom", Stack: "goroutine 1",
		Event: domain.Event{Component: "worker", Type: "job.retry_scheduled", Message: "retry"}})
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != domain.StatusRetrying || got.LastError != "boom" || got.RunAt.Before(later.Add(-time.Second)) {
		t.Fatalf("retrying job: %+v", got)
	}
	// Not due yet: nothing promoted.
	if p, _ := db.PromoteDue(ctx, time.Now(), 10); len(p) != 0 {
		t.Fatalf("promoted early: %v", p)
	}
	p, err := db.PromoteDue(ctx, later.Add(time.Second), 10)
	if err != nil || len(p) != 1 || p[0].Status != domain.StatusQueued {
		t.Fatalf("promote: %v %v", p, err)
	}
	db.ClaimJob(ctx, j.ID, lease("w1", "B"))
	got, _ = db.FinishAttempt(ctx, store.Finish{JobID: j.ID, Token: "B", To: domain.StatusQueued,
		Attempt: domain.AttemptAbandoned, RefundAttempt: true, Error: "shutdown",
		Event: domain.Event{Component: "worker", Type: "job.released", Message: "released"}})
	if got.MaxAttempts != j.MaxAttempts+1 || got.Attempts != 2 {
		t.Fatalf("refund: max=%d attempts=%d", got.MaxAttempts, got.Attempts)
	}
	as, _ := db.ListAttempts(ctx, j.ID)
	if len(as) != 2 || as[0].Status != domain.AttemptFailed || as[0].ErrorStack != "goroutine 1" || as[1].Status != domain.AttemptAbandoned {
		t.Fatalf("attempt history: %+v", as)
	}
	w, _ := db.GetWorker(ctx, "w1")
	if w.JobsFailed != 1 || w.JobsCompleted != 0 {
		t.Fatalf("worker counters: %+v", w)
	}
}

// Two DB handles on one file stand in for two worker processes. Every job
// must be claimed exactly once across both.
func TestClaimNextAcrossProcessesNoDuplicates(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shared.db")
	ctx := context.Background()
	a, err := Open(ctx, path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := Open(ctx, path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	registerWorker(t, a, "pa")
	registerWorker(t, b, "pb")

	const jobs = 300
	for i := 0; i < jobs; i++ {
		if _, _, err := a.CreateJob(ctx, newJob(fmt.Sprint("j", i), domain.AllPriorities[i%4]), nil); err != nil {
			t.Fatal(err)
		}
	}
	var (
		mu      sync.Mutex
		claimed = map[string]string{}
		wg      sync.WaitGroup
	)
	for g := 0; g < 8; g++ {
		db, w := a, "pa"
		if g%2 == 1 {
			db, w = b, "pb"
		}
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for n := 0; ; n++ {
				j, err := db.ClaimNext(ctx, lease(w, fmt.Sprintf("%s-%d-%d", w, g, n)), 0)
				if errors.Is(err, domain.ErrNotFound) {
					return
				}
				if err != nil {
					t.Errorf("claim: %v", err)
					return
				}
				mu.Lock()
				if prev, dup := claimed[j.ID]; dup {
					t.Errorf("job %s claimed twice (%s and %s)", j.ID, prev, w)
				}
				claimed[j.ID] = w
				mu.Unlock()
			}
		}(g)
	}
	wg.Wait()
	if len(claimed) != jobs {
		t.Fatalf("claimed %d of %d", len(claimed), jobs)
	}
}

func TestClaimNextRespectsPausePriorityAndConcurrency(t *testing.T) {
	db := openTest(t)
	ctx := context.Background()
	registerWorker(t, db, "w")
	now := time.Now()
	q := &domain.Queue{ID: "q_limited", Name: "limited", Status: domain.QueueActive, PriorityPolicy: domain.PolicyStrict,
		MaxConcurrency: 1, CreatedAt: now, UpdatedAt: now}
	db.CreateQueue(ctx, q, domain.Event{Component: "t", Type: "t", Message: "t"})

	low := newJob("low", domain.PriorityLow)
	crit := newJob("crit", domain.PriorityCritical)
	l1 := newJob("l1", domain.PriorityNormal)
	l2 := newJob("l2", domain.PriorityNormal)
	l1.QueueID, l2.QueueID = q.ID, q.ID
	for _, j := range []*domain.Job{low, crit, l1, l2} {
		db.CreateJob(ctx, j, nil)
	}
	paused := domain.QueuePaused
	db.UpdateQueue(ctx, domain.DefaultQueueID, store.QueuePatch{Status: &paused}, domain.Event{Component: "t", Type: "t", Message: "t"})

	got, err := db.ClaimNext(ctx, lease("w", "1"), 0)
	if err != nil || got.QueueID != q.ID {
		t.Fatalf("expected a job from the active queue: %+v %v", got, err)
	}
	// limited queue is at max_concurrency=1 and default is paused.
	if _, err := db.ClaimNext(ctx, lease("w", "2"), 0); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("expected nothing claimable, got %v", err)
	}
	active := domain.QueueActive
	db.UpdateQueue(ctx, domain.DefaultQueueID, store.QueuePatch{Status: &active}, domain.Event{Component: "t", Type: "t", Message: "t"})
	got, _ = db.ClaimNext(ctx, lease("w", "3"), 0)
	if got.ID != crit.ID {
		t.Fatalf("critical should be claimed before low, got %s", got.Name)
	}
}

func TestAgingInClaimNext(t *testing.T) {
	db := openTest(t)
	ctx := context.Background()
	registerWorker(t, db, "w")
	old := newJob("old-low", domain.PriorityLow)
	old.RunAt = time.Now().Add(-10 * time.Minute)
	fresh := newJob("fresh-critical", domain.PriorityCritical)
	db.CreateJob(ctx, old, nil)
	db.CreateJob(ctx, fresh, nil)
	// With a 1-minute aging interval the low job (waited 10m > 3 levels) wins.
	got, _ := db.ClaimNext(ctx, lease("w", "a"), time.Minute)
	if got.ID != old.ID {
		t.Fatalf("aged low-priority job should win, got %s", got.Name)
	}
}

func TestCancelJob(t *testing.T) {
	db := openTest(t)
	ctx := context.Background()
	registerWorker(t, db, "w")
	ev := domain.Event{Component: "api"}

	q := newJob("q", domain.PriorityNormal)
	db.CreateJob(ctx, q, nil)
	got, cancelled, err := db.CancelJob(ctx, q.ID, ev)
	if err != nil || !cancelled || got.Status != domain.StatusCancelled || got.CompletedAt == nil {
		t.Fatalf("cancel queued: %+v %v %v", got, cancelled, err)
	}
	if _, c, err := db.CancelJob(ctx, q.ID, ev); err != nil || !c {
		t.Fatalf("cancel is not idempotent: %v", err)
	}
	if _, err := db.ClaimJob(ctx, q.ID, lease("w", "x")); !errors.Is(err, domain.ErrConflict) {
		t.Fatal("cancelled job was claimable")
	}

	p := newJob("p", domain.PriorityNormal)
	db.CreateJob(ctx, p, nil)
	db.ClaimJob(ctx, p.ID, lease("w", "T"))
	got, cancelled, err = db.CancelJob(ctx, p.ID, ev)
	if err != nil || cancelled || !got.CancelRequested || got.Status != domain.StatusProcessing {
		t.Fatalf("cancel processing: %+v %v %v", got, cancelled, err)
	}
	if cr, _ := db.RenewLease(ctx, p.ID, "T", time.Minute); !cr {
		t.Fatal("renew did not surface cancel request")
	}
	db.FinishAttempt(ctx, store.Finish{JobID: p.ID, Token: "T", To: domain.StatusCompleted, Attempt: domain.AttemptSucceeded})
	if _, _, err := db.CancelJob(ctx, p.ID, ev); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("cancel completed err = %v", err)
	}
}

func TestRecoverableJobsAndWorkerHealth(t *testing.T) {
	db := openTest(t)
	ctx := context.Background()
	registerWorker(t, db, "alive")
	registerWorker(t, db, "dead")

	short := newJob("short", domain.PriorityNormal)
	held := newJob("held", domain.PriorityNormal)
	orphan := newJob("orphan", domain.PriorityNormal)
	for _, j := range []*domain.Job{short, held, orphan} {
		db.CreateJob(ctx, j, nil)
	}
	db.ClaimJob(ctx, short.ID, store.Lease{WorkerID: "alive", Token: "s", TTL: time.Millisecond})
	db.ClaimJob(ctx, held.ID, lease("alive", "h"))
	db.ClaimJob(ctx, orphan.ID, lease("dead", "o"))
	time.Sleep(5 * time.Millisecond)

	rec, _ := db.RecoverableJobs(ctx, time.Now(), 10)
	if len(rec) != 1 || rec[0].ID != short.ID {
		t.Fatalf("only the expired lease should be recoverable: %v", names(rec))
	}
	// "dead" stops heartbeating -> degraded, then offline -> its job becomes recoverable.
	future := time.Now().Add(10 * time.Second)
	db.Heartbeat(ctx, "alive", domain.HeartbeatInfo{Status: domain.WorkerBusy, ActiveJobs: 1})
	changed, _ := db.MarkStaleWorkers(ctx, future, 3*time.Second, 6*time.Second)
	if len(changed) != 2 { // both look stale relative to `future`
		t.Fatalf("changed = %v", changed)
	}
	rec, _ = db.RecoverableJobs(ctx, time.Now(), 10)
	if len(rec) != 3 {
		t.Fatalf("after OFFLINE all three are recoverable, got %v", names(rec))
	}
	if err := db.Heartbeat(ctx, "alive", domain.HeartbeatInfo{Status: domain.WorkerIdle}); err != nil {
		t.Fatal(err)
	}
	w, _ := db.GetWorker(ctx, "alive")
	if w.Status != domain.WorkerIdle {
		t.Fatalf("heartbeat should revive worker: %+v", w)
	}
	evs, _ := db.ListEvents(ctx, store.EventFilter{TypePrefix: "worker."})
	kinds := map[string]bool{}
	for _, e := range evs {
		kinds[e.Type] = true
	}
	for _, k := range []string{"worker.registered", "worker.offline", "worker.recovered"} {
		if !kinds[k] {
			t.Errorf("missing %s event", k)
		}
	}
	if n, _ := db.MarkModeOffline(ctx, "embedded", "restart"); n != 1 { // only "alive" is live
		t.Fatalf("MarkModeOffline = %d", n)
	}
	if err := db.Heartbeat(ctx, "nobody", domain.HeartbeatInfo{Status: domain.WorkerIdle}); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("heartbeat unknown err = %v", err)
	}
}

func TestListReady(t *testing.T) {
	db := openTest(t)
	ctx := context.Background()
	for _, p := range []domain.Priority{domain.PriorityLow, domain.PriorityCritical} {
		db.CreateJob(ctx, newJob("r", p), nil)
	}
	s := newJob("sched", domain.PriorityCritical)
	s.Status = domain.StatusScheduled
	db.CreateJob(ctx, s, nil)
	refs, _ := db.ListReady(ctx, 10)
	if len(refs) != 2 || refs[0].Priority != domain.PriorityCritical {
		t.Fatalf("refs = %+v", refs)
	}
}

func names(js []domain.Job) []string {
	var out []string
	for _, j := range js {
		out = append(out, j.Name)
	}
	return out
}
