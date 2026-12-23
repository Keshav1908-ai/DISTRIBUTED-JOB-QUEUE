package engine

// Failure simulations: each test breaks something mid-run and then checks
// the two promises the queue makes, whatever happened:
//   - nothing accepted is lost: every job reaches a final state;
//   - nothing completes twice: each job has exactly one successful attempt,
//     and every abandoned attempt belongs to a worker that actually died.
// (A handler may *run* more than once after a crash: delivery is
// at-least-once. What must never happen is two acknowledged results.)

import (
	"context"
	"encoding/json"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/jobs"
	"queueflow/internal/worker"
)

// counter counts handler executions per job.
type counter struct {
	mu sync.Mutex
	n  map[string]int
}

func newCounter() *counter { return &counter{n: map[string]int{}} }

func (c *counter) add(id string) {
	c.mu.Lock()
	c.n[id]++
	c.mu.Unlock()
}

func (c *counter) get(id string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n[id]
}

// sleeper is a handler that counts executions and works for d, giving up
// when its context is cancelled (a crash or shutdown).
func sleeper(c *counter, d time.Duration) worker.HandlerFunc {
	return func(ctx context.Context, ex *worker.Execution) (json.RawMessage, error) {
		c.add(ex.JobID)
		select {
		case <-time.After(d):
			return nil, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (e *env) waitAllFinal(ids []string, within time.Duration) {
	e.t.Helper()
	deadline := time.Now().Add(within)
	for {
		pending := 0
		var last *domain.Job
		for _, id := range ids {
			j := e.job(id)
			if !j.Status.Terminal() {
				pending++
				last = j
			}
		}
		if pending == 0 {
			return
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("%d of %d jobs not finished after %s (e.g. %s is %s)", pending, len(ids), within, last.ID, last.Status)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// assertOneSuccessEach checks every job completed with exactly one
// successful attempt, and that abandoned attempts only ran on dead workers.
func (e *env) assertOneSuccessEach(ids []string, dead map[string]bool) (abandoned int) {
	e.t.Helper()
	for _, id := range ids {
		j := e.job(id)
		if j.Status != domain.StatusCompleted {
			e.t.Fatalf("job %s ended %s (%s)", id, j.Status, j.LastError)
		}
		succeeded := 0
		for _, a := range e.attempts(id) {
			switch a.Status {
			case domain.AttemptSucceeded:
				succeeded++
			case domain.AttemptAbandoned:
				abandoned++
				if dead != nil && !dead[a.WorkerID] {
					e.t.Fatalf("job %s: attempt %d abandoned on %s, which never died", id, a.Number, a.WorkerID)
				}
			default:
				e.t.Fatalf("job %s: unexpected attempt %d status %s", id, a.Number, a.Status)
			}
		}
		if succeeded != 1 {
			e.t.Fatalf("job %s has %d successful attempts, want exactly 1", id, succeeded)
		}
	}
	return abandoned
}

// Workers keep dying while a backlog drains; the pool is topped back up
// each time, as an operator (or orchestrator) would.
func TestRepeatedCrashesUnderLoad(t *testing.T) {
	runs := newCounter()
	e := start(t, fastConfig(4, 2), reg(map[string]worker.HandlerFunc{"work": sleeper(runs, 150*time.Millisecond)}))
	ids := make([]string, 120)
	for i := range ids {
		ids[i] = e.submit(jobs.SubmitRequest{Type: "work", Priority: domain.AllPriorities[i%4].String()}).ID
	}
	dead := map[string]bool{}
	for crashes := 0; crashes < 4; {
		time.Sleep(250 * time.Millisecond)
		for _, w := range e.eng.Pool().Workers() {
			if w.Running > 0 && !w.Crashed && !w.Retiring {
				if err := e.eng.Pool().Crash(w.ID); err == nil {
					dead[w.ID] = true
					crashes++
				}
				break
			}
		}
		if err := e.eng.Pool().Resize(4); err != nil {
			t.Fatal(err)
		}
	}
	e.waitAllFinal(ids, 30*time.Second)
	abandoned := e.assertOneSuccessEach(ids, dead)
	if abandoned == 0 {
		t.Fatal("no attempt was abandoned: the crashes hit idle workers, so the test proved nothing")
	}
	reruns := 0
	for _, id := range ids {
		reruns += runs.get(id) - 1
	}
	t.Logf("%d crashes, %d abandoned attempts, %d handler re-runs, 120/120 jobs completed once", len(dead), abandoned, reruns)
	for id := range dead {
		w, err := e.db.GetWorker(context.Background(), id)
		if err != nil || w.Status != domain.WorkerOffline {
			t.Fatalf("crashed worker %s: %+v %v", id, w, err)
		}
	}
}

// The server restarts while a job is waiting out its retry backoff. The
// backoff lives in SQLite (RETRYING + run_at), so the new process honours it:
// the retry neither runs early nor is forgotten.
func TestRetryBackoffSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "backoff.db")
	var failed atomic.Bool
	first := startAt(t, path, fastConfig(1, 1), reg(map[string]worker.HandlerFunc{
		"flaky": func(context.Context, *worker.Execution) (json.RawMessage, error) {
			failed.Store(true)
			return nil, errTransient
		},
	}))
	base := int64(1500)
	j := first.submit(jobs.SubmitRequest{Type: "flaky", Retry: &jobs.RetryPolicy{Strategy: "fixed", BaseDelayMs: &base}})
	first.waitStatus(j.ID, domain.StatusRetrying, 3*time.Second)
	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	first.eng.Stop(stopCtx)
	cancel()
	first.db.Close()

	second := startAt(t, path, fastConfig(1, 1), reg(map[string]worker.HandlerFunc{"flaky": ok}))
	done := second.waitStatus(j.ID, domain.StatusCompleted, 6*time.Second)
	as := second.attempts(j.ID)
	if !failed.Load() || done.Attempts != 2 || len(as) != 2 || as[0].Status != domain.AttemptFailed || as[1].Status != domain.AttemptSucceeded {
		t.Fatalf("job %+v attempts %+v", done, as)
	}
	if gap := as[1].StartedAt.Sub(*as[0].FinishedAt); gap < 1400*time.Millisecond {
		t.Fatalf("retry ran %s after the failure, before its 1.5s backoff", gap)
	}
}

var errTransient = transientError("upstream unavailable")

type transientError string

func (e transientError) Error() string { return string(e) }

// The database stops accepting writes (a stalled disk) in the middle of a
// burst of submissions. Submissions wait rather than fail, and every job
// still runs exactly once afterwards.
func TestDatabaseStallDuringBurst(t *testing.T) {
	runs := newCounter()
	e := start(t, steadyConfig(2, 4), reg(map[string]worker.HandlerFunc{"work": sleeper(runs, 5*time.Millisecond)}))
	const stall = 800 * time.Millisecond
	stallDone := make(chan error, 1)
	go func() { stallDone <- e.db.Stall(context.Background(), stall) }()
	time.Sleep(50 * time.Millisecond) // let the stall take the write lock

	var (
		mu      sync.Mutex
		ids     []string
		slowest time.Duration
		wg      sync.WaitGroup
	)
	for g := 0; g < 10; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				t0 := time.Now()
				j, _, err := e.jobs.Submit(context.Background(), jobs.SubmitRequest{Name: "burst", Type: "work"})
				d := time.Since(t0)
				if err != nil {
					t.Errorf("submit during stall: %v", err)
					return
				}
				mu.Lock()
				ids = append(ids, j.ID)
				slowest = max(slowest, d)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if err := <-stallDone; err != nil {
		t.Fatal(err)
	}
	if len(ids) != 200 {
		t.Fatalf("accepted %d of 200", len(ids))
	}
	if slowest < stall/2 {
		t.Fatalf("slowest submission took %s: the stall never blocked anything", slowest)
	}
	e.waitAllFinal(ids, 15*time.Second)
	e.assertOneSuccessEach(ids, map[string]bool{})
	for _, id := range ids {
		if n := runs.get(id); n != 1 {
			t.Fatalf("job %s ran %d times", id, n)
		}
	}
}

// The server process dies abruptly mid-burst: every worker stops at once
// without acknowledging or releasing anything. A new process on the same
// database file recovers the stranded jobs at startup and finishes the rest.
func TestHardKillUnderLoadThenRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "killed.db")
	runs := newCounter()
	h := reg(map[string]worker.HandlerFunc{"work": sleeper(runs, 80*time.Millisecond)})
	cfg := fastConfig(2, 4)
	cfg.LeaseTTL = time.Hour // only startup recovery can free these leases
	first := startAt(t, path, cfg, h)
	ids := make([]string, 200)
	for i := range ids {
		ids[i] = first.submit(jobs.SubmitRequest{Type: "work"}).ID
	}
	// Let some work finish, then kill every worker while jobs are in flight.
	for {
		c, _ := first.db.CountByStatus(context.Background(), "")
		if c[domain.StatusCompleted] >= 40 && c[domain.StatusProcessing] > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	dead := map[string]bool{}
	for _, w := range first.eng.Pool().Workers() {
		if first.eng.Pool().Crash(w.ID) == nil {
			dead[w.ID] = true
		}
	}
	stranded, _ := first.db.CountByStatus(context.Background(), "")
	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	first.eng.Stop(stopCtx) // stops the control loops; the workers are already gone
	cancel()
	first.db.Close()
	if stranded[domain.StatusProcessing] == 0 {
		t.Fatal("no job was in flight at the kill")
	}

	second := startAt(t, path, fastConfig(2, 4), h)
	t0 := time.Now()
	second.waitAllFinal(ids, 20*time.Second)
	abandoned := second.assertOneSuccessEach(ids, dead)
	if abandoned < stranded[domain.StatusProcessing] {
		t.Fatalf("%d jobs were in flight but only %d attempts recorded as abandoned", stranded[domain.StatusProcessing], abandoned)
	}
	t.Logf("%d in flight at the kill; backlog of %d finished %s after restart", stranded[domain.StatusProcessing],
		200-stranded[domain.StatusCompleted], time.Since(t0).Round(10*time.Millisecond))
}
