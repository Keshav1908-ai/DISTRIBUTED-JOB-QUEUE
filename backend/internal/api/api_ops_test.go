package api

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/handlers"
	"queueflow/internal/jobs"
	"queueflow/internal/logging"
	"queueflow/internal/queues"
	"queueflow/internal/store"
	"queueflow/internal/store/sqlite"
	"queueflow/internal/stream"
)

type opsHarness struct {
	*harness
	db  *sqlite.DB
	srv *Server
}

func newOpsHarness(t *testing.T, dbOpts sqlite.Options, opts Options, withHub bool) *opsHarness {
	t.Helper()
	db, err := sqlite.Open(context.Background(), filepath.Join(t.TempDir(), "ops.db"), dbOpts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	log := logging.Discard()
	js := jobs.NewService(db, jobs.Defaults{MaxRetries: 3, TimeoutSeconds: 60, MaxPayloadBytes: 4096}, log)
	enq := &recordingEnqueuer{}
	js.SetEnqueuer(enq)
	if opts.MaxPayloadBytes == 0 {
		opts.MaxPayloadBytes = 4096
	}
	var srv *Server
	d := Deps{Store: db, Jobs: js, Queues: queues.NewService(db, log), Log: log}
	if withHub {
		hub := stream.New(stream.Config{PollInterval: 20 * time.Millisecond, StatsInterval: 100 * time.Millisecond}, db,
			func(ctx context.Context) (any, error) { return srv.Snapshot(ctx) }, log)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		go hub.Run(ctx)
		d.Hub = hub
	}
	srv = New(d, opts)
	return &opsHarness{harness: &harness{t: t, h: srv.Handler(), enq: enq}, db: db, srv: srv}
}

// deadLetter drives a fresh job through claim → failure → DEAD_LETTER the
// way a worker would.
func (h *opsHarness) deadLetter(typ, errMsg string, as domain.AttemptStatus) string {
	h.t.Helper()
	ctx := context.Background()
	w := h.do("POST", "/api/v1/jobs", fmt.Sprintf(`{"name":"dlq-%s","type":%q,"max_retries":0}`, typ, typ))
	if w.Code != http.StatusCreated {
		h.t.Fatalf("submit: %d %s", w.Code, w.Body)
	}
	id := decode[domain.Job](h.t, w).ID
	if err := h.db.RegisterWorker(ctx, &domain.Worker{ID: "w-test", Hostname: "t", PID: os.Getpid(), Mode: "embedded", Concurrency: 4}); err != nil {
		h.t.Fatal(err)
	}
	if _, err := h.db.ClaimJob(ctx, id, store.Lease{WorkerID: "w-test", Token: "tok-" + id, TTL: time.Minute}); err != nil {
		h.t.Fatal(err)
	}
	if _, err := h.db.FinishAttempt(ctx, store.Finish{JobID: id, Token: "tok-" + id, To: domain.StatusDeadLetter,
		Attempt: as, Error: errMsg, Event: domain.Event{Component: "worker", Type: "job.dead_lettered", Message: "dead"}}); err != nil {
		h.t.Fatal(err)
	}
	return id
}

func TestDeadLetterQueueEndpoints(t *testing.T) {
	h := newOpsHarness(t, sqlite.Options{}, Options{}, false)
	timeout := h.deadLetter("export.run", "execution timed out after 3s", domain.AttemptTimedOut)
	panicked := h.deadLetter("demo.panic", "handler panic: assignment to entry in nil map", domain.AttemptFailed)
	exhausted := h.deadLetter("email.send", "SMTP 451", domain.AttemptFailed)

	w := h.do("GET", "/api/v1/dlq", "")
	type dlqList struct {
		Jobs []struct {
			ID          string `json:"id"`
			Category    string `json:"failure_category"`
			LastAttempt *struct {
				Status string `json:"status"`
			} `json:"last_attempt"`
		}
		Total int
	}
	list := decode[dlqList](t, w)
	if w.Code != 200 || list.Total != 3 || len(list.Jobs) != 3 {
		t.Fatalf("dlq list: %d %s", w.Code, w.Body)
	}
	cats := map[string]string{}
	for _, j := range list.Jobs {
		cats[j.ID] = j.Category
		if j.LastAttempt == nil {
			t.Fatalf("missing last attempt for %s", j.ID)
		}
	}
	if cats[timeout] != "timeout" || cats[panicked] != "panic" || cats[exhausted] != "retries_exhausted" {
		t.Fatalf("categories: %v", cats)
	}
	if l := decode[dlqList](t, h.do("GET", "/api/v1/dlq?category=timeout", "")); len(l.Jobs) != 1 || l.Jobs[0].ID != timeout {
		t.Fatalf("category filter: %+v", l)
	}

	sum := decode[struct {
		Total      int
		ByCategory []struct{ Key string } `json:"by_category"`
	}](t, h.do("GET", "/api/v1/dlq/summary", ""))
	if sum.Total != 3 || len(sum.ByCategory) != 3 {
		t.Fatalf("summary: %+v", sum)
	}

	if w := h.do("GET", "/api/v1/dlq/"+timeout, ""); w.Code != 200 || !strings.Contains(w.Body.String(), `"attempts"`) {
		t.Fatalf("dlq get: %d %s", w.Code, w.Body)
	}

	// Retry: back to QUEUED with a fresh attempt budget, history kept.
	w = h.do("POST", "/api/v1/dlq/"+timeout+"/retry", "")
	j := decode[domain.Job](t, w)
	if w.Code != 200 || j.Status != domain.StatusQueued || j.MaxAttempts != 2 || j.Attempts != 1 {
		t.Fatalf("retry: %d %s", w.Code, w.Body)
	}
	if w := h.do("GET", "/api/v1/dlq/"+timeout, ""); w.Code != 404 {
		t.Fatalf("retried job still in DLQ: %d", w.Code)
	}
	// Retrying a QUEUED job is a conflict.
	if w := h.do("POST", "/api/v1/jobs/"+timeout+"/retry", ""); w.Code != http.StatusConflict {
		t.Fatalf("retry queued job: %d %s", w.Code, w.Body)
	}

	// Replay: a new job, the original stays in the DLQ.
	w = h.do("POST", "/api/v1/dlq/"+panicked+"/replay", "")
	rj := decode[domain.Job](t, w)
	if w.Code != http.StatusCreated || rj.ID == panicked || rj.ReplayOf != panicked || rj.Status != domain.StatusQueued {
		t.Fatalf("replay: %d %s", w.Code, w.Body)
	}

	// Bulk delete everything left in the DLQ.
	w = h.do("POST", "/api/v1/dlq/bulk", `{"action":"delete","all":true}`)
	br := decode[struct{ Succeeded, Failed int }](t, w)
	if w.Code != 200 || br.Succeeded != 2 || br.Failed != 0 {
		t.Fatalf("bulk delete: %d %s", w.Code, w.Body)
	}
	if w := h.do("GET", "/api/v1/jobs/"+exhausted, ""); w.Code != 404 {
		t.Fatalf("deleted job still readable: %d", w.Code)
	}
	if w := h.do("POST", "/api/v1/dlq/bulk", `{"action":"cancel","all":true}`); w.Code != 400 {
		t.Fatalf("dlq bulk cancel accepted: %d", w.Code)
	}
}

func TestJobOperationsAndBulk(t *testing.T) {
	h := newOpsHarness(t, sqlite.Options{}, Options{}, false)
	var ids []string
	for i := 0; i < 3; i++ {
		w := h.do("POST", "/api/v1/jobs", `{"name":"bulk","type":"email.send","delay_seconds":600}`)
		ids = append(ids, decode[domain.Job](t, w).ID)
	}
	// An active (scheduled) job cannot be deleted; it must be cancelled first.
	if w := h.do("DELETE", "/api/v1/jobs/"+ids[0], ""); w.Code != http.StatusConflict {
		t.Fatalf("delete active: %d %s", w.Code, w.Body)
	}
	body := fmt.Sprintf(`{"action":"cancel","ids":["%s","%s","job_missing"]}`, ids[0], ids[1])
	w := h.do("POST", "/api/v1/jobs/bulk", body)
	br := decode[struct {
		Succeeded, Failed int
		Results           []jobs.BulkResult
	}](t, w)
	if w.Code != 200 || br.Succeeded != 2 || br.Failed != 1 || br.Results[0].Status != "CANCELLED" {
		t.Fatalf("bulk cancel: %d %s", w.Code, w.Body)
	}
	if w := h.do("DELETE", "/api/v1/jobs/"+ids[0], ""); w.Code != http.StatusNoContent {
		t.Fatalf("delete cancelled: %d %s", w.Code, w.Body)
	}
	if w := h.do("POST", "/api/v1/jobs/"+ids[1]+"/replay", ""); w.Code != http.StatusCreated {
		t.Fatalf("replay cancelled: %d %s", w.Code, w.Body)
	}
	for _, bad := range []string{`{"action":"explode","ids":["x"]}`, `{"action":"retry","ids":[]}`, `{"action":"retry","all":true}`} {
		if w := h.do("POST", "/api/v1/jobs/bulk", bad); w.Code != 400 {
			t.Fatalf("bulk %s: %d", bad, w.Code)
		}
	}
}

func TestScheduleEndpoints(t *testing.T) {
	h := newOpsHarness(t, sqlite.Options{}, Options{}, false)
	w := h.do("POST", "/api/v1/schedules", `{"name":"daily-report","job_type":"report.generate","cron_expression":"0 9 * * mon-fri","timezone":"Europe/London","payload":{"format":"pdf"},"priority":"high"}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	sc := decode[domain.Schedule](t, w)
	if sc.NextRunAt == nil || sc.Description == "" || sc.QueueName != "default" {
		t.Fatalf("schedule: %+v", sc)
	}
	if w := h.do("POST", "/api/v1/schedules", `{"name":"bad","job_type":"x","cron_expression":"* * *"}`); w.Code != 400 ||
		decode[errBody](t, w).Error.Field != "cron_expression" {
		t.Fatalf("invalid cron: %d %s", w.Code, w.Body)
	}
	w = h.do("POST", "/api/v1/schedules/preview", `{"cron_expression":"*/10 * * * *"}`)
	pv := decode[struct {
		Description string
		NextRuns    []time.Time `json:"next_runs"`
	}](t, w)
	if w.Code != 200 || len(pv.NextRuns) != 5 || pv.NextRuns[1].Sub(pv.NextRuns[0]) != 10*time.Minute {
		t.Fatalf("preview: %d %s", w.Code, w.Body)
	}
	if w := h.do("POST", "/api/v1/schedules/"+sc.ID+"/disable", ""); w.Code != 200 || decode[domain.Schedule](t, w).Enabled {
		t.Fatalf("disable: %d %s", w.Code, w.Body)
	}
	if w := h.do("PATCH", "/api/v1/schedules/daily-report", `{"cron_expression":"@hourly","enabled":true}`); w.Code != 200 {
		t.Fatalf("patch by name: %d %s", w.Code, w.Body)
	}
	if w := h.do("POST", "/api/v1/schedules/"+sc.ID+"/trigger", ""); w.Code != http.StatusCreated {
		t.Fatalf("trigger: %d %s", w.Code, w.Body)
	}
	w = h.do("GET", "/api/v1/schedules/"+sc.ID, "")
	det := decode[struct {
		Schedule   domain.Schedule
		RecentJobs []domain.Job `json:"recent_jobs"`
		NextRuns   []time.Time  `json:"next_runs"`
	}](t, w)
	if w.Code != 200 || len(det.RecentJobs) != 1 || det.RecentJobs[0].ScheduleID != sc.ID || len(det.NextRuns) != 5 ||
		det.Schedule.CronExpression != "@hourly" {
		t.Fatalf("detail: %d %s", w.Code, w.Body)
	}
	if l := decode[struct{ Schedules []domain.Schedule }](t, h.do("GET", "/api/v1/schedules", "")); len(l.Schedules) != 1 {
		t.Fatalf("list: %+v", l)
	}
	if w := h.do("DELETE", "/api/v1/schedules/"+sc.ID, ""); w.Code != http.StatusNoContent {
		t.Fatalf("delete: %d", w.Code)
	}
}

func TestBackpressureReturns429(t *testing.T) {
	h := newOpsHarness(t, sqlite.Options{MaxPending: 2}, Options{}, false)
	for i := 0; i < 2; i++ {
		if w := h.do("POST", "/api/v1/jobs", `{"name":"a","type":"email.send"}`); w.Code != http.StatusCreated {
			t.Fatalf("submit %d: %d", i, w.Code)
		}
	}
	w := h.do("POST", "/api/v1/jobs", `{"name":"a","type":"email.send"}`)
	if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") == "" || decode[errBody](t, w).Error.Code != "backpressure" {
		t.Fatalf("backpressure: %d %s", w.Code, w.Body)
	}
	// A queue depth cap applies per queue.
	h2 := newOpsHarness(t, sqlite.Options{}, Options{}, false)
	h2.do("POST", "/api/v1/queues", `{"name":"tiny","max_depth":1}`)
	h2.do("POST", "/api/v1/jobs", `{"name":"a","type":"email.send","queue":"tiny"}`)
	if w := h2.do("POST", "/api/v1/jobs", `{"name":"a","type":"email.send","queue":"tiny"}`); w.Code != http.StatusTooManyRequests {
		t.Fatalf("queue max_depth: %d %s", w.Code, w.Body)
	}
}

func TestRateLimit(t *testing.T) {
	h := newOpsHarness(t, sqlite.Options{}, Options{RateLimit: 1, RateBurst: 3}, false)
	codes := map[int]int{}
	for i := 0; i < 6; i++ {
		codes[h.do("GET", "/api/v1/queues", "").Code]++
	}
	if codes[200] != 3 || codes[429] != 3 {
		t.Fatalf("rate limit codes: %v", codes)
	}
	w := h.do("GET", "/api/v1/queues", "")
	if w.Code != 429 || w.Header().Get("Retry-After") == "" {
		t.Fatalf("429 without Retry-After: %d", w.Code)
	}
	if w := h.do("GET", "/health", ""); w.Code != 200 {
		t.Fatalf("health must be exempt: %d", w.Code)
	}
	// Spoofing X-Forwarded-For does not buy a fresh bucket.
	if w := h.do("GET", "/api/v1/queues", "", "X-Forwarded-For", "10.9.8.7"); w.Code != 429 {
		t.Fatalf("X-Forwarded-For bypassed the rate limit: %d", w.Code)
	}
}

func TestChaosDemoAnalyticsAndMetrics(t *testing.T) {
	h := newOpsHarness(t, sqlite.Options{}, Options{}, false)
	t.Cleanup(func() { _ = handlers.SetChaos(handlers.Chaos{}) })

	if w := h.do("PUT", "/api/v1/chaos/settings", `{"extra_latency_ms":250,"failure_rate":0.3}`); w.Code != 200 {
		t.Fatalf("chaos put: %d %s", w.Code, w.Body)
	}
	if c := decode[handlers.Chaos](t, h.do("GET", "/api/v1/chaos/settings", "")); c.ExtraLatencyMs != 250 || c.FailureRate != 0.3 {
		t.Fatalf("chaos get: %+v", c)
	}
	if w := h.do("PUT", "/api/v1/chaos/settings", `{"extra_latency_ms":0,"failure_rate":1.5}`); w.Code != 400 {
		t.Fatalf("chaos validation: %d", w.Code)
	}
	if w := h.do("POST", "/api/v1/chaos/stall-db", `{"duration_ms":50}`); w.Code != http.StatusAccepted {
		t.Fatalf("stall: %d %s", w.Code, w.Body)
	}
	if w := h.do("POST", "/api/v1/chaos/stall-db", `{"duration_ms":60000}`); w.Code != 400 {
		t.Fatalf("stall cap: %d", w.Code)
	}

	if l := decode[struct{ Presets []handlers.PresetInfo }](t, h.do("GET", "/api/v1/demo/presets", "")); len(l.Presets) < 5 {
		t.Fatalf("presets: %+v", l)
	}
	w := h.do("POST", "/api/v1/demo/workload", `{"preset":"mixed","count":40}`)
	res := decode[struct{ Submitted, Rejected int }](t, w)
	if w.Code != 200 || res.Submitted != 40 || res.Rejected != 0 {
		t.Fatalf("workload: %d %s", w.Code, w.Body)
	}
	if ql := decode[struct{ Queues []domain.Queue }](t, h.do("GET", "/api/v1/queues", "")); len(ql.Queues) != 5 {
		t.Fatalf("demo queues not created: %d", len(ql.Queues))
	}
	if w := h.do("POST", "/api/v1/demo/workload", `{"preset":"nope","count":1}`); w.Code != 400 {
		t.Fatalf("unknown preset: %d", w.Code)
	}

	for _, p := range []string{"overview", "throughput", "latency", "workers", "failures", "queue-depth", "priorities"} {
		if w := h.do("GET", "/api/v1/analytics/"+p+"?range=1h", ""); w.Code != 200 {
			t.Fatalf("analytics %s: %d %s", p, w.Code, w.Body)
		}
	}
	ov := decode[struct {
		Pending int
		Current struct{ Created int }
	}](t, h.do("GET", "/api/v1/analytics/overview?range=15m", ""))
	if ov.Pending != 40 || ov.Current.Created != 40 {
		t.Fatalf("overview: %+v", ov)
	}
	if w := h.do("GET", "/api/v1/analytics/throughput?range=2y", ""); w.Code != 400 {
		t.Fatalf("bad range: %d", w.Code)
	}
	if w := h.do("GET", "/api/v1/analytics/latency?queue=nope", ""); w.Code != 400 {
		t.Fatalf("bad queue: %d", w.Code)
	}

	w = h.do("GET", "/metrics", "")
	if w.Code != 200 || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/plain") ||
		!strings.Contains(w.Body.String(), `queue_jobs_pending{queue="emails"}`) {
		t.Fatalf("metrics: %d %s", w.Code, w.Body)
	}

	// Without an engine the pool cannot be scaled or crashed.
	if w := h.do("PUT", "/api/v1/workers/scale", `{"workers":2}`); w.Code != http.StatusConflict {
		t.Fatalf("scale without pool: %d", w.Code)
	}
	if w := h.do("GET", "/api/v1/workers", ""); w.Code != 200 {
		t.Fatalf("workers: %d", w.Code)
	}
}

func TestServerSentEvents(t *testing.T) {
	h := newOpsHarness(t, sqlite.Options{}, Options{}, true)
	ts := httptest.NewServer(h.srv.Handler())
	defer ts.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", ts.URL+"/api/v1/stream", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content type %q", ct)
	}
	frames := make(chan [2]string, 64) // event name, data
	go func() {
		sc := bufio.NewScanner(resp.Body)
		var ev string
		for sc.Scan() {
			line := sc.Text()
			switch {
			case strings.HasPrefix(line, "event: "):
				ev = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
				frames <- [2]string{ev, strings.TrimPrefix(line, "data: ")}
			}
		}
		close(frames)
	}()
	next := func(name string) string {
		for {
			select {
			case f, ok := <-frames:
				if !ok {
					t.Fatalf("stream closed waiting for %q", name)
				}
				if f[0] == name {
					return f[1]
				}
			case <-ctx.Done():
				t.Fatalf("timed out waiting for %q", name)
			}
		}
	}
	if s := next("stats"); !strings.Contains(s, `"pending"`) {
		t.Fatalf("initial stats frame: %s", s)
	}
	h.do("POST", "/api/v1/jobs", `{"name":"live","type":"email.send"}`)
	for {
		if d := next("event"); strings.Contains(d, `"job.created"`) {
			break
		}
	}
}
