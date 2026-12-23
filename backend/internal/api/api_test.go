package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"queueflow/internal/domain"
	"queueflow/internal/jobs"
	"queueflow/internal/logging"
	"queueflow/internal/queues"
	"queueflow/internal/store/sqlite"
)

type harness struct {
	t   *testing.T
	h   http.Handler
	enq *recordingEnqueuer
}

type recordingEnqueuer struct {
	mu   sync.Mutex
	jobs []string
}

func (r *recordingEnqueuer) Enqueue(j *domain.Job) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.jobs = append(r.jobs, j.ID)
}

func (r *recordingEnqueuer) Withdraw(string) {}

func newHarness(t *testing.T) *harness {
	t.Helper()
	db, err := sqlite.Open(context.Background(), filepath.Join(t.TempDir(), "api.db"), sqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	log := logging.Discard()
	js := jobs.NewService(db, jobs.Defaults{MaxRetries: 3, TimeoutSeconds: 60, MaxPayloadBytes: 4096}, log)
	enq := &recordingEnqueuer{}
	js.SetEnqueuer(enq)
	srv := New(Deps{Store: db, Jobs: js, Queues: queues.NewService(db, log), Log: log},
		Options{CORSOrigins: []string{"http://localhost:5173"}, MaxPayloadBytes: 4096})
	return &harness{t: t, h: srv.Handler(), enq: enq}
}

func (h *harness) do(method, path, body string, headers ...string) *httptest.ResponseRecorder {
	h.t.Helper()
	var r *http.Request
	if body == "" {
		r = httptest.NewRequest(method, path, nil)
	} else {
		r = httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
	}
	for i := 0; i+1 < len(headers); i += 2 {
		r.Header.Set(headers[i], headers[i+1])
	}
	w := httptest.NewRecorder()
	h.h.ServeHTTP(w, r)
	return w
}

func decode[T any](t *testing.T, w *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(w.Body.Bytes(), &v); err != nil {
		t.Fatalf("decode %q: %v", w.Body.String(), err)
	}
	return v
}

type errBody struct {
	Error struct {
		Code, Message, Field string
	}
}

func TestSubmitAndGetJob(t *testing.T) {
	h := newHarness(t)
	w := h.do("POST", "/api/v1/jobs", `{
		"name": "generate-monthly-report", "type": "report_generation",
		"payload": {"report_id": "RPT-1024", "format": "pdf", "big": 9007199254740993},
		"priority": "high", "max_retries": 3, "timeout": 120}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	j := decode[domain.Job](t, w)
	if j.Status != domain.StatusQueued || j.Priority != domain.PriorityHigh || j.MaxAttempts != 4 ||
		j.TimeoutSeconds != 120 || j.QueueName != "default" || !strings.HasPrefix(j.ID, "job_") {
		t.Fatalf("unexpected job: %+v", j)
	}
	if !strings.Contains(string(j.Payload), "9007199254740993") {
		t.Fatalf("large integer lost precision: %s", j.Payload)
	}
	if w.Header().Get("Location") != "/api/v1/jobs/"+j.ID || w.Header().Get("X-Request-ID") == "" {
		t.Fatalf("missing headers: %v", w.Header())
	}
	if len(h.enq.jobs) != 1 || h.enq.jobs[0] != j.ID {
		t.Fatalf("enqueuer not notified after commit: %v", h.enq.jobs)
	}

	w = h.do("GET", "/api/v1/jobs/"+j.ID, "")
	if w.Code != 200 || decode[domain.Job](t, w).ID != j.ID {
		t.Fatalf("get: %d %s", w.Code, w.Body)
	}

	w = h.do("GET", "/api/v1/jobs/"+j.ID+"/events", "")
	evs := decode[struct{ Events []domain.Event }](t, w).Events
	if len(evs) != 2 || evs[0].Type != "job.created" || evs[1].Type != "job.queued" {
		t.Fatalf("timeline = %+v", evs)
	}
	w = h.do("GET", "/api/v1/jobs/"+j.ID+"/attempts", "")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"attempts":[]`) {
		t.Fatalf("attempts: %d %s", w.Code, w.Body)
	}
	if w = h.do("GET", "/api/v1/jobs/job_nope", ""); w.Code != 404 {
		t.Fatalf("missing job: %d", w.Code)
	}
}

func TestSubmitValidation(t *testing.T) {
	h := newHarness(t)
	cases := []struct {
		body, field string
	}{
		{`{"type":"x"}`, "name"},
		{`{"name":"a","type":"Bad Type"}`, "type"},
		{`{"name":"a","type":"x","priority":"urgent"}`, "priority"},
		{`{"name":"a","type":"x","max_retries":99}`, "max_retries"},
		{`{"name":"a","type":"x","timeout":0}`, "timeout"},
		{`{"name":"a","type":"x","payload":[1,2]}`, "payload"},
		{`{"name":"a","type":"x","queue":"nope"}`, "queue"},
		{`{"name":"a","type":"x","delay_seconds":5,"run_at":"2030-01-01T00:00:00Z"}`, "run_at"},
		{`{"name":"a","type":"x","retry":{"strategy":"linear"}}`, "retry.strategy"},
		{`{"name":"a","type":"x","bogus":1}`, "bogus"},
		{`{"name":"a","type":"x","timeout":"soon"}`, "timeout"},
	}
	for _, c := range cases {
		w := h.do("POST", "/api/v1/jobs", c.body)
		if w.Code != 400 {
			t.Errorf("%s: status %d", c.body, w.Code)
			continue
		}
		if e := decode[errBody](t, w); e.Error.Field != c.field {
			t.Errorf("%s: field %q, want %q (%s)", c.body, e.Error.Field, c.field, e.Error.Message)
		}
	}
	if w := h.do("POST", "/api/v1/jobs", `{not json`); w.Code != 400 {
		t.Errorf("malformed json: %d", w.Code)
	}
	big := `{"name":"a","type":"x","payload":{"d":"` + strings.Repeat("x", 100<<10) + `"}}`
	if w := h.do("POST", "/api/v1/jobs", big); w.Code != 413 {
		t.Errorf("oversize body: %d %s", w.Code, w.Body)
	}
	if w := h.do("POST", "/api/v1/jobs", ""); w.Code != 400 {
		t.Errorf("empty body: %d", w.Code)
	}
	if len(h.enq.jobs) != 0 {
		t.Errorf("rejected submissions reached the dispatcher: %v", h.enq.jobs)
	}
}

func TestDelayedJobIsScheduledNotQueued(t *testing.T) {
	h := newHarness(t)
	w := h.do("POST", "/api/v1/jobs", `{"name":"later","type":"x","delay_seconds":3600}`)
	j := decode[domain.Job](t, w)
	if w.Code != 201 || j.Status != domain.StatusScheduled || time.Until(j.RunAt) < 59*time.Minute {
		t.Fatalf("delayed job: %d %+v", w.Code, j)
	}
	if len(h.enq.jobs) != 0 {
		t.Fatal("scheduled job must not be handed to the dispatcher before it is due")
	}
}

func TestIdempotentSubmission(t *testing.T) {
	h := newHarness(t)
	body := `{"name":"charge","type":"payment","payload":{"amount":100}}`
	w1 := h.do("POST", "/api/v1/jobs", body, "Idempotency-Key", "pay-1")
	w2 := h.do("POST", "/api/v1/jobs", body, "Idempotency-Key", "pay-1")
	if w1.Code != 201 || w2.Code != 200 || w2.Header().Get("Idempotent-Replayed") != "true" {
		t.Fatalf("codes %d/%d headers %v", w1.Code, w2.Code, w2.Header())
	}
	if decode[domain.Job](t, w1).ID != decode[domain.Job](t, w2).ID {
		t.Fatal("duplicate submission created a second job")
	}
	// Same key, key-order-different but equal payload: still the same request.
	w3 := h.do("POST", "/api/v1/jobs", `{"type":"payment","payload":{"amount":100},"name":"charge"}`, "Idempotency-Key", "pay-1")
	if w3.Code != 200 {
		t.Fatalf("equivalent body: %d %s", w3.Code, w3.Body)
	}
	w4 := h.do("POST", "/api/v1/jobs", `{"name":"charge","type":"payment","payload":{"amount":999}}`, "Idempotency-Key", "pay-1")
	if w4.Code != 422 || decode[errBody](t, w4).Error.Code != "idempotency_mismatch" {
		t.Fatalf("mismatched body: %d %s", w4.Code, w4.Body)
	}
	w5 := h.do("POST", "/api/v1/jobs", `{"name":"c","type":"p","idempotency_key":"a"}`, "Idempotency-Key", "b")
	if w5.Code != 400 {
		t.Fatalf("header/body key mismatch: %d", w5.Code)
	}
	if len(h.enq.jobs) != 1 {
		t.Fatalf("dispatcher notified %d times, want 1", len(h.enq.jobs))
	}
}

func TestListJobsQuery(t *testing.T) {
	h := newHarness(t)
	h.do("POST", "/api/v1/queues", `{"name":"emails"}`)
	for i, p := range []string{"low", "critical", "normal", "high", "critical"} {
		q := "default"
		if i%2 == 0 {
			q = "emails"
		}
		body, _ := json.Marshal(map[string]any{"name": "job-" + p, "type": "email.send", "priority": p, "queue": q})
		if w := h.do("POST", "/api/v1/jobs", string(body)); w.Code != 201 {
			t.Fatalf("seed: %d %s", w.Code, w.Body)
		}
	}
	type page struct {
		Jobs  []domain.Job
		Total int
	}
	p := decode[page](t, h.do("GET", "/api/v1/jobs?priority=critical", ""))
	if p.Total != 2 {
		t.Fatalf("priority filter total=%d", p.Total)
	}
	p = decode[page](t, h.do("GET", "/api/v1/jobs?queue=emails&sort=priority&order=asc", ""))
	if p.Total != 3 || p.Jobs[0].Priority != domain.PriorityCritical || p.Jobs[2].Priority != domain.PriorityLow {
		t.Fatalf("queue filter + sort: %+v", p)
	}
	p = decode[page](t, h.do("GET", "/api/v1/jobs?limit=2&offset=4", ""))
	if p.Total != 5 || len(p.Jobs) != 1 {
		t.Fatalf("paging: total=%d len=%d", p.Total, len(p.Jobs))
	}
	for _, bad := range []string{"status=NOPE", "sort=payload", "limit=0", "order=sideways", "created_after=yesterday", "queue=nope"} {
		if w := h.do("GET", "/api/v1/jobs?"+bad, ""); w.Code != 400 {
			t.Errorf("%s: %d", bad, w.Code)
		}
	}
}

func TestQueueEndpoints(t *testing.T) {
	h := newHarness(t)
	w := h.do("POST", "/api/v1/queues", `{"name":"Reports","description":"PDFs","max_concurrency":2,"priority_policy":"strict"}`)
	if w.Code != 201 {
		t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	q := decode[domain.Queue](t, w)
	if q.Name != "reports" || q.MaxConcurrency != 2 || q.PriorityPolicy != domain.PolicyStrict {
		t.Fatalf("queue: %+v", q)
	}
	if w := h.do("POST", "/api/v1/queues", `{"name":"reports"}`); w.Code != 409 {
		t.Fatalf("duplicate: %d", w.Code)
	}
	if w := h.do("POST", "/api/v1/queues", `{"name":"bad name!"}`); w.Code != 400 {
		t.Fatalf("bad name: %d", w.Code)
	}
	w = h.do("POST", "/api/v1/queues/reports/pause", "")
	if w.Code != 200 || decode[domain.Queue](t, w).Status != domain.QueuePaused {
		t.Fatalf("pause: %d %s", w.Code, w.Body)
	}
	// Submissions to a paused queue are accepted; dispatch waits.
	if w := h.do("POST", "/api/v1/jobs", `{"name":"r","type":"report","queue":"reports"}`); w.Code != 201 {
		t.Fatalf("submit to paused queue: %d", w.Code)
	}
	w = h.do("PATCH", "/api/v1/queues/"+q.ID, `{"rate_limit_per_sec": 5.5}`)
	if w.Code != 200 || decode[domain.Queue](t, w).RateLimitPerSec != 5.5 {
		t.Fatalf("patch: %d %s", w.Code, w.Body)
	}
	w = h.do("GET", "/api/v1/queues/reports", "")
	got := decode[domain.Queue](t, w)
	if got.Stats == nil || got.Stats.Pending != 1 || got.Status != domain.QueuePaused {
		t.Fatalf("get with stats: %+v", got)
	}
	if w := h.do("DELETE", "/api/v1/queues/reports", ""); w.Code != 409 {
		t.Fatalf("delete non-empty: %d", w.Code)
	}
	if w := h.do("DELETE", "/api/v1/queues/reports?force=true", ""); w.Code != 204 {
		t.Fatalf("force delete: %d %s", w.Code, w.Body)
	}
	if w := h.do("DELETE", "/api/v1/queues/default", ""); w.Code != 403 {
		t.Fatalf("delete default: %d", w.Code)
	}
	w = h.do("GET", "/api/v1/queues", "")
	if qs := decode[struct{ Queues []domain.Queue }](t, w).Queues; len(qs) != 1 || qs[0].Name != "default" {
		t.Fatalf("list after delete: %+v", qs)
	}
	w = h.do("GET", "/api/v1/events?type=queue.&limit=10", "")
	evs := decode[struct{ Events []domain.Event }](t, w).Events
	types := map[string]bool{}
	for _, e := range evs {
		types[e.Type] = true
	}
	for _, want := range []string{"queue.created", "queue.paused", "queue.updated", "queue.deleted"} {
		if !types[want] {
			t.Errorf("event log missing %s: %v", want, types)
		}
	}
}

func TestSystemEndpointsAndMiddleware(t *testing.T) {
	h := newHarness(t)
	if w := h.do("GET", "/health", ""); w.Code != 200 {
		t.Fatalf("health %d", w.Code)
	}
	if w := h.do("GET", "/ready", ""); w.Code != 200 {
		t.Fatalf("ready %d", w.Code)
	}
	h.do("POST", "/api/v1/jobs", `{"name":"a","type":"x"}`)
	w := h.do("GET", "/api/v1/system/status", "")
	st := decode[struct {
		Status string
		Jobs   struct {
			Total    int
			ByStatus map[string]int `json:"by_status"`
		}
	}](t, w)
	if st.Status != "operational" || st.Jobs.Total != 1 || st.Jobs.ByStatus["QUEUED"] != 1 {
		t.Fatalf("status: %s", w.Body)
	}
	w = h.do("OPTIONS", "/api/v1/jobs", "", "Origin", "http://localhost:5173", "Access-Control-Request-Method", "POST")
	if w.Code != 204 || w.Header().Get("Access-Control-Allow-Origin") != "http://localhost:5173" {
		t.Fatalf("cors preflight: %d %v", w.Code, w.Header())
	}
	w = h.do("GET", "/health", "", "Origin", "http://evil.example")
	if w.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatal("CORS allowed an unlisted origin")
	}
	w = h.do("GET", "/health", "", "X-Request-ID", "abc-123")
	if w.Header().Get("X-Request-ID") != "abc-123" {
		t.Fatal("request id not propagated")
	}
	w = h.do("GET", "/health", "", "X-Request-ID", "bad id\n")
	if id := w.Header().Get("X-Request-ID"); id == "" || strings.ContainsAny(id, " \n") {
		t.Fatalf("unsafe request id echoed: %q", id)
	}
	if w := h.do("GET", "/api/v1/nope", ""); w.Code != 404 {
		t.Fatalf("unknown route %d", w.Code)
	}
	if w := h.do("PUT", "/api/v1/jobs", ""); w.Code != 405 {
		t.Fatalf("wrong method %d", w.Code)
	}
}

func TestConcurrentSubmissions(t *testing.T) {
	h := newHarness(t)
	const n = 200
	var wg sync.WaitGroup
	codes := make(chan int, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			body, _ := json.Marshal(map[string]any{"name": "bulk", "type": "x", "payload": map[string]int{"i": i}})
			r := httptest.NewRequest("POST", "/api/v1/jobs", bytes.NewReader(body))
			w := httptest.NewRecorder()
			h.h.ServeHTTP(w, r)
			codes <- w.Code
		}(i)
	}
	wg.Wait()
	close(codes)
	for c := range codes {
		if c != 201 {
			t.Fatalf("concurrent submit got %d", c)
		}
	}
	w := h.do("GET", "/api/v1/jobs?limit=1", "")
	if total := decode[struct{ Total int }](t, w).Total; total != n {
		t.Fatalf("stored %d jobs, want %d", total, n)
	}
}
