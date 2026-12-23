package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"

	"queueflow/internal/domain"
	"queueflow/internal/handlers"
	"queueflow/internal/metrics"
	"queueflow/internal/queues"
	"queueflow/internal/store"
)

// ---- analytics ----

func (s *Server) analyticsRange(c *gin.Context) (metrics.Range, store.MetricsFilter, bool) {
	r, err := metrics.ParseRange(c.Query("range"), time.Now())
	if err != nil {
		s.fail(c, err)
		return r, store.MetricsFilter{}, false
	}
	f := store.MetricsFilter{Type: c.Query("type"), WorkerID: c.Query("worker")}
	if qn := c.Query("queue"); qn != "" {
		q, err := s.store.GetQueue(c.Request.Context(), qn)
		if err != nil {
			s.fail(c, domain.Invalid("queue", "queue %q does not exist", qn))
			return r, f, false
		}
		f.QueueID = q.ID
	}
	return r, f, true
}

func respond[T any](s *Server, c *gin.Context, v T, err error) {
	if err != nil {
		s.fail(c, err)
		return
	}
	c.JSON(http.StatusOK, v)
}

func (s *Server) analyticsOverview(c *gin.Context) {
	if r, _, ok := s.analyticsRange(c); ok {
		v, err := s.metrics.Overview(c.Request.Context(), r)
		respond(s, c, v, err)
	}
}

func (s *Server) analyticsThroughput(c *gin.Context) {
	if r, f, ok := s.analyticsRange(c); ok {
		v, err := s.metrics.Throughput(c.Request.Context(), r, f)
		respond(s, c, v, err)
	}
}

func (s *Server) analyticsLatency(c *gin.Context) {
	if r, f, ok := s.analyticsRange(c); ok {
		v, err := s.metrics.Latency(c.Request.Context(), r, f)
		respond(s, c, v, err)
	}
}

func (s *Server) analyticsWorkers(c *gin.Context) {
	if r, _, ok := s.analyticsRange(c); ok {
		v, err := s.metrics.Workers(c.Request.Context(), r)
		respond(s, c, v, err)
	}
}

func (s *Server) analyticsFailures(c *gin.Context) {
	if r, f, ok := s.analyticsRange(c); ok {
		v, err := s.metrics.Failures(c.Request.Context(), r, f)
		respond(s, c, v, err)
	}
}

func (s *Server) analyticsQueueDepth(c *gin.Context) {
	if r, f, ok := s.analyticsRange(c); ok {
		v, err := s.metrics.QueueDepth(c.Request.Context(), r, f.QueueID)
		respond(s, c, v, err)
	}
}

func (s *Server) analyticsPriorities(c *gin.Context) {
	if r, _, ok := s.analyticsRange(c); ok {
		v, err := s.metrics.Priorities(c.Request.Context(), r)
		respond(s, c, v, err)
	}
}

func (s *Server) prometheus(c *gin.Context) {
	body, err := s.metrics.Prometheus(c.Request.Context())
	if err != nil {
		s.fail(c, err)
		return
	}
	c.Data(http.StatusOK, "text/plain; version=0.0.4; charset=utf-8", body)
}

// ---- live stream (SSE) ----

// stream serves Server-Sent Events: "event" frames carry system events
// (with id = event ID, so EventSource resumes via Last-Event-ID), "stats"
// frames carry a dashboard snapshot every few seconds.
func (s *Server) stream(c *gin.Context) {
	if s.hub == nil {
		abort(c, http.StatusServiceUnavailable, "stream_unavailable", "live stream is not enabled")
		return
	}
	last, _ := strconv.ParseInt(c.GetHeader("Last-Event-ID"), 10, 64)
	if last == 0 {
		last, _ = strconv.ParseInt(c.Query("last_event_id"), 10, 64)
	}
	sub, backlog, err := s.hub.Subscribe(c.Request.Context(), last)
	if err != nil {
		s.fail(c, err)
		return
	}
	defer s.hub.Unsubscribe(sub)

	w := c.Writer
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	// retry: tells EventSource how fast to reconnect.
	fmt.Fprint(w, "retry: 2000\n\n")
	for _, m := range backlog {
		writeSSE(w, m.ID, m.Event, m.Data)
	}
	if snap, err := s.Snapshot(c.Request.Context()); err == nil {
		writeJSONSSE(w, "stats", snap)
	}
	w.Flush()

	ping := time.NewTicker(15 * time.Second)
	defer ping.Stop()
	for {
		select {
		case <-c.Request.Context().Done():
			return
		case <-sub.Done:
			return // too slow: the client reconnects and backfills
		case <-ping.C:
			fmt.Fprint(w, ": ping\n\n")
		case m := <-sub.C:
			writeSSE(w, m.ID, m.Event, m.Data)
		}
		w.Flush()
	}
}

func writeSSE(w gin.ResponseWriter, id int64, event string, data []byte) {
	if id > 0 {
		fmt.Fprintf(w, "id: %d\n", id)
	}
	// data is single-line JSON, so one data: line is enough.
	fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, data)
}

func writeJSONSSE(w gin.ResponseWriter, event string, v any) {
	b, err := jsonMarshal(v)
	if err == nil {
		writeSSE(w, 0, event, b)
	}
}

// Snapshot is the "stats" SSE payload: everything the dashboard header and
// overview cards need, cheap to compute (no attempt scans).
func (s *Server) Snapshot(ctx context.Context) (any, error) {
	counts, err := s.store.CountByStatus(ctx, "")
	if err != nil {
		return nil, err
	}
	qstats, err := s.store.QueueStats(ctx)
	if err != nil {
		return nil, err
	}
	ws, err := s.store.ListWorkers(ctx, false)
	if err != nil {
		return nil, err
	}
	var live, busy, slots, slotsBusy, degraded int
	for _, w := range ws {
		if w.Status == domain.WorkerOffline {
			continue
		}
		live++
		slots += w.Concurrency
		slotsBusy += w.ActiveJobs
		if w.ActiveJobs > 0 {
			busy++
		}
		if w.Status == domain.WorkerDegraded {
			degraded++
		}
	}
	pending := counts[domain.StatusQueued] + counts[domain.StatusScheduled] + counts[domain.StatusRetrying]
	snap := map[string]any{
		"time":    time.Now().UTC(),
		"counts":  counts,
		"pending": pending,
		"queues":  qstats,
		"workers": map[string]int{"live": live, "busy": busy, "degraded": degraded, "slots": slots, "slots_busy": slotsBusy},
		"chaos":   handlers.GetChaos(),
	}
	if s.engine != nil {
		d := s.engine.Dispatcher().Stats()
		snap["dispatcher"] = map[string]int{"buffered": d.Buffered, "in_flight": d.InFlight}
	}
	return snap, nil
}

// ---- chaos & demo ----

func (s *Server) getChaos(c *gin.Context) { c.JSON(http.StatusOK, handlers.GetChaos()) }

func (s *Server) putChaos(c *gin.Context) {
	var req handlers.Chaos
	if !s.decodeJSON(c, &req) {
		return
	}
	if err := handlers.SetChaos(req); err != nil {
		s.fail(c, domain.Invalid("chaos", "%v", err))
		return
	}
	_, _ = s.store.AppendEvent(c.Request.Context(), domain.Event{Severity: domain.SeverityWarn, Component: "chaos",
		Type: "chaos.updated", Message: fmt.Sprintf("Chaos settings: +%dms latency, %.0f%% injected failures",
			req.ExtraLatencyMs, req.FailureRate*100)})
	c.JSON(http.StatusOK, handlers.GetChaos())
}

type staller interface {
	Stall(ctx context.Context, d time.Duration) error
}

type stallRequest struct {
	DurationMs int `json:"duration_ms"`
}

// stallDB holds the SQLite writer lock for a while (in the background), so
// the dashboard can show writes stalling, then recovering.
func (s *Server) stallDB(c *gin.Context) {
	var req stallRequest
	if !s.decodeJSON(c, &req) {
		return
	}
	st, ok := s.store.(staller)
	if !ok {
		abort(c, http.StatusNotImplemented, "not_supported", "this store cannot be stalled")
		return
	}
	d := time.Duration(req.DurationMs) * time.Millisecond
	if d <= 0 || d > 15*time.Second {
		s.fail(c, domain.Invalid("duration_ms", "must be between 1 and 15000"))
		return
	}
	_, _ = s.store.AppendEvent(c.Request.Context(), domain.Event{Severity: domain.SeverityWarn, Component: "chaos",
		Type: "chaos.db_stall", Message: fmt.Sprintf("Database writer stalled for %s", d)})
	go func() {
		if err := st.Stall(context.Background(), d); err != nil {
			s.log.Warn("db stall failed", "error", err)
		}
	}()
	c.JSON(http.StatusAccepted, gin.H{"stalled_for_ms": req.DurationMs})
}

func (s *Server) demoPresets(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"presets": handlers.Presets()})
}

// demoWorkload submits a preset batch through the normal submit path (same
// validation, idempotency and backpressure as API clients).
func (s *Server) demoWorkload(c *gin.Context) {
	var req handlers.WorkloadRequest
	if !s.decodeJSON(c, &req) {
		return
	}
	ctx := c.Request.Context()
	batch, err := handlers.Build(req, int(s.demoSeq.Add(1))*10000)
	if err != nil {
		s.fail(c, domain.Invalid("workload", "%v", err))
		return
	}
	if req.Queue == "" {
		if err := s.ensureDemoQueues(ctx); err != nil {
			s.fail(c, err)
			return
		}
	}
	start := time.Now()
	submitted, rejected := 0, 0
	var firstErr string
	backpressure := false
	for _, r := range batch {
		if _, _, err := s.jobs.Submit(ctx, r); err != nil {
			rejected++
			if firstErr == "" {
				firstErr = err.Error()
			}
			if errors.Is(err, domain.ErrBackpressure) {
				backpressure = true
				rejected += len(batch) - submitted - rejected
				break
			}
			continue
		}
		submitted++
	}
	_, _ = s.store.AppendEvent(ctx, domain.Event{Component: "demo", Type: "demo.workload",
		Message: fmt.Sprintf("Demo workload %q: %d job(s) submitted, %d rejected", req.Preset, submitted, rejected)})
	resp := gin.H{"preset": req.Preset, "submitted": submitted, "rejected": rejected,
		"duration_ms": time.Since(start).Milliseconds(), "backpressure": backpressure}
	if firstErr != "" {
		resp["first_error"] = firstErr
	}
	c.JSON(http.StatusOK, resp)
}

func (s *Server) ensureDemoQueues(ctx context.Context) error {
	for _, q := range handlers.DemoQueues {
		if _, err := s.store.GetQueue(ctx, q.Name); err == nil {
			continue
		} else if !errors.Is(err, domain.ErrNotFound) {
			return err
		}
		conc := q.Concurrency
		_, err := s.queues.Create(ctx, queues.CreateRequest{Name: q.Name, Description: q.Description,
			PriorityPolicy: q.Policy, MaxConcurrency: &conc})
		var ce *domain.ConflictError
		if err != nil && !errors.As(err, &ce) && !errors.Is(err, domain.ErrConflict) {
			return err
		}
	}
	return nil
}
