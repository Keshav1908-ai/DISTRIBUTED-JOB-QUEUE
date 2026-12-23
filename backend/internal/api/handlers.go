package api

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"queueflow/internal/domain"
	"queueflow/internal/jobs"
	"queueflow/internal/queues"
	"queueflow/internal/store"
)

// jobView adds derived fields to the stored job.
type jobView struct {
	*domain.Job
	DurationMs *int64 `json:"duration_ms,omitempty"`
}

func viewJob(j *domain.Job) jobView { return jobView{Job: j, DurationMs: j.Duration()} }

// ---- jobs ----

func (s *Server) submitJob(c *gin.Context) {
	var req jobs.SubmitRequest
	if !s.decodeJSON(c, &req) {
		return
	}
	if hk := strings.TrimSpace(c.GetHeader("Idempotency-Key")); hk != "" {
		if req.IdempotencyKey != "" && req.IdempotencyKey != hk {
			s.fail(c, domain.Invalid("idempotency_key", "differs from the Idempotency-Key header"))
			return
		}
		req.IdempotencyKey = hk
	}
	job, created, err := s.jobs.Submit(c.Request.Context(), req)
	if err != nil {
		s.fail(c, err)
		return
	}
	status := http.StatusCreated
	if !created {
		status = http.StatusOK
		c.Header("Idempotent-Replayed", "true")
	}
	c.Header("Location", "/api/v1/jobs/"+job.ID)
	c.JSON(status, viewJob(job))
}

func (s *Server) listJobs(c *gin.Context) {
	f, err := s.jobFilter(c.Request.Context(), c)
	if err != nil {
		s.fail(c, err)
		return
	}
	page, err := s.jobs.List(c.Request.Context(), f)
	if err != nil {
		s.fail(c, err)
		return
	}
	views := make([]jobView, len(page.Jobs))
	for i := range page.Jobs {
		views[i] = viewJob(&page.Jobs[i])
	}
	c.JSON(http.StatusOK, gin.H{"jobs": views, "total": page.Total, "limit": page.Limit, "offset": page.Offset})
}

func (s *Server) jobFilter(ctx context.Context, c *gin.Context) (store.JobFilter, error) {
	var f store.JobFilter
	for _, v := range splitCSV(c.Query("status")) {
		st := domain.Status(strings.ToUpper(v))
		if !st.Valid() {
			return f, domain.Invalid("status", "unknown status %q", v)
		}
		f.Statuses = append(f.Statuses, st)
	}
	for _, v := range splitCSV(c.Query("priority")) {
		p, err := domain.ParsePriority(v)
		if err != nil {
			return f, domain.Invalid("priority", "%v", err)
		}
		f.Priorities = append(f.Priorities, p)
	}
	if qn := c.Query("queue"); qn != "" {
		q, err := s.store.GetQueue(ctx, qn)
		if err != nil {
			if errors.Is(err, domain.ErrNotFound) {
				return f, domain.Invalid("queue", "queue %q does not exist", qn)
			}
			return f, err
		}
		f.QueueID = q.ID
	}
	f.Type = c.Query("type")
	f.WorkerID = c.Query("worker")
	f.Search = c.Query("q")
	var err error
	if f.CreatedAfter, err = parseTimeParam(c, "created_after"); err != nil {
		return f, err
	}
	if f.CreatedBefore, err = parseTimeParam(c, "created_before"); err != nil {
		return f, err
	}
	if sort := c.Query("sort"); sort != "" {
		switch store.JobSort(sort) {
		case store.SortCreatedAt, store.SortUpdatedAt, store.SortPriority, store.SortStatus,
			store.SortName, store.SortAttempts, store.SortRunAt:
			f.Sort = store.JobSort(sort)
		default:
			return f, domain.Invalid("sort", "unsupported sort column %q", sort)
		}
	}
	switch strings.ToLower(c.DefaultQuery("order", "desc")) {
	case "desc":
		f.Desc = true
	case "asc":
	default:
		return f, domain.Invalid("order", "must be asc or desc")
	}
	if f.Limit, err = intParam(c, "limit", 50, 1, 500); err != nil {
		return f, err
	}
	if f.Offset, err = intParam(c, "offset", 0, 0, 1<<31-1); err != nil {
		return f, err
	}
	return f, nil
}

func (s *Server) getJob(c *gin.Context) {
	j, err := s.jobs.Get(c.Request.Context(), c.Param("id"))
	if err != nil {
		s.fail(c, err)
		return
	}
	c.JSON(http.StatusOK, viewJob(j))
}

func (s *Server) jobEvents(c *gin.Context) {
	evs, err := s.jobs.Timeline(c.Request.Context(), c.Param("id"))
	if err != nil {
		s.fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"events": evs})
}

func (s *Server) jobAttempts(c *gin.Context) {
	as, err := s.jobs.Attempts(c.Request.Context(), c.Param("id"))
	if err != nil {
		s.fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"attempts": as})
}

// cancelJob: 200 when the job is cancelled outright, 202 when a running job
// has been asked to stop (it becomes CANCELLED once its handler returns).
func (s *Server) cancelJob(c *gin.Context) {
	j, cancelled, err := s.jobs.Cancel(c.Request.Context(), c.Param("id"))
	if err != nil {
		s.fail(c, err)
		return
	}
	status := http.StatusOK
	if !cancelled {
		status = http.StatusAccepted
	}
	c.JSON(status, viewJob(j))
}

// ---- queues ----

func (s *Server) createQueue(c *gin.Context) {
	var req queues.CreateRequest
	if !s.decodeJSON(c, &req) {
		return
	}
	q, err := s.queues.Create(c.Request.Context(), req)
	if err != nil {
		s.fail(c, err)
		return
	}
	q.Stats = &domain.QueueStats{}
	c.Header("Location", "/api/v1/queues/"+q.ID)
	c.JSON(http.StatusCreated, q)
}

func (s *Server) listQueues(c *gin.Context) {
	qs, err := s.queues.List(c.Request.Context())
	if err != nil {
		s.fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"queues": qs})
}

func (s *Server) getQueue(c *gin.Context) {
	q, err := s.queues.Get(c.Request.Context(), c.Param("id"))
	if err != nil {
		s.fail(c, err)
		return
	}
	c.JSON(http.StatusOK, q)
}

func (s *Server) updateQueue(c *gin.Context) {
	var req queues.UpdateRequest
	if !s.decodeJSON(c, &req) {
		return
	}
	q, err := s.queues.Update(c.Request.Context(), c.Param("id"), req)
	if err != nil {
		s.fail(c, err)
		return
	}
	c.JSON(http.StatusOK, q)
}

func (s *Server) pauseQueue(c *gin.Context)  { s.setPaused(c, true) }
func (s *Server) resumeQueue(c *gin.Context) { s.setPaused(c, false) }

func (s *Server) setPaused(c *gin.Context, paused bool) {
	q, err := s.queues.SetPaused(c.Request.Context(), c.Param("id"), paused)
	if err != nil {
		s.fail(c, err)
		return
	}
	c.JSON(http.StatusOK, q)
}

func (s *Server) deleteQueue(c *gin.Context) {
	force, _ := strconv.ParseBool(c.Query("force"))
	if err := s.queues.Delete(c.Request.Context(), c.Param("id"), force); err != nil {
		s.fail(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

// ---- events (structured system log) ----

func (s *Server) listEvents(c *gin.Context) {
	f := store.EventFilter{
		JobID: c.Query("job_id"), WorkerID: c.Query("worker_id"), Component: c.Query("component"),
		TypePrefix: c.Query("type"), Search: c.Query("q"),
	}
	if qn := c.Query("queue"); qn != "" {
		q, err := s.store.GetQueue(c.Request.Context(), qn)
		if err != nil {
			s.fail(c, err)
			return
		}
		f.QueueID = q.ID
	}
	for _, v := range splitCSV(c.Query("severity")) {
		sev := domain.Severity(strings.ToLower(v))
		switch sev {
		case domain.SeverityDebug, domain.SeverityInfo, domain.SeverityWarn, domain.SeverityError:
			f.Severities = append(f.Severities, sev)
		default:
			s.fail(c, domain.Invalid("severity", "unknown severity %q", v))
			return
		}
	}
	var err error
	if f.Since, err = parseTimeParam(c, "since"); err != nil {
		s.fail(c, err)
		return
	}
	if f.Until, err = parseTimeParam(c, "until"); err != nil {
		s.fail(c, err)
		return
	}
	before, err := intParam(c, "before_id", 0, 0, 1<<62)
	if err != nil {
		s.fail(c, err)
		return
	}
	f.BeforeID = int64(before)
	if f.Limit, err = intParam(c, "limit", 100, 1, 1000); err != nil {
		s.fail(c, err)
		return
	}
	evs, err := s.store.ListEvents(c.Request.Context(), f)
	if err != nil {
		s.fail(c, err)
		return
	}
	resp := gin.H{"events": evs}
	if len(evs) == f.Limit {
		resp["next_before_id"] = evs[len(evs)-1].ID
	}
	c.JSON(http.StatusOK, resp)
}

// ---- system ----

func (s *Server) health(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

func (s *Server) ready(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
	defer cancel()
	if err := s.store.Ping(ctx); err != nil {
		s.log.Warn("readiness check failed", "error", err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"status": "unavailable", "checks": gin.H{"database": "down"}})
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "ready", "checks": gin.H{"database": "up"}})
}

func (s *Server) systemStatus(c *gin.Context) {
	ctx := c.Request.Context()
	dbOK := s.store.Ping(ctx) == nil
	counts, err := s.store.CountByStatus(ctx, "")
	if err != nil {
		s.fail(c, err)
		return
	}
	qs, err := s.store.ListQueues(ctx)
	if err != nil {
		s.fail(c, err)
		return
	}
	paused, total := 0, 0
	for _, q := range qs {
		if q.Status == domain.QueuePaused {
			paused++
		}
	}
	for _, n := range counts {
		total += n
	}
	status := "operational"
	if !dbOK {
		status = "degraded"
	}
	resp := gin.H{
		"status":         status,
		"version":        Version,
		"started_at":     s.started.UTC(),
		"uptime_seconds": int64(time.Since(s.started).Seconds()),
		"database":       gin.H{"engine": "sqlite", "ok": dbOK},
		"jobs":           gin.H{"total": total, "by_status": counts},
		"queues":         gin.H{"total": len(qs), "paused": paused},
	}
	if s.engine != nil {
		resp["engine"] = s.engine.Status()
	}
	resp["handler_types"] = s.opts.HandlerTypes
	c.JSON(http.StatusOK, resp)
}

// ---- param helpers ----

func splitCSV(v string) []string {
	var out []string
	for _, p := range strings.Split(v, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func intParam(c *gin.Context, name string, def, lo, hi int) (int, error) {
	v := c.Query(name)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < lo || n > hi {
		return 0, domain.Invalid(name, "must be an integer between %d and %d", lo, hi)
	}
	return n, nil
}

func parseTimeParam(c *gin.Context, name string) (*time.Time, error) {
	v := c.Query(name)
	if v == "" {
		return nil, nil
	}
	t, err := time.Parse(time.RFC3339, v)
	if err != nil {
		return nil, domain.Invalid(name, "must be an RFC 3339 timestamp")
	}
	return &t, nil
}
