package api

import (
	"errors"
	"net/http"
	"sort"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"

	"queueflow/internal/domain"
	"queueflow/internal/metrics"
	"queueflow/internal/scheduler"
	"queueflow/internal/store"
	"queueflow/internal/worker"
)

// ---- job operations ----

func (s *Server) retryJob(c *gin.Context) {
	j, err := s.jobs.Retry(c.Request.Context(), c.Param("id"))
	if err != nil {
		s.fail(c, err)
		return
	}
	c.JSON(http.StatusOK, viewJob(j))
}

// replayJob creates a new job from a finished one; the original is kept.
func (s *Server) replayJob(c *gin.Context) {
	j, err := s.jobs.Replay(c.Request.Context(), c.Param("id"))
	if err != nil {
		s.fail(c, err)
		return
	}
	c.Header("Location", "/api/v1/jobs/"+j.ID)
	c.JSON(http.StatusCreated, viewJob(j))
}

func (s *Server) deleteJob(c *gin.Context) {
	if err := s.jobs.Delete(c.Request.Context(), c.Param("id")); err != nil {
		s.fail(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

type bulkRequest struct {
	Action string   `json:"action"`
	IDs    []string `json:"ids"`
	// All selects every DLQ job (up to 1000) instead of IDs (DLQ only).
	All bool `json:"all"`
}

func (s *Server) bulkJobs(c *gin.Context) {
	var req bulkRequest
	if !s.decodeJSON(c, &req) {
		return
	}
	if req.All {
		s.fail(c, domain.Invalid("all", "only supported on /dlq/bulk"))
		return
	}
	s.runBulk(c, req)
}

func (s *Server) runBulk(c *gin.Context, req bulkRequest) {
	res, err := s.jobs.Bulk(c.Request.Context(), req.Action, req.IDs)
	if err != nil {
		s.fail(c, err)
		return
	}
	ok := 0
	for _, r := range res {
		if r.OK {
			ok++
		}
	}
	c.JSON(http.StatusOK, gin.H{"action": req.Action, "succeeded": ok, "failed": len(res) - ok, "results": res})
}

// ---- dead letter queue ----

type dlqView struct {
	jobView
	LastAttempt *domain.Attempt `json:"last_attempt,omitempty"`
	Category    string          `json:"failure_category"`
}

func (s *Server) dlqViews(c *gin.Context, js []domain.Job) ([]dlqView, error) {
	ids := make([]string, len(js))
	for i := range js {
		ids[i] = js[i].ID
	}
	last, err := s.store.LastAttempts(c.Request.Context(), ids)
	if err != nil {
		return nil, err
	}
	out := make([]dlqView, len(js))
	for i := range js {
		v := dlqView{jobView: viewJob(&js[i])}
		var as domain.AttemptStatus
		if a, ok := last[js[i].ID]; ok {
			v.LastAttempt = &a
			as = a.Status
		}
		v.Category = metrics.Classify(as, js[i].LastError, js[i].Attempts, js[i].MaxAttempts)
		out[i] = v
	}
	return out, nil
}

func (s *Server) listDLQ(c *gin.Context) {
	f, err := s.jobFilter(c.Request.Context(), c)
	if err != nil {
		s.fail(c, err)
		return
	}
	f.Statuses = []domain.Status{domain.StatusDeadLetter}
	if c.Query("sort") == "" {
		f.Sort = store.SortUpdatedAt
	}
	page, err := s.jobs.List(c.Request.Context(), f)
	if err != nil {
		s.fail(c, err)
		return
	}
	views, err := s.dlqViews(c, page.Jobs)
	if err != nil {
		s.fail(c, err)
		return
	}
	if cat := c.Query("category"); cat != "" { // post-filter on the current page
		kept := views[:0]
		for _, v := range views {
			if v.Category == cat {
				kept = append(kept, v)
			}
		}
		views = kept
	}
	c.JSON(http.StatusOK, gin.H{"jobs": views, "total": page.Total, "limit": page.Limit, "offset": page.Offset})
}

func (s *Server) dlqSummary(c *gin.Context) {
	facts, err := s.store.DeadLetterFacts(c.Request.Context(), metrics.MaxRows)
	if err != nil {
		s.fail(c, err)
		return
	}
	cat, typ, que := map[string]int{}, map[string]int{}, map[string]int{}
	names := map[string]string{}
	if qs, err := s.store.ListQueues(c.Request.Context()); err == nil {
		for _, q := range qs {
			names[q.ID] = q.Name
		}
	}
	for _, f := range facts {
		cat[metrics.Classify(f.AttemptStatus, f.LastError, f.Attempts, f.MaxAttempts)]++
		typ[f.Type]++
		n := names[f.QueueID]
		if n == "" {
			n = f.QueueID
		}
		que[n]++
	}
	c.JSON(http.StatusOK, gin.H{"total": len(facts), "by_category": countList(cat), "by_type": countList(typ),
		"by_queue": countList(que)})
}

func countList(m map[string]int) []metrics.Count {
	out := make([]metrics.Count, 0, len(m))
	for k, v := range m {
		out = append(out, metrics.Count{Key: k, Count: v})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count != out[j].Count {
			return out[i].Count > out[j].Count
		}
		return out[i].Key < out[j].Key
	})
	return out
}

func (s *Server) getDLQ(c *gin.Context) {
	j, err := s.jobs.Get(c.Request.Context(), c.Param("id"))
	if err != nil {
		s.fail(c, err)
		return
	}
	if j.Status != domain.StatusDeadLetter {
		s.fail(c, domain.ErrNotFound)
		return
	}
	views, err := s.dlqViews(c, []domain.Job{*j})
	if err != nil {
		s.fail(c, err)
		return
	}
	attempts, err := s.jobs.Attempts(c.Request.Context(), j.ID)
	if err != nil {
		s.fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"job": views[0], "attempts": attempts})
}

func (s *Server) bulkDLQ(c *gin.Context) {
	var req bulkRequest
	if !s.decodeJSON(c, &req) {
		return
	}
	if req.Action == "cancel" {
		s.fail(c, domain.Invalid("action", "must be retry, replay or delete"))
		return
	}
	if req.All {
		page, err := s.jobs.List(c.Request.Context(), store.JobFilter{Statuses: []domain.Status{domain.StatusDeadLetter}, Limit: 1000})
		if err != nil {
			s.fail(c, err)
			return
		}
		req.IDs = req.IDs[:0]
		for _, j := range page.Jobs {
			req.IDs = append(req.IDs, j.ID)
		}
		if len(req.IDs) == 0 {
			c.JSON(http.StatusOK, gin.H{"action": req.Action, "succeeded": 0, "failed": 0, "results": []any{}})
			return
		}
	}
	s.runBulk(c, req)
}

// ---- workers ----

type workerView struct {
	domain.Worker
	Utilisation float64 `json:"utilisation"`
	// Live fields from this process's pool (embedded workers only).
	Local    bool `json:"local"`
	Retiring bool `json:"retiring,omitempty"`
	Crashed  bool `json:"crashed,omitempty"`
}

func (s *Server) poolInfo() map[string]worker.WorkerInfo {
	m := map[string]worker.WorkerInfo{}
	if s.engine != nil && s.engine.Pool() != nil {
		for _, w := range s.engine.Pool().Workers() {
			m[w.ID] = w
		}
	}
	return m
}

func viewWorker(w domain.Worker, live map[string]worker.WorkerInfo) workerView {
	v := workerView{Worker: w}
	if w.Concurrency > 0 && w.Status != domain.WorkerOffline {
		v.Utilisation = float64(w.ActiveJobs) / float64(w.Concurrency)
	}
	if info, ok := live[w.ID]; ok {
		v.Local, v.Retiring, v.Crashed = true, info.Retiring, info.Crashed
	}
	return v
}

func (s *Server) listWorkers(c *gin.Context) {
	all, _ := strconv.ParseBool(c.Query("include_offline"))
	ws, err := s.store.ListWorkers(c.Request.Context(), all)
	if err != nil {
		s.fail(c, err)
		return
	}
	live := s.poolInfo()
	views := make([]workerView, len(ws))
	for i := range ws {
		views[i] = viewWorker(ws[i], live)
	}
	resp := gin.H{"workers": views}
	if s.engine != nil {
		cfg := s.engine.Config()
		resp["pool"] = gin.H{"embedded": cfg.EmbeddedWorkers, "workers": len(live), "concurrency": cfg.Concurrency}
	}
	c.JSON(http.StatusOK, resp)
}

func (s *Server) getWorker(c *gin.Context) {
	ctx := c.Request.Context()
	w, err := s.store.GetWorker(ctx, c.Param("id"))
	if err != nil {
		s.fail(c, err)
		return
	}
	page, err := s.jobs.List(ctx, store.JobFilter{WorkerID: w.ID, Statuses: []domain.Status{domain.StatusProcessing}, Limit: 100})
	if err != nil {
		s.fail(c, err)
		return
	}
	current := make([]jobView, len(page.Jobs))
	for i := range page.Jobs {
		current[i] = viewJob(&page.Jobs[i])
	}
	c.JSON(http.StatusOK, gin.H{"worker": viewWorker(*w, s.poolInfo()), "current_jobs": current})
}

func (s *Server) workerJobs(c *gin.Context) {
	limit, err := intParam(c, "limit", 50, 1, 500)
	if err != nil {
		s.fail(c, err)
		return
	}
	if _, err := s.store.GetWorker(c.Request.Context(), c.Param("id")); err != nil {
		s.fail(c, err)
		return
	}
	as, err := s.store.ListWorkerAttempts(c.Request.Context(), c.Param("id"), limit)
	if err != nil {
		s.fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"attempts": as})
}

func (s *Server) workerMetrics(c *gin.Context) {
	ctx := c.Request.Context()
	w, err := s.store.GetWorker(ctx, c.Param("id"))
	if err != nil {
		s.fail(c, err)
		return
	}
	r, err := metrics.ParseRange(c.Query("range"), time.Now())
	if err != nil {
		s.fail(c, err)
		return
	}
	samples, err := s.store.WorkerSamples(ctx, w.ID, r.From, r.To)
	if err != nil {
		s.fail(c, err)
		return
	}
	f := store.MetricsFilter{WorkerID: w.ID}
	tp, err := s.metrics.Throughput(ctx, r, f)
	if err != nil {
		s.fail(c, err)
		return
	}
	lat, err := s.metrics.Latency(ctx, r, f)
	if err != nil {
		s.fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"worker": viewWorker(*w, s.poolInfo()), "range": r.Label, "samples": samples,
		"throughput": tp, "execution": lat.Execution, "by_type": lat.ByType})
}

type scaleRequest struct {
	Workers int `json:"workers"`
}

func (s *Server) scaleWorkers(c *gin.Context) {
	var req scaleRequest
	if !s.decodeJSON(c, &req) {
		return
	}
	if s.engine == nil || s.engine.Pool() == nil {
		abort(c, http.StatusConflict, "no_embedded_pool",
			"embedded workers are disabled; scale standalone workers by starting or stopping cmd/worker processes")
		return
	}
	if err := s.engine.Pool().Resize(req.Workers); err != nil {
		s.fail(c, err)
		return
	}
	_, _ = s.store.AppendEvent(c.Request.Context(), domain.Event{Component: "api", Type: "workers.scaled",
		Message: "Embedded worker pool scaled to " + strconv.Itoa(req.Workers) + " worker(s)"})
	c.JSON(http.StatusOK, gin.H{"workers": req.Workers, "pool": s.engine.Pool().Workers()})
}

func (s *Server) crashWorker(c *gin.Context) {
	if s.engine == nil || s.engine.Pool() == nil {
		abort(c, http.StatusConflict, "no_embedded_pool", "only embedded workers can be crashed from the API")
		return
	}
	id := c.Param("id")
	if err := s.engine.Pool().Crash(id); err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			abort(c, http.StatusNotFound, "not_found", "no live embedded worker with that ID")
			return
		}
		s.fail(c, err)
		return
	}
	c.JSON(http.StatusAccepted, gin.H{"worker_id": id, "status": "crashed",
		"message": "worker stopped heartbeating; its jobs are recovered when their leases expire"})
}

// ---- schedules ----

func (s *Server) listSchedules(c *gin.Context) {
	list, err := s.schedules.List(c.Request.Context())
	if err != nil {
		s.fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"schedules": list})
}

func (s *Server) createSchedule(c *gin.Context) {
	var req scheduler.CreateRequest
	if !s.decodeJSON(c, &req) {
		return
	}
	sc, err := s.schedules.Create(c.Request.Context(), req)
	if err != nil {
		s.fail(c, err)
		return
	}
	c.Header("Location", "/api/v1/schedules/"+sc.ID)
	c.JSON(http.StatusCreated, sc)
}

func (s *Server) getSchedule(c *gin.Context) {
	ctx := c.Request.Context()
	sc, err := s.schedules.Get(ctx, c.Param("id"))
	if err != nil {
		s.fail(c, err)
		return
	}
	page, err := s.jobs.List(ctx, store.JobFilter{ScheduleID: sc.ID, Sort: store.SortCreatedAt, Desc: true, Limit: 20})
	if err != nil {
		s.fail(c, err)
		return
	}
	recent := make([]jobView, len(page.Jobs))
	for i := range page.Jobs {
		recent[i] = viewJob(&page.Jobs[i])
	}
	var next []time.Time
	if sc.Enabled {
		if p, err := s.schedules.Preview(sc.CronExpression, sc.Timezone); err == nil {
			next = p.NextRuns
		}
	}
	c.JSON(http.StatusOK, gin.H{"schedule": sc, "recent_jobs": recent, "total_jobs": page.Total, "next_runs": next})
}

func (s *Server) updateSchedule(c *gin.Context) {
	var req scheduler.UpdateRequest
	if !s.decodeJSON(c, &req) {
		return
	}
	sc, err := s.schedules.Update(c.Request.Context(), c.Param("id"), req)
	if err != nil {
		s.fail(c, err)
		return
	}
	c.JSON(http.StatusOK, sc)
}

func (s *Server) enableSchedule(c *gin.Context)  { s.setScheduleEnabled(c, true) }
func (s *Server) disableSchedule(c *gin.Context) { s.setScheduleEnabled(c, false) }

func (s *Server) setScheduleEnabled(c *gin.Context, on bool) {
	sc, err := s.schedules.SetEnabled(c.Request.Context(), c.Param("id"), on)
	if err != nil {
		s.fail(c, err)
		return
	}
	c.JSON(http.StatusOK, sc)
}

func (s *Server) deleteSchedule(c *gin.Context) {
	if err := s.schedules.Delete(c.Request.Context(), c.Param("id")); err != nil {
		s.fail(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

// triggerSchedule fires a schedule now, outside its cron cadence.
func (s *Server) triggerSchedule(c *gin.Context) {
	sc, err := s.schedules.Get(c.Request.Context(), c.Param("id"))
	if err != nil {
		s.fail(c, err)
		return
	}
	j, err := s.jobs.SubmitScheduled(c.Request.Context(), sc, time.Now())
	if err != nil {
		s.fail(c, err)
		return
	}
	c.JSON(http.StatusCreated, viewJob(j))
}

type previewRequest struct {
	CronExpression string `json:"cron_expression"`
	Timezone       string `json:"timezone"`
}

func (s *Server) previewSchedule(c *gin.Context) {
	var req previewRequest
	if !s.decodeJSON(c, &req) {
		return
	}
	p, err := s.schedules.Preview(req.CronExpression, req.Timezone)
	if err != nil {
		s.fail(c, err)
		return
	}
	c.JSON(http.StatusOK, p)
}
