// Package api exposes the REST interface under /api/v1 plus health probes.
package api

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"

	"queueflow/internal/engine"
	"queueflow/internal/jobs"
	"queueflow/internal/metrics"
	"queueflow/internal/queue"
	"queueflow/internal/queues"
	"queueflow/internal/scheduler"
	"queueflow/internal/store"
	"queueflow/internal/stream"
)

// Version is reported by /system/status; overridden at build time with
// -ldflags "-X queueflow/internal/api.Version=...".
var Version = "0.1.0-dev"

type Deps struct {
	Store  store.Store
	Jobs   *jobs.Service
	Queues *queues.Service
	// Engine is optional (nil in API-only tests).
	Engine *engine.Engine
	// Schedules and Metrics default to store-backed instances when nil.
	Schedules *scheduler.Service
	Metrics   metrics.MetricsCollector
	// Hub is optional; /stream answers 503 without it.
	Hub *stream.Hub
	Log *slog.Logger
}

type Options struct {
	CORSOrigins     []string
	MaxPayloadBytes int
	// HandlerTypes lists the job types the workers can execute.
	HandlerTypes []string
	// RateLimit is the per-client request rate (req/s); 0 disables it.
	RateLimit float64
	RateBurst int
	// UIDir is the built dashboard (frontend/dist); empty or missing = API only.
	UIDir string
}

type Server struct {
	store     store.Store
	jobs      *jobs.Service
	queues    *queues.Service
	engine    *engine.Engine
	schedules *scheduler.Service
	metrics   metrics.MetricsCollector
	hub       *stream.Hub
	demoSeq   atomic.Int64
	log       *slog.Logger
	opts      Options
	started   time.Time
	router    *gin.Engine
}

func New(d Deps, o Options) *Server {
	gin.SetMode(gin.ReleaseMode)
	s := &Server{store: d.Store, jobs: d.Jobs, queues: d.Queues, engine: d.Engine, schedules: d.Schedules,
		metrics: d.Metrics, hub: d.Hub, log: d.Log, opts: o, started: time.Now()}
	if s.schedules == nil {
		s.schedules = scheduler.NewService(d.Store, o.MaxPayloadBytes, d.Log)
	}
	if s.metrics == nil {
		var disp func() queue.Stats
		if d.Engine != nil {
			disp = d.Engine.Dispatcher().Stats
		}
		s.metrics = metrics.New(d.Store, disp)
	}

	r := gin.New()
	r.HandleMethodNotAllowed = true
	// Client IPs come from the socket, never from X-Forwarded-For: the API
	// is not deployed behind a proxy, and trusting the header would let
	// clients evade the rate limiter by spoofing it.
	_ = r.SetTrustedProxies(nil)
	r.Use(requestIDMiddleware(), recovery(d.Log), accessLog(d.Log), securityHeaders(), cors(o.CORSOrigins),
		bodyLimit(int64(o.MaxPayloadBytes)+64<<10), rateLimit(o.RateLimit, o.RateBurst))
	ui := uiHandler(o.UIDir)
	r.NoRoute(func(c *gin.Context) {
		if ui != nil && ui(c) {
			return
		}
		abort(c, http.StatusNotFound, "not_found", "route not found")
	})
	r.NoMethod(func(c *gin.Context) {
		abort(c, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	})

	r.GET("/health", s.health)
	r.GET("/ready", s.ready)
	r.GET("/metrics", s.prometheus)
	r.GET("/api/openapi.json", s.openapiJSON)
	r.GET("/api/openapi.yaml", s.openapiYAML)

	v1 := r.Group("/api/v1")
	{
		v1.POST("/jobs", s.submitJob)
		v1.GET("/jobs", s.listJobs)
		v1.GET("/jobs/:id", s.getJob)
		v1.GET("/jobs/:id/events", s.jobEvents)
		v1.GET("/jobs/:id/attempts", s.jobAttempts)
		v1.POST("/jobs/:id/cancel", s.cancelJob)
		v1.POST("/jobs/:id/retry", s.retryJob)
		v1.POST("/jobs/:id/replay", s.replayJob)
		v1.DELETE("/jobs/:id", s.deleteJob)
		v1.POST("/jobs/bulk", s.bulkJobs)

		v1.GET("/dlq", s.listDLQ)
		v1.GET("/dlq/summary", s.dlqSummary)
		v1.GET("/dlq/:id", s.getDLQ)
		v1.POST("/dlq/:id/retry", s.retryJob)
		v1.POST("/dlq/:id/replay", s.replayJob)
		v1.DELETE("/dlq/:id", s.deleteJob)
		v1.POST("/dlq/bulk", s.bulkDLQ)

		v1.GET("/workers", s.listWorkers)
		v1.PUT("/workers/scale", s.scaleWorkers)
		v1.GET("/workers/:id", s.getWorker)
		v1.GET("/workers/:id/jobs", s.workerJobs)
		v1.GET("/workers/:id/metrics", s.workerMetrics)
		v1.POST("/workers/:id/crash", s.crashWorker)

		v1.GET("/schedules", s.listSchedules)
		v1.POST("/schedules", s.createSchedule)
		v1.POST("/schedules/preview", s.previewSchedule)
		v1.GET("/schedules/:id", s.getSchedule)
		v1.PATCH("/schedules/:id", s.updateSchedule)
		v1.DELETE("/schedules/:id", s.deleteSchedule)
		v1.POST("/schedules/:id/enable", s.enableSchedule)
		v1.POST("/schedules/:id/disable", s.disableSchedule)
		v1.POST("/schedules/:id/trigger", s.triggerSchedule)

		v1.GET("/analytics/overview", s.analyticsOverview)
		v1.GET("/analytics/throughput", s.analyticsThroughput)
		v1.GET("/analytics/latency", s.analyticsLatency)
		v1.GET("/analytics/workers", s.analyticsWorkers)
		v1.GET("/analytics/failures", s.analyticsFailures)
		v1.GET("/analytics/queue-depth", s.analyticsQueueDepth)
		v1.GET("/analytics/priorities", s.analyticsPriorities)

		v1.GET("/stream", s.stream)

		v1.GET("/chaos/settings", s.getChaos)
		v1.PUT("/chaos/settings", s.putChaos)
		v1.POST("/chaos/stall-db", s.stallDB)
		v1.GET("/demo/presets", s.demoPresets)
		v1.POST("/demo/workload", s.demoWorkload)

		v1.POST("/queues", s.createQueue)
		v1.GET("/queues", s.listQueues)
		v1.GET("/queues/:id", s.getQueue)
		v1.PATCH("/queues/:id", s.updateQueue)
		v1.POST("/queues/:id/pause", s.pauseQueue)
		v1.POST("/queues/:id/resume", s.resumeQueue)
		v1.DELETE("/queues/:id", s.deleteQueue)

		v1.GET("/events", s.listEvents)
		v1.GET("/system/status", s.systemStatus)
	}
	s.router = r
	return s
}

// UIEnabled reports whether the dashboard is being served.
func (s *Server) UIEnabled() bool { return uiHandler(s.opts.UIDir) != nil }

func jsonMarshal(v any) ([]byte, error) { return json.Marshal(v) }

// Handler returns the root http.Handler.
func (s *Server) Handler() http.Handler { return s.router }

// decodeJSON strictly decodes the request body into v: unknown fields and
// trailing data are rejected, oversize bodies map to 413.
func (s *Server) decodeJSON(c *gin.Context, v any) bool {
	dec := json.NewDecoder(c.Request.Body)
	dec.DisallowUnknownFields()
	err := dec.Decode(v)
	if err == nil && dec.More() {
		err = errors.New("request body must contain a single JSON object")
	}
	if err == nil {
		return true
	}
	var (
		mbe *http.MaxBytesError
		ute *json.UnmarshalTypeError
		se  *json.SyntaxError
	)
	switch {
	case errors.As(err, &mbe):
		abort(c, http.StatusRequestEntityTooLarge, "payload_too_large", "request body too large")
	case errors.Is(err, io.EOF):
		abort(c, http.StatusBadRequest, "invalid_json", "request body is empty")
	case errors.As(err, &ute):
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": apiError{Code: "validation_error",
			Field: ute.Field, Message: "has the wrong type, expected " + ute.Type.String(), RequestID: requestID(c)}})
	case errors.As(err, &se):
		abort(c, http.StatusBadRequest, "invalid_json", "malformed JSON: "+se.Error())
	case strings.HasPrefix(err.Error(), "json: unknown field "):
		field := strings.Trim(strings.TrimPrefix(err.Error(), "json: unknown field "), `"`)
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": apiError{Code: "validation_error",
			Field: field, Message: "unknown field", RequestID: requestID(c)}})
	default:
		abort(c, http.StatusBadRequest, "invalid_json", err.Error())
	}
	return false
}
