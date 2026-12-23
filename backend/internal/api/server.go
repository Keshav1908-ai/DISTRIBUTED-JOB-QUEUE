// Package api exposes the REST interface under /api/v1 plus health probes.
package api

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"queueflow/internal/engine"
	"queueflow/internal/jobs"
	"queueflow/internal/queues"
	"queueflow/internal/store"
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
	Log    *slog.Logger
}

type Options struct {
	CORSOrigins     []string
	MaxPayloadBytes int
	// HandlerTypes lists the job types the workers can execute.
	HandlerTypes []string
}

type Server struct {
	store   store.Store
	jobs    *jobs.Service
	queues  *queues.Service
	engine  *engine.Engine
	log     *slog.Logger
	opts    Options
	started time.Time
	router  *gin.Engine
}

func New(d Deps, o Options) *Server {
	gin.SetMode(gin.ReleaseMode)
	s := &Server{store: d.Store, jobs: d.Jobs, queues: d.Queues, engine: d.Engine, log: d.Log, opts: o, started: time.Now()}

	r := gin.New()
	r.HandleMethodNotAllowed = true
	r.Use(requestIDMiddleware(), recovery(d.Log), accessLog(d.Log), securityHeaders(), cors(o.CORSOrigins),
		bodyLimit(int64(o.MaxPayloadBytes)+64<<10))
	r.NoRoute(func(c *gin.Context) { abort(c, http.StatusNotFound, "not_found", "route not found") })
	r.NoMethod(func(c *gin.Context) {
		abort(c, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	})

	r.GET("/health", s.health)
	r.GET("/ready", s.ready)

	v1 := r.Group("/api/v1")
	{
		v1.POST("/jobs", s.submitJob)
		v1.GET("/jobs", s.listJobs)
		v1.GET("/jobs/:id", s.getJob)
		v1.GET("/jobs/:id/events", s.jobEvents)
		v1.GET("/jobs/:id/attempts", s.jobAttempts)
		v1.POST("/jobs/:id/cancel", s.cancelJob)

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
