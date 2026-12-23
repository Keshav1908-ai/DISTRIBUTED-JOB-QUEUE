package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"

	"queueflow/internal/domain"
)

// apiError is the single error envelope: {"error": {...}}.
type apiError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Field   string `json:"field,omitempty"`
	// RequestID lets a user quote an error back to the server logs.
	RequestID string `json:"request_id,omitempty"`
}

func abort(c *gin.Context, status int, code, msg string) {
	c.AbortWithStatusJSON(status, gin.H{"error": apiError{Code: code, Message: msg, RequestID: requestID(c)}})
}

// fail maps domain errors to HTTP. Unknown errors are logged with detail and
// returned as an opaque 500 so internals never leak to clients.
func (s *Server) fail(c *gin.Context, err error) {
	var (
		ve *domain.ValidationError
		ce *domain.ConflictError
	)
	switch {
	case errors.As(err, &ve):
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": apiError{
			Code: "validation_error", Message: ve.Message, Field: ve.Field, RequestID: requestID(c)}})
	case errors.Is(err, domain.ErrBackpressure):
		c.Header("Retry-After", "5")
		abort(c, http.StatusTooManyRequests, "backpressure", err.Error())
	case errors.Is(err, domain.ErrNotFound):
		abort(c, http.StatusNotFound, "not_found", "resource not found")
	case errors.Is(err, domain.ErrIdempotencyMismatch):
		abort(c, http.StatusUnprocessableEntity, "idempotency_mismatch", err.Error())
	case errors.As(err, &ce):
		abort(c, http.StatusConflict, "conflict", ce.Error())
	case errors.Is(err, domain.ErrInvalidTransition):
		abort(c, http.StatusConflict, "invalid_transition", err.Error())
	case errors.Is(err, domain.ErrQueueNotEmpty):
		abort(c, http.StatusConflict, "queue_not_empty", err.Error())
	case errors.Is(err, domain.ErrProtected):
		abort(c, http.StatusForbidden, "protected", err.Error())
	case errors.Is(err, context.Canceled):
		abort(c, 499, "client_closed_request", "request cancelled")
	case errors.Is(err, context.DeadlineExceeded):
		abort(c, http.StatusGatewayTimeout, "timeout", "the operation timed out")
	default:
		s.log.Error("request failed", "request_id", requestID(c), "method", c.Request.Method,
			"path", c.FullPath(), "error", err)
		abort(c, http.StatusInternalServerError, "internal_error", "internal server error")
	}
}
