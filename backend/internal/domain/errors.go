package domain

import (
	"errors"
	"fmt"
)

var (
	ErrNotFound = errors.New("not found")
	// ErrConflict means a compare-and-set lost: the row was not in a state
	// that allows the requested change.
	ErrConflict          = errors.New("conflict")
	ErrInvalidTransition = errors.New("invalid state transition")
	// ErrIdempotencyMismatch: the idempotency key was reused with a different
	// request body.
	ErrIdempotencyMismatch = errors.New("idempotency key reused with a different request")
	ErrQueueNotEmpty       = errors.New("queue has active jobs")
	// ErrLeaseLost means a fenced write was rejected: the caller's lease token
	// no longer owns the job (it expired and the job was recovered, or the job
	// was finished by someone else).
	ErrLeaseLost = errors.New("lease lost")
	ErrProtected = errors.New("resource is protected")
	// ErrBackpressure: admission control rejected new work (queue or system
	// is at its configured depth limit).
	ErrBackpressure = errors.New("backpressure: too many pending jobs")
)

// ValidationError is returned for bad client input. Field is the JSON field.
type ValidationError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

func (e *ValidationError) Error() string {
	if e.Field == "" {
		return e.Message
	}
	return fmt.Sprintf("%s: %s", e.Field, e.Message)
}

// Invalid is a shorthand constructor.
func Invalid(field, format string, args ...any) error {
	return &ValidationError{Field: field, Message: fmt.Sprintf(format, args...)}
}

// ConflictError carries the state that caused a CAS to lose.
type ConflictError struct {
	Resource string
	ID       string
	Current  string
	Reason   string
}

func (e *ConflictError) Error() string {
	msg := fmt.Sprintf("%s %s is %s", e.Resource, e.ID, e.Current)
	if e.Reason != "" {
		msg += ": " + e.Reason
	}
	return msg
}

func (e *ConflictError) Is(target error) bool { return target == ErrConflict }
