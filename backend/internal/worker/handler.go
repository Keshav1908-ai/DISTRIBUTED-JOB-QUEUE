// Package worker runs jobs: the handler contract, job sources (in-memory
// dispatcher or direct database polling) and the worker pool that owns
// leases, heartbeats, timeouts, cancellation and acknowledgement.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sort"
	"sync"
)

// Execution is what a handler sees of the job it runs.
//
// Delivery is at-least-once: the same job can run again after a crash or a
// lost lease. Handlers with external side effects should deduplicate with
// IdempotencyKey or JobID, e.g. pass JobID as the payment provider's
// idempotency key, or `INSERT ... ON CONFLICT DO NOTHING` keyed on it.
type Execution struct {
	JobID          string
	Name           string
	Type           string
	Queue          string
	Payload        json.RawMessage
	Attempt        int
	MaxAttempts    int
	IdempotencyKey string
	WorkerID       string
	Log            *slog.Logger
}

// Handler executes one job type. It must honour ctx: it is cancelled on
// timeout, on a cancellation request and when the lease is lost.
type Handler interface {
	Handle(ctx context.Context, ex *Execution) (json.RawMessage, error)
}

type HandlerFunc func(ctx context.Context, ex *Execution) (json.RawMessage, error)

func (f HandlerFunc) Handle(ctx context.Context, ex *Execution) (json.RawMessage, error) {
	return f(ctx, ex)
}

// Registry maps job types to handlers.
type Registry struct {
	mu sync.RWMutex
	m  map[string]Handler
}

func NewRegistry() *Registry { return &Registry{m: map[string]Handler{}} }

func (r *Registry) Register(jobType string, h Handler) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.m[jobType] = h
}

func (r *Registry) Lookup(jobType string) (Handler, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	h, ok := r.m[jobType]
	return h, ok
}

func (r *Registry) Types() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.m))
	for t := range r.m {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

// ---- error helpers ----

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

// Permanent marks err as unrecoverable: the job skips its remaining retries
// and goes straight to the dead letter queue.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

func IsPermanent(err error) bool {
	var p *permanentError
	return errors.As(err, &p)
}

type stackError struct {
	err   error
	stack string
}

func (e *stackError) Error() string { return e.err.Error() }
func (e *stackError) Unwrap() error { return e.err }

// WithStack attaches the current goroutine's stack to err so it is stored
// with the failed attempt.
func WithStack(err error) error {
	if err == nil {
		return nil
	}
	return &stackError{err: err, stack: string(debug.Stack())}
}

// StackOf returns the stack attached by WithStack (or a recovered panic).
func StackOf(err error) string {
	var s *stackError
	if errors.As(err, &s) {
		return s.stack
	}
	return ""
}

func panicError(v any) error {
	return &stackError{err: fmt.Errorf("handler panic: %v", v), stack: string(debug.Stack())}
}
