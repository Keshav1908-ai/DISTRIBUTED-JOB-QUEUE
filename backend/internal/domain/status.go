package domain

import "fmt"

// Status is a job lifecycle state. The set of legal transitions is defined in
// one place (transitions below) and every persistence layer is expected to
// enforce it with a compare-and-set on the current status, so the state
// machine holds even when several goroutines race on the same job.
type Status string

const (
	// StatusCreated is the transient initial state. Jobs are inserted already
	// in QUEUED or SCHEDULED inside the same transaction, but the CREATED ->
	// target edge is still validated so the state machine is the single
	// authority on what a new job may become.
	StatusCreated    Status = "CREATED"
	StatusQueued     Status = "QUEUED"
	StatusScheduled  Status = "SCHEDULED"
	StatusProcessing Status = "PROCESSING"
	// StatusRetrying means an attempt failed and the job is waiting out its
	// backoff delay before it becomes QUEUED again.
	StatusRetrying  Status = "RETRYING"
	StatusCompleted Status = "COMPLETED"
	// StatusFailed is a terminal failure for jobs that opted out of the dead
	// letter queue (dead_letter=false). It can still be retried manually.
	StatusFailed     Status = "FAILED"
	StatusCancelled  Status = "CANCELLED"
	StatusDeadLetter Status = "DEAD_LETTER"
)

// AllStatuses lists every status in lifecycle order (used for stats and UIs).
var AllStatuses = []Status{
	StatusCreated, StatusScheduled, StatusQueued, StatusProcessing, StatusRetrying,
	StatusCompleted, StatusFailed, StatusCancelled, StatusDeadLetter,
}

// transitions is the complete, closed set of legal state changes.
var transitions = map[Status][]Status{
	StatusCreated:   {StatusQueued, StatusScheduled, StatusCancelled},
	StatusScheduled: {StatusQueued, StatusCancelled},
	StatusQueued:    {StatusProcessing, StatusCancelled},
	StatusProcessing: {
		StatusCompleted,
		StatusRetrying,   // recoverable failure, attempts remain
		StatusFailed,     // attempts exhausted, DLQ disabled
		StatusDeadLetter, // attempts exhausted or unrecoverable error
		StatusCancelled,  // cooperative cancellation acknowledged by the handler
		StatusQueued,     // lease expired (worker crash) and attempts remain
	},
	StatusRetrying:   {StatusQueued, StatusCancelled, StatusDeadLetter},
	StatusFailed:     {StatusQueued}, // manual retry
	StatusDeadLetter: {StatusQueued}, // retry from the DLQ
	StatusCompleted:  {},             // terminal; replay creates a new job
	StatusCancelled:  {},             // terminal; replay creates a new job
}

// Valid reports whether s is a known status.
func (s Status) Valid() bool {
	_, ok := transitions[s]
	return ok
}

// Terminal reports whether the job will not be picked up again without an
// explicit operator action.
func (s Status) Terminal() bool {
	switch s {
	case StatusCompleted, StatusFailed, StatusCancelled, StatusDeadLetter:
		return true
	}
	return false
}

// Active reports whether the job still holds or awaits execution capacity.
func (s Status) Active() bool {
	switch s {
	case StatusQueued, StatusScheduled, StatusProcessing, StatusRetrying:
		return true
	}
	return false
}

// CanTransition reports whether from -> to is a legal edge.
func CanTransition(from, to Status) bool {
	for _, t := range transitions[from] {
		if t == to {
			return true
		}
	}
	return false
}

// SourcesOf returns every status from which `to` can be reached. Repositories
// use it to build the `WHERE status IN (...)` guard of a compare-and-set.
func SourcesOf(to Status) []Status {
	var out []Status
	for _, from := range AllStatuses {
		if CanTransition(from, to) {
			out = append(out, from)
		}
	}
	return out
}

// ValidateTransition returns an *TransitionError if from -> to is illegal.
func ValidateTransition(from, to Status) error {
	if !CanTransition(from, to) {
		return &TransitionError{From: from, To: to}
	}
	return nil
}

// TransitionError describes a rejected state change.
type TransitionError struct {
	From, To Status
}

func (e *TransitionError) Error() string {
	return fmt.Sprintf("invalid job state transition %s -> %s", e.From, e.To)
}

// Is makes errors.Is(err, ErrInvalidTransition) work.
func (e *TransitionError) Is(target error) bool { return target == ErrInvalidTransition }
