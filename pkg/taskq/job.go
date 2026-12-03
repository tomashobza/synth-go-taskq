// Package taskq holds the domain types shared by the taskq server, the worker
// runtime, and the HTTP client.
package taskq

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"
)

// State is the lifecycle state of a job.
type State string

// Job states. A job that failed but still has attempts left goes back to
// StatePending with a future RunAt, so "retrying" is not a separate state.
const (
	StatePending   State = "pending"
	StateRunning   State = "running"
	StateSucceeded State = "succeeded"
	StateCancelled State = "cancelled"
	StateDead      State = "dead"
)

// AllStates lists every state in lifecycle order.
var AllStates = []State{StatePending, StateRunning, StateSucceeded, StateCancelled, StateDead}

// Valid reports whether s is a known state.
func (s State) Valid() bool {
	for _, v := range AllStates {
		if s == v {
			return true
		}
	}
	return false
}

// Terminal reports whether a job in state s will never run again.
func (s State) Terminal() bool {
	return s == StateSucceeded || s == StateCancelled || s == StateDead
}

// Limits enforced at the API boundary.
const (
	MinPriority        = -100
	MaxPriority        = 100
	DefaultMaxAttempts = 25
	MaxMaxAttempts     = 1000
	MaxPayloadBytes    = 1 << 20
	MaxUniqueKeyLength = 255
)

// Job is a unit of work stored in the queue.
type Job struct {
	ID             int64           `json:"id"`
	Queue          string          `json:"queue"`
	Kind           string          `json:"kind"`
	Payload        json.RawMessage `json:"payload"`
	Priority       int             `json:"priority"`
	State          State           `json:"state"`
	Attempts       int             `json:"attempts"`
	MaxAttempts    int             `json:"max_attempts"`
	UniqueKey      *string         `json:"unique_key,omitempty"`
	RunAt          time.Time       `json:"run_at"`
	LeaseOwner     *string         `json:"lease_owner,omitempty"`
	LeaseExpiresAt *time.Time      `json:"lease_expires_at,omitempty"`
	LastError      *string         `json:"last_error,omitempty"`
	Errors         []AttemptError  `json:"errors"`
	Result         json.RawMessage `json:"result,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
	StartedAt      *time.Time      `json:"started_at,omitempty"`
	FinishedAt     *time.Time      `json:"finished_at,omitempty"`
}

// AttemptError records why a single attempt failed.
type AttemptError struct {
	Attempt int       `json:"attempt"`
	Error   string    `json:"error"`
	At      time.Time `json:"at"`
}

// EnqueueRequest describes a job to add to a queue.
type EnqueueRequest struct {
	Queue       string          `json:"queue"`
	Kind        string          `json:"kind"`
	Payload     json.RawMessage `json:"payload,omitempty"`
	Priority    int             `json:"priority,omitempty"`
	RunAt       *time.Time      `json:"run_at,omitempty"`
	UniqueKey   string          `json:"unique_key,omitempty"`
	MaxAttempts int             `json:"max_attempts,omitempty"`
}

// EnqueueResult is returned from an enqueue. Duplicate is true when an active
// job with the same unique key already existed and was returned instead.
type EnqueueResult struct {
	Job       Job  `json:"job"`
	Duplicate bool `json:"duplicate"`
}

var nameRE = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,127}$`)

// ValidName reports whether s is usable as a queue, kind, or schedule name.
func ValidName(s string) bool { return nameRE.MatchString(s) }

// ValidationError is returned when a request fails validation.
type ValidationError struct {
	Field   string
	Message string
}

func (e *ValidationError) Error() string { return fmt.Sprintf("%s: %s", e.Field, e.Message) }

// Normalize validates the request and fills defaults in place.
func (r *EnqueueRequest) Normalize() error {
	if !ValidName(r.Queue) {
		return &ValidationError{"queue", "must match " + nameRE.String()}
	}
	if !ValidName(r.Kind) {
		return &ValidationError{"kind", "must match " + nameRE.String()}
	}
	if r.Priority < MinPriority || r.Priority > MaxPriority {
		return &ValidationError{"priority", fmt.Sprintf("must be between %d and %d", MinPriority, MaxPriority)}
	}
	if r.MaxAttempts == 0 {
		r.MaxAttempts = DefaultMaxAttempts
	}
	if r.MaxAttempts < 1 || r.MaxAttempts > MaxMaxAttempts {
		return &ValidationError{"max_attempts", fmt.Sprintf("must be between 1 and %d", MaxMaxAttempts)}
	}
	if len(r.UniqueKey) > MaxUniqueKeyLength {
		return &ValidationError{"unique_key", fmt.Sprintf("must be at most %d bytes", MaxUniqueKeyLength)}
	}
	if len(r.Payload) == 0 {
		r.Payload = json.RawMessage("{}")
	}
	if len(r.Payload) > MaxPayloadBytes {
		return &ValidationError{"payload", fmt.Sprintf("must be at most %d bytes", MaxPayloadBytes)}
	}
	if !json.Valid(r.Payload) {
		return &ValidationError{"payload", "must be valid JSON"}
	}
	return nil
}

// Sentinel errors shared by the store, API, and client.
var (
	ErrNotFound  = errors.New("not found")
	ErrLeaseLost = errors.New("lease lost")
	ErrConflict  = errors.New("conflict")
)

// QueueStats summarizes one queue.
type QueueStats struct {
	Queue  string        `json:"queue"`
	Paused bool          `json:"paused"`
	Counts map[State]int `json:"counts"`
	// OldestPendingAge is how long the oldest runnable job has waited, in seconds.
	OldestPendingAge float64 `json:"oldest_pending_age_seconds"`
}

// ListFilter narrows a job listing. BeforeID is an exclusive cursor; results
// are ordered newest first.
type ListFilter struct {
	Queue    string
	Kind     string
	State    State
	BeforeID int64
	Limit    int
}

// JobList is a page of jobs plus the cursor for the next page (0 when done).
type JobList struct {
	Jobs       []Job `json:"jobs"`
	NextCursor int64 `json:"next_cursor,omitempty"`
}

// CronSchedule is a periodic job definition.
type CronSchedule struct {
	Name        string          `json:"name"`
	Spec        string          `json:"spec"`
	Queue       string          `json:"queue"`
	Kind        string          `json:"kind"`
	Payload     json.RawMessage `json:"payload"`
	Priority    int             `json:"priority"`
	MaxAttempts int             `json:"max_attempts"`
	Enabled     bool            `json:"enabled"`
	NextRunAt   *time.Time      `json:"next_run_at,omitempty"`
	LastRunAt   *time.Time      `json:"last_run_at,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
}

// Lease identifies one attempt of a job held by one worker. Completing or
// failing with a stale lease returns ErrLeaseLost.
type Lease struct {
	JobID   int64
	Owner   string
	Attempt int
}

// FailOutcome reports where a failed job went: back to pending, or dead.
type FailOutcome struct {
	State State
	RunAt time.Time
}

// CronInput is the body for creating or replacing a schedule. Enabled
// defaults to true when omitted.
type CronInput struct {
	Spec        string          `json:"spec"`
	Queue       string          `json:"queue"`
	Kind        string          `json:"kind"`
	Payload     json.RawMessage `json:"payload,omitempty"`
	Priority    int             `json:"priority,omitempty"`
	MaxAttempts int             `json:"max_attempts,omitempty"`
	Enabled     *bool           `json:"enabled,omitempty"`
}
