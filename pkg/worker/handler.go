package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/synthetics/go-taskq/pkg/taskq"
)

// Job is the handler's view of a leased job.
type Job struct {
	taskq.Job
	result json.RawMessage
}

// Decode unmarshals the payload into v.
func (j *Job) Decode(v any) error {
	if err := json.Unmarshal(j.Payload, v); err != nil {
		return Permanent(fmt.Errorf("decode %s payload: %w", j.Kind, err))
	}
	return nil
}

// SetResult stores v as the job's JSON result when the handler succeeds.
func (j *Job) SetResult(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	j.result = b
	return nil
}

// Result returns what SetResult stored, or nil.
func (j *Job) Result() json.RawMessage { return j.result }

// Handler processes one job. Returning nil marks it succeeded; any error
// schedules a retry unless it is wrapped with Permanent.
type Handler interface {
	Handle(ctx context.Context, job *Job) error
}

// HandlerFunc adapts a function to Handler.
type HandlerFunc func(ctx context.Context, job *Job) error

// Handle calls f.
func (f HandlerFunc) Handle(ctx context.Context, job *Job) error { return f(ctx, job) }

// ErrJobCancelled is the context cause when a job was cancelled through the
// API or its lease was taken over while running.
var ErrJobCancelled = errors.New("job cancelled or lease lost")

// ErrShutdown is the context cause when the worker's shutdown grace period ran out.
var ErrShutdown = errors.New("worker shutdown")

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

// Permanent marks err as not worth retrying; the job goes straight to dead.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err}
}

// IsPermanent reports whether err was wrapped with Permanent.
func IsPermanent(err error) bool {
	var p *permanentError
	return errors.As(err, &p)
}

type retryAfterError struct {
	err   error
	delay time.Duration
}

func (e *retryAfterError) Error() string { return e.err.Error() }
func (e *retryAfterError) Unwrap() error { return e.err }

// RetryAfter overrides the backoff policy for this failure, e.g. to honour a
// downstream Retry-After header.
func RetryAfter(err error, d time.Duration) error {
	if err == nil {
		return nil
	}
	return &retryAfterError{err: err, delay: d}
}

func retryDelay(err error) (time.Duration, bool) {
	var r *retryAfterError
	if errors.As(err, &r) {
		return r.delay, true
	}
	return 0, false
}
