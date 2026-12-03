package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/synthetics/go-taskq/pkg/taskq"
)

// fakeBackend is an in-memory Backend with the same lease rules as the
// Postgres store, so worker behaviour can be tested without a database.
type fakeBackend struct {
	mu        sync.Mutex
	nextID    int64
	jobs      map[int64]*taskq.Job
	failures  []failCall
	completed []int64
	// dropLease makes Heartbeat report these ids as no longer owned.
	dropLease map[int64]bool
	// heartbeatErr, when set, is returned by every Heartbeat call.
	heartbeatErr error
	heartbeats   int
}

type failCall struct {
	JobID     int64
	Msg       string
	RetryIn   time.Duration
	Permanent bool
}

func newFake() *fakeBackend {
	return &fakeBackend{jobs: map[int64]*taskq.Job{}, dropLease: map[int64]bool{}}
}

func (f *fakeBackend) add(queue, kind string, payload string, maxAttempts int) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextID++
	if maxAttempts == 0 {
		maxAttempts = 3
	}
	f.jobs[f.nextID] = &taskq.Job{
		ID: f.nextID, Queue: queue, Kind: kind, Payload: json.RawMessage(payload),
		State: taskq.StatePending, MaxAttempts: maxAttempts, RunAt: time.Now(),
	}
	return f.nextID
}

func (f *fakeBackend) get(id int64) taskq.Job {
	f.mu.Lock()
	defer f.mu.Unlock()
	return *f.jobs[id]
}

func (f *fakeBackend) Dequeue(_ context.Context, queue, owner string, limit int, ttl time.Duration) ([]taskq.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []taskq.Job
	now := time.Now()
	for id := int64(1); id <= f.nextID && len(out) < limit; id++ {
		j := f.jobs[id]
		if j.Queue != queue || j.State != taskq.StatePending || j.RunAt.After(now) {
			continue
		}
		j.State = taskq.StateRunning
		j.Attempts++
		j.LeaseOwner = &owner
		exp := now.Add(ttl)
		j.LeaseExpiresAt = &exp
		out = append(out, *j)
	}
	return out, nil
}

func (f *fakeBackend) Heartbeat(_ context.Context, owner string, ids []int64, ttl time.Duration) ([]int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heartbeats++
	if f.heartbeatErr != nil {
		return nil, f.heartbeatErr
	}
	var alive []int64
	for _, id := range ids {
		j := f.jobs[id]
		if j.State == taskq.StateRunning && *j.LeaseOwner == owner && !f.dropLease[id] {
			exp := time.Now().Add(ttl)
			j.LeaseExpiresAt = &exp
			alive = append(alive, id)
		}
	}
	return alive, nil
}

func (f *fakeBackend) owns(l taskq.Lease) (*taskq.Job, bool) {
	j, ok := f.jobs[l.JobID]
	if !ok || j.State != taskq.StateRunning || j.LeaseOwner == nil || *j.LeaseOwner != l.Owner || j.Attempts != l.Attempt || f.dropLease[l.JobID] {
		return nil, false
	}
	return j, true
}

func (f *fakeBackend) Complete(_ context.Context, l taskq.Lease, result json.RawMessage) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.owns(l)
	if !ok {
		return taskq.ErrLeaseLost
	}
	j.State = taskq.StateSucceeded
	j.Result = result
	f.completed = append(f.completed, l.JobID)
	return nil
}

func (f *fakeBackend) Fail(_ context.Context, l taskq.Lease, msg string, retryIn time.Duration, permanent bool) (taskq.FailOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.owns(l)
	if !ok {
		return taskq.FailOutcome{}, taskq.ErrLeaseLost
	}
	f.failures = append(f.failures, failCall{l.JobID, msg, retryIn, permanent})
	j.LastError = &msg
	if permanent || j.Attempts >= j.MaxAttempts {
		j.State = taskq.StateDead
	} else {
		j.State = taskq.StatePending
		j.RunAt = time.Now().Add(retryIn)
	}
	return taskq.FailOutcome{State: j.State, RunAt: j.RunAt}, nil
}

func (f *fakeBackend) failCalls() []failCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]failCall(nil), f.failures...)
}

func (f *fakeBackend) state(id int64) taskq.State { return f.get(id).State }

var errBoom = errors.New("boom")
