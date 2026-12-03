// Package worker is the runtime that leases jobs from taskq and runs
// registered handlers with per-queue concurrency, heartbeats, panic recovery
// and graceful shutdown.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/synthetics/go-taskq/pkg/backoff"
	"github.com/synthetics/go-taskq/pkg/taskq"
)

// Backend is the queue the worker leases from. *store.Store implements it.
type Backend interface {
	Dequeue(ctx context.Context, queue, owner string, limit int, ttl time.Duration) ([]taskq.Job, error)
	Heartbeat(ctx context.Context, owner string, ids []int64, ttl time.Duration) ([]int64, error)
	Complete(ctx context.Context, l taskq.Lease, result json.RawMessage) error
	Fail(ctx context.Context, l taskq.Lease, msg string, retryIn time.Duration, permanent bool) (taskq.FailOutcome, error)
}

// Config controls a Worker. Zero values get sensible defaults.
type Config struct {
	// ID identifies this worker in leases. Defaults to hostname-pid-random.
	ID string
	// Queues maps queue name to the maximum number of jobs run at once.
	Queues map[string]int
	// LeaseTTL is how long a lease lasts without a heartbeat.
	LeaseTTL time.Duration
	// HeartbeatInterval defaults to LeaseTTL/3 so two heartbeats can be lost
	// before the lease expires.
	HeartbeatInterval time.Duration
	// PollInterval is the idle wait between empty dequeues (jittered ±20%).
	PollInterval time.Duration
	// ShutdownGrace is how long running jobs may finish after Run's context
	// ends before their contexts are cancelled.
	ShutdownGrace time.Duration
	// JobTimeout bounds a single attempt. Zero means no limit.
	JobTimeout time.Duration
	Backoff    backoff.Policy
	Logger     *slog.Logger
	Metrics    *Metrics
}

func (c *Config) setDefaults() {
	if c.ID == "" {
		host, _ := os.Hostname()
		c.ID = fmt.Sprintf("%s-%d-%06x", host, os.Getpid(), rand.Uint32()&0xffffff) //nolint:gosec // uniqueness suffix, not a secret
	}
	if c.LeaseTTL <= 0 {
		c.LeaseTTL = 30 * time.Second
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = c.LeaseTTL / 3
	}
	if c.PollInterval <= 0 {
		c.PollInterval = time.Second
	}
	if c.ShutdownGrace <= 0 {
		c.ShutdownGrace = 30 * time.Second
	}
	if c.Backoff.Base <= 0 {
		c.Backoff = backoff.Default
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
}

// Worker runs handlers for leased jobs.
type Worker struct {
	cfg      Config
	backend  Backend
	log      *slog.Logger
	mu       sync.Mutex
	handlers map[string]Handler
	running  map[int64]*inflight
	started  bool
}

type inflight struct {
	cancel context.CancelCauseFunc
	// leaseDeadline is when the lease expires if no further heartbeat succeeds.
	leaseDeadline time.Time
}

// New builds a worker. Register handlers before calling Run.
func New(backend Backend, cfg Config) (*Worker, error) {
	cfg.setDefaults()
	if len(cfg.Queues) == 0 {
		return nil, errors.New("worker: at least one queue is required")
	}
	for q, n := range cfg.Queues {
		if !taskq.ValidName(q) {
			return nil, fmt.Errorf("worker: invalid queue name %q", q)
		}
		if n < 1 {
			return nil, fmt.Errorf("worker: queue %q concurrency must be >= 1, got %d", q, n)
		}
	}
	if cfg.HeartbeatInterval >= cfg.LeaseTTL {
		return nil, fmt.Errorf("worker: heartbeat interval %s must be shorter than lease TTL %s", cfg.HeartbeatInterval, cfg.LeaseTTL)
	}
	return &Worker{
		cfg:      cfg,
		backend:  backend,
		log:      cfg.Logger.With("worker_id", cfg.ID),
		handlers: map[string]Handler{},
		running:  map[int64]*inflight{},
	}, nil
}

// ID returns the lease owner name this worker uses.
func (w *Worker) ID() string { return w.cfg.ID }

// Register adds a handler for a job kind. It panics on duplicates or after
// Run has started, both of which are programming errors.
func (w *Worker) Register(kind string, h Handler) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started {
		panic("worker: Register called after Run")
	}
	if _, dup := w.handlers[kind]; dup {
		panic(fmt.Sprintf("worker: handler for kind %q registered twice", kind))
	}
	w.handlers[kind] = h
}

// RegisterFunc is Register for a plain function.
func (w *Worker) RegisterFunc(kind string, f func(ctx context.Context, job *Job) error) {
	w.Register(kind, HandlerFunc(f))
}

// Run processes jobs until ctx is cancelled, then drains: it stops leasing,
// lets running jobs finish for up to ShutdownGrace, cancels the rest, and
// returns once every job has been reported.
func (w *Worker) Run(ctx context.Context) error {
	w.mu.Lock()
	if w.started {
		w.mu.Unlock()
		return errors.New("worker: Run called twice")
	}
	w.started = true
	w.mu.Unlock()

	// Handlers run under jobBase rather than ctx so that a shutdown signal
	// starts the grace period instead of interrupting work immediately.
	jobBase, hardStop := context.WithCancelCause(context.WithoutCancel(ctx))
	defer hardStop(ErrShutdown)

	var jobs sync.WaitGroup
	var loops sync.WaitGroup
	for queue, n := range w.cfg.Queues {
		loops.Go(func() { w.fetchLoop(ctx, jobBase, queue, n, &jobs) })
	}
	hbCtx, stopHB := context.WithCancel(context.WithoutCancel(ctx))
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		w.heartbeatLoop(hbCtx)
	}()
	w.log.Info("worker started", "queues", w.cfg.Queues)

	<-ctx.Done()
	loops.Wait()
	w.log.Info("worker draining", "in_flight", w.inFlight(), "grace", w.cfg.ShutdownGrace.String())

	drained := make(chan struct{})
	go func() {
		jobs.Wait()
		close(drained)
	}()
	select {
	case <-drained:
	case <-time.After(w.cfg.ShutdownGrace):
		w.log.Warn("shutdown grace expired, cancelling running jobs", "in_flight", w.inFlight())
		hardStop(ErrShutdown)
		<-drained
	}
	stopHB()
	<-hbDone
	w.log.Info("worker stopped")
	return nil
}

func (w *Worker) inFlight() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.running)
}

func (w *Worker) fetchLoop(ctx, jobBase context.Context, queue string, concurrency int, jobs *sync.WaitGroup) {
	slots := make(chan struct{}, concurrency)
	for range concurrency {
		slots <- struct{}{}
	}
	log := w.log.With("queue", queue)
	for {
		// Block until at least one slot is free, then take every free slot.
		select {
		case <-ctx.Done():
			return
		case <-slots:
		}
		free := 1
	grab:
		for free < concurrency {
			select {
			case <-slots:
				free++
			default:
				break grab
			}
		}

		// Not cancelled by shutdown: aborting mid-statement could lease jobs
		// we never see, leaving them stuck until their leases expire.
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		batch, err := w.backend.Dequeue(dctx, queue, w.cfg.ID, free, w.cfg.LeaseTTL)
		cancel()
		if err != nil {
			log.Error("dequeue failed", "err", err)
			w.cfg.Metrics.dequeueError(queue)
		}
		for range free - len(batch) {
			slots <- struct{}{}
		}
		for _, j := range batch {
			jobs.Go(func() {
				defer func() { slots <- struct{}{} }()
				w.execute(jobBase, j)
			})
		}
		if len(batch) < free {
			// Queue drained or erroring: wait before polling again.
			select {
			case <-ctx.Done():
				return
			case <-time.After(jitter(w.cfg.PollInterval)):
			}
		}
	}
}

func jitter(d time.Duration) time.Duration {
	return time.Duration(float64(d) * (0.8 + 0.4*rand.Float64())) //nolint:gosec // poll jitter, not a secret
}

func (w *Worker) heartbeatLoop(ctx context.Context) {
	t := time.NewTicker(w.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			w.heartbeat(ctx)
		}
	}
}

func (w *Worker) heartbeat(ctx context.Context) {
	w.mu.Lock()
	ids := make([]int64, 0, len(w.running))
	for id := range w.running {
		ids = append(ids, id)
	}
	w.mu.Unlock()
	if len(ids) == 0 {
		return
	}
	sent := time.Now()
	alive, err := w.backend.Heartbeat(ctx, w.cfg.ID, ids, w.cfg.LeaseTTL)
	if err != nil {
		w.log.Error("heartbeat failed", "err", err, "jobs", len(ids))
		w.cfg.Metrics.heartbeatError()
		// Once our lease has surely expired the server may hand the job to
		// another worker, so stop running it here to avoid parallel execution.
		now := time.Now()
		w.mu.Lock()
		for id, f := range w.running {
			if now.After(f.leaseDeadline) {
				w.log.Warn("lease expired without heartbeat, cancelling job", "job_id", id)
				f.cancel(ErrJobCancelled)
			}
		}
		w.mu.Unlock()
		return
	}
	ok := make(map[int64]bool, len(alive))
	for _, id := range alive {
		ok[id] = true
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, id := range ids {
		f, still := w.running[id]
		if !still {
			continue
		}
		if ok[id] {
			f.leaseDeadline = sent.Add(w.cfg.LeaseTTL)
		} else {
			w.log.Info("job lease gone (cancelled or reclaimed), stopping it", "job_id", id)
			f.cancel(ErrJobCancelled)
		}
	}
}

func (w *Worker) execute(base context.Context, tj taskq.Job) {
	ctx, cancel := context.WithCancelCause(base)
	defer cancel(nil)
	if w.cfg.JobTimeout > 0 {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeoutCause(ctx, w.cfg.JobTimeout, fmt.Errorf("job exceeded timeout %s", w.cfg.JobTimeout))
		defer stop()
	}
	w.mu.Lock()
	w.running[tj.ID] = &inflight{cancel: cancel, leaseDeadline: time.Now().Add(w.cfg.LeaseTTL)}
	handler := w.handlers[tj.Kind]
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		delete(w.running, tj.ID)
		w.mu.Unlock()
	}()

	log := w.log.With("job_id", tj.ID, "queue", tj.Queue, "kind", tj.Kind, "attempt", tj.Attempts)
	lease := taskq.Lease{JobID: tj.ID, Owner: w.cfg.ID, Attempt: tj.Attempts}
	m := w.cfg.Metrics
	m.started(tj)
	start := time.Now()

	job := &Job{Job: tj}
	var err error
	if handler == nil {
		// Not permanent: during a rolling deploy another worker may know this kind.
		err = fmt.Errorf("no handler registered for kind %q", tj.Kind)
	} else {
		err = w.safeHandle(ctx, handler, job)
	}
	elapsed := time.Since(start)
	m.stopped(tj, elapsed)
	if err == nil && ctx.Err() != nil {
		// A handler that ignored cancellation and returned nil still lost
		// its lease or hit the timeout; do not report success for it.
		err = context.Cause(ctx)
	}

	// Report with a context that survives shutdown so outcomes are not lost.
	rctx, rcancel := context.WithTimeout(context.WithoutCancel(base), 10*time.Second)
	defer rcancel()

	if err == nil {
		if cerr := w.backend.Complete(rctx, lease, job.result); cerr != nil {
			w.reportError(log, tj, cerr, "complete")
			return
		}
		m.outcome(tj, outcomeSucceeded)
		log.Info("job succeeded", "duration_ms", elapsed.Milliseconds())
		return
	}

	if errors.Is(context.Cause(ctx), ErrJobCancelled) {
		// Someone else owns the outcome now; reporting would only hit ErrLeaseLost.
		m.outcome(tj, outcomeLeaseLost)
		log.Info("job stopped after cancellation or lease loss", "duration_ms", elapsed.Milliseconds())
		return
	}

	delay, custom := retryDelay(err)
	if !custom {
		delay = w.cfg.Backoff.Delay(tj.Attempts)
	}
	if errors.Is(context.Cause(ctx), ErrShutdown) {
		delay = 0
	}
	out, ferr := w.backend.Fail(rctx, lease, truncate(err.Error(), 4000), delay, IsPermanent(err))
	if ferr != nil {
		w.reportError(log, tj, ferr, "fail")
		return
	}
	if out.State == taskq.StateDead {
		m.outcome(tj, outcomeDead)
		log.Error("job dead", "err", err, "duration_ms", elapsed.Milliseconds(), "permanent", IsPermanent(err))
		return
	}
	m.outcome(tj, outcomeRetried)
	log.Warn("job failed, will retry", "err", err, "duration_ms", elapsed.Milliseconds(), "retry_at", out.RunAt)
}

func (w *Worker) reportError(log *slog.Logger, tj taskq.Job, err error, op string) {
	if errors.Is(err, taskq.ErrLeaseLost) {
		w.cfg.Metrics.outcome(tj, outcomeLeaseLost)
		log.Warn("lease lost before " + op + "; result discarded")
		return
	}
	w.cfg.Metrics.outcome(tj, outcomeReportError)
	// The lease will expire and the job will be reclaimed and retried.
	log.Error("could not record job outcome", "op", op, "err", err)
}

func (w *Worker) safeHandle(ctx context.Context, h Handler, job *Job) (err error) {
	defer func() {
		if r := recover(); r != nil {
			w.cfg.Metrics.panicked(job.Job)
			w.log.Error("handler panicked", "job_id", job.ID, "kind", job.Kind, "panic", r)
			err = fmt.Errorf("panic: %v\n%s", r, debug.Stack())
		}
	}()
	return h.Handle(ctx, job)
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	// Cutting mid-rune would make Postgres reject the text as invalid UTF-8.
	return strings.ToValidUTF8(s[:n], "") + "…"
}
