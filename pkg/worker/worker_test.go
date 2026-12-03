package worker_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/synthetics/go-taskq/pkg/backoff"
	"github.com/synthetics/go-taskq/pkg/taskq"
	"github.com/synthetics/go-taskq/pkg/worker"
)

func fastConfig(queues map[string]int) worker.Config {
	return worker.Config{
		ID:                "test-worker",
		Queues:            queues,
		LeaseTTL:          300 * time.Millisecond,
		HeartbeatInterval: 50 * time.Millisecond,
		PollInterval:      10 * time.Millisecond,
		ShutdownGrace:     2 * time.Second,
		Backoff:           backoff.Policy{Base: time.Millisecond, Max: 5 * time.Millisecond, Factor: 2},
	}
}

// start runs w in the background and returns a stop function that cancels it
// and waits for Run to return.
func start(t *testing.T, w *worker.Worker) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("Run: %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Error("worker did not stop")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestNewValidatesConfig(t *testing.T) {
	b := newFake()
	cases := map[string]worker.Config{
		"no queues":        {},
		"bad concurrency":  {Queues: map[string]int{"q": 0}},
		"bad name":         {Queues: map[string]int{"bad name": 1}},
		"heartbeat >= ttl": {Queues: map[string]int{"q": 1}, LeaseTTL: time.Second, HeartbeatInterval: time.Second},
	}
	for name, cfg := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := worker.New(b, cfg); err == nil {
				t.Fatal("expected error")
			}
		})
	}
	w, err := worker.New(b, worker.Config{Queues: map[string]int{"q": 1}})
	if err != nil {
		t.Fatal(err)
	}
	if w.ID() == "" {
		t.Fatal("default ID should be generated")
	}
}

func TestRegisterPanicsOnDuplicate(t *testing.T) {
	w, _ := worker.New(newFake(), fastConfig(map[string]int{"q": 1}))
	w.RegisterFunc("k", func(context.Context, *worker.Job) error { return nil })
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	w.RegisterFunc("k", func(context.Context, *worker.Job) error { return nil })
}

func TestProcessesJobsAndStoresResult(t *testing.T) {
	b := newFake()
	ids := []int64{b.add("q", "double", `{"n":2}`, 0), b.add("q", "double", `{"n":21}`, 0)}
	w, _ := worker.New(b, fastConfig(map[string]int{"q": 2}))
	w.RegisterFunc("double", func(_ context.Context, j *worker.Job) error {
		var p struct{ N int }
		if err := j.Decode(&p); err != nil {
			return err
		}
		return j.SetResult(map[string]int{"n": p.N * 2})
	})
	start(t, w)
	waitFor(t, "jobs to succeed", func() bool {
		return b.state(ids[0]) == taskq.StateSucceeded && b.state(ids[1]) == taskq.StateSucceeded
	})
	if got := string(b.get(ids[1]).Result); got != `{"n":42}` {
		t.Fatalf("result = %s", got)
	}
}

func TestBadPayloadIsPermanent(t *testing.T) {
	b := newFake()
	id := b.add("q", "k", `[1,2]`, 5)
	w, _ := worker.New(b, fastConfig(map[string]int{"q": 1}))
	w.RegisterFunc("k", func(_ context.Context, j *worker.Job) error {
		var p struct{ N int }
		return j.Decode(&p)
	})
	start(t, w)
	waitFor(t, "dead", func() bool { return b.state(id) == taskq.StateDead })
	if calls := b.failCalls(); len(calls) != 1 || !calls[0].Permanent {
		t.Fatalf("fail calls: %+v", calls)
	}
}

func TestPerQueueConcurrencyLimit(t *testing.T) {
	b := newFake()
	for range 30 {
		b.add("slow", "k", `{}`, 0)
		b.add("fast", "k", `{}`, 0)
	}
	var cur, peak [2]atomic.Int32
	w, _ := worker.New(b, fastConfig(map[string]int{"slow": 3, "fast": 5}))
	w.RegisterFunc("k", func(_ context.Context, j *worker.Job) error {
		i := 0
		if j.Queue == "fast" {
			i = 1
		}
		n := cur[i].Add(1)
		for {
			p := peak[i].Load()
			if n <= p || peak[i].CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
		cur[i].Add(-1)
		return nil
	})
	start(t, w)
	waitFor(t, "all done", func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return len(b.completed) == 60
	})
	if peak[0].Load() != 3 || peak[1].Load() != 5 {
		t.Fatalf("peak concurrency slow=%d fast=%d, want 3 and 5", peak[0].Load(), peak[1].Load())
	}
}

func TestRetriesWithBackoffThenDead(t *testing.T) {
	b := newFake()
	id := b.add("q", "flaky", `{}`, 3)
	w, _ := worker.New(b, fastConfig(map[string]int{"q": 1}))
	w.RegisterFunc("flaky", func(context.Context, *worker.Job) error { return errBoom })
	start(t, w)
	waitFor(t, "dead", func() bool { return b.state(id) == taskq.StateDead })
	calls := b.failCalls()
	if len(calls) != 3 {
		t.Fatalf("fail calls = %d, want 3", len(calls))
	}
	for i, c := range calls {
		if c.Permanent || c.Msg != "boom" || c.RetryIn <= 0 {
			t.Fatalf("call %d: %+v", i, c)
		}
	}
}

func TestPermanentAndRetryAfter(t *testing.T) {
	b := newFake()
	perm := b.add("q", "perm", `{}`, 5)
	later := b.add("q", "later", `{}`, 5)
	w, _ := worker.New(b, fastConfig(map[string]int{"q": 2}))
	w.RegisterFunc("perm", func(context.Context, *worker.Job) error { return worker.Permanent(errBoom) })
	w.RegisterFunc("later", func(context.Context, *worker.Job) error {
		return worker.RetryAfter(errors.New("rate limited"), time.Hour)
	})
	start(t, w)
	waitFor(t, "both failed once", func() bool { return len(b.failCalls()) == 2 })
	if b.state(perm) != taskq.StateDead {
		t.Fatalf("permanent job state = %s", b.state(perm))
	}
	for _, c := range b.failCalls() {
		if c.JobID == later && (c.RetryIn != time.Hour || c.Permanent) {
			t.Fatalf("retry-after call: %+v", c)
		}
	}
	if j := b.get(later); j.State != taskq.StatePending || time.Until(j.RunAt) < 50*time.Minute {
		t.Fatalf("retry-after job: %+v", j)
	}
}

func TestPanicIsRecovered(t *testing.T) {
	b := newFake()
	bad := b.add("q", "panics", `{}`, 1)
	good := b.add("q", "ok", `{}`, 1)
	reg := prometheus.NewRegistry()
	cfg := fastConfig(map[string]int{"q": 1})
	cfg.Metrics = worker.NewMetrics(reg)
	w, _ := worker.New(b, cfg)
	w.RegisterFunc("panics", func(context.Context, *worker.Job) error { panic("kaboom") })
	w.RegisterFunc("ok", func(context.Context, *worker.Job) error { return nil })
	start(t, w)
	waitFor(t, "both handled", func() bool {
		return b.state(bad) == taskq.StateDead && b.state(good) == taskq.StateSucceeded
	})
	if msg := *b.get(bad).LastError; !strings.HasPrefix(msg, "panic: kaboom") || !strings.Contains(msg, "goroutine") {
		t.Fatalf("panic error should include message and stack: %q", msg)
	}
	if n, err := testutil.GatherAndCount(reg, "taskq_worker_handler_panics_total"); err != nil || n != 1 {
		t.Fatalf("panic metric series: %d %v", n, err)
	}
}

func TestUnknownKindIsRetriedNotKilled(t *testing.T) {
	b := newFake()
	id := b.add("q", "mystery", `{}`, 5)
	w, _ := worker.New(b, fastConfig(map[string]int{"q": 1}))
	start(t, w)
	waitFor(t, "a failure", func() bool { return len(b.failCalls()) > 0 })
	c := b.failCalls()[0]
	if c.Permanent || !strings.Contains(c.Msg, `no handler registered for kind "mystery"`) || c.JobID != id {
		t.Fatalf("fail call: %+v", c)
	}
}

func TestGracefulShutdownLetsRunningJobsFinish(t *testing.T) {
	b := newFake()
	id := b.add("q", "slow", `{}`, 1)
	started := make(chan struct{})
	w, _ := worker.New(b, fastConfig(map[string]int{"q": 1}))
	w.RegisterFunc("slow", func(ctx context.Context, _ *worker.Job) error {
		close(started)
		select {
		case <-time.After(200 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	stop := start(t, w)
	<-started
	stop()
	if st := b.state(id); st != taskq.StateSucceeded {
		t.Fatalf("job state after graceful stop = %s, want succeeded", st)
	}
}

func TestShutdownGraceExpiryCancelsJobs(t *testing.T) {
	b := newFake()
	id := b.add("q", "stuck", `{}`, 5)
	started := make(chan struct{})
	var cause atomic.Value
	cfg := fastConfig(map[string]int{"q": 1})
	cfg.ShutdownGrace = 50 * time.Millisecond
	w, _ := worker.New(b, cfg)
	w.RegisterFunc("stuck", func(ctx context.Context, _ *worker.Job) error {
		close(started)
		<-ctx.Done()
		cause.Store(context.Cause(ctx))
		return ctx.Err()
	})
	stop := start(t, w)
	<-started
	stop()
	if c, _ := cause.Load().(error); !errors.Is(c, worker.ErrShutdown) {
		t.Fatalf("cause = %v, want ErrShutdown", c)
	}
	calls := b.failCalls()
	if len(calls) != 1 || calls[0].RetryIn != 0 || b.state(id) != taskq.StatePending {
		t.Fatalf("interrupted job should be retried immediately: %+v state=%s", calls, b.state(id))
	}
}

func TestStopsWhenNoMoreJobsAreLeasedAfterShutdown(t *testing.T) {
	b := newFake()
	w, _ := worker.New(b, fastConfig(map[string]int{"q": 1}))
	w.RegisterFunc("k", func(context.Context, *worker.Job) error { return nil })
	stop := start(t, w)
	stop()
	id := b.add("q", "k", `{}`, 1)
	time.Sleep(50 * time.Millisecond)
	if b.state(id) != taskq.StatePending {
		t.Fatal("stopped worker leased a job")
	}
	if err := w.Run(context.Background()); err == nil {
		t.Fatal("second Run should fail")
	}
}

func TestCancelledJobContextIsCancelled(t *testing.T) {
	b := newFake()
	id := b.add("q", "long", `{}`, 1)
	started := make(chan struct{})
	var cause atomic.Value
	w, _ := worker.New(b, fastConfig(map[string]int{"q": 1}))
	w.RegisterFunc("long", func(ctx context.Context, _ *worker.Job) error {
		close(started)
		<-ctx.Done()
		cause.Store(context.Cause(ctx))
		return nil // ignoring cancellation must not count as success
	})
	start(t, w)
	<-started
	b.mu.Lock()
	b.dropLease[id] = true
	b.mu.Unlock()
	waitFor(t, "handler cancelled", func() bool { return cause.Load() != nil })
	if c := cause.Load().(error); !errors.Is(c, worker.ErrJobCancelled) {
		t.Fatalf("cause = %v", c)
	}
	time.Sleep(20 * time.Millisecond)
	if st := b.state(id); st != taskq.StateRunning {
		t.Fatalf("worker should not report a job it lost, state = %s", st)
	}
	if len(b.failCalls()) != 0 {
		t.Fatal("worker reported failure for lost job")
	}
}

func TestHeartbeatFailurePastLeaseCancelsJob(t *testing.T) {
	b := newFake()
	b.heartbeatErr = errors.New("db down")
	b.add("q", "long", `{}`, 1)
	var cause atomic.Value
	w, _ := worker.New(b, fastConfig(map[string]int{"q": 1}))
	w.RegisterFunc("long", func(ctx context.Context, _ *worker.Job) error {
		<-ctx.Done()
		cause.Store(context.Cause(ctx))
		return ctx.Err()
	})
	start(t, w)
	waitFor(t, "cancel after lease expiry", func() bool { return cause.Load() != nil })
	if c := cause.Load().(error); !errors.Is(c, worker.ErrJobCancelled) {
		t.Fatalf("cause = %v", c)
	}
}

func TestHeartbeatsKeepLongJobAlive(t *testing.T) {
	b := newFake()
	id := b.add("q", "long", `{}`, 1)
	w, _ := worker.New(b, fastConfig(map[string]int{"q": 1}))
	w.RegisterFunc("long", func(ctx context.Context, _ *worker.Job) error {
		// Runs past several lease TTLs; only heartbeats keep it valid.
		select {
		case <-time.After(time.Second):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	start(t, w)
	waitFor(t, "success", func() bool { return b.state(id) == taskq.StateSucceeded })
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.heartbeats < 5 {
		t.Fatalf("heartbeats = %d, expected several", b.heartbeats)
	}
}

func TestJobTimeout(t *testing.T) {
	b := newFake()
	id := b.add("q", "slow", `{}`, 1)
	cfg := fastConfig(map[string]int{"q": 1})
	cfg.JobTimeout = 30 * time.Millisecond
	w, _ := worker.New(b, cfg)
	w.RegisterFunc("slow", func(ctx context.Context, _ *worker.Job) error {
		<-ctx.Done()
		return fmt.Errorf("gave up: %w", context.Cause(ctx))
	})
	start(t, w)
	waitFor(t, "dead", func() bool { return b.state(id) == taskq.StateDead })
	if msg := *b.get(id).LastError; !strings.Contains(msg, "exceeded timeout") {
		t.Fatalf("last error = %q", msg)
	}
}

func TestMetricsCountOutcomes(t *testing.T) {
	b := newFake()
	b.add("q", "ok", `{}`, 1)
	b.add("q", "bad", `{}`, 1)
	reg := prometheus.NewRegistry()
	cfg := fastConfig(map[string]int{"q": 2})
	cfg.Metrics = worker.NewMetrics(reg)
	w, _ := worker.New(b, cfg)
	w.RegisterFunc("ok", func(context.Context, *worker.Job) error { return nil })
	w.RegisterFunc("bad", func(context.Context, *worker.Job) error { return errBoom })
	start(t, w)
	expected := `
# HELP taskq_worker_jobs_processed_total Jobs processed by outcome.
# TYPE taskq_worker_jobs_processed_total counter
taskq_worker_jobs_processed_total{kind="bad",outcome="dead",queue="q"} 1
taskq_worker_jobs_processed_total{kind="ok",outcome="succeeded",queue="q"} 1
`
	waitFor(t, "metrics", func() bool {
		return testutil.GatherAndCompare(reg, strings.NewReader(expected), "taskq_worker_jobs_processed_total") == nil
	})
	waitFor(t, "in-flight back to zero", func() bool {
		return testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP taskq_worker_jobs_in_flight Jobs currently running in this worker.
# TYPE taskq_worker_jobs_in_flight gauge
taskq_worker_jobs_in_flight{queue="q"} 0
`), "taskq_worker_jobs_in_flight") == nil
	})
}
