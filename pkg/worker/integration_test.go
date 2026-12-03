package worker_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/synthetics/go-taskq/internal/store"
	"github.com/synthetics/go-taskq/internal/testdb"
	"github.com/synthetics/go-taskq/pkg/taskq"
	"github.com/synthetics/go-taskq/pkg/worker"
)

// TestPostgresWorkersNoDoubleDelivery runs several workers against a real
// database and checks each job runs exactly as often as expected and never
// concurrently with itself.
func TestPostgresWorkersNoDoubleDelivery(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	ctx := context.Background()
	const jobs = 600
	flaky := map[int64]bool{}
	for i := range jobs {
		kind := "ok"
		if i%10 == 0 {
			kind = "flaky"
		}
		res, err := s.Enqueue(ctx, taskq.EnqueueRequest{Queue: "work", Kind: kind, Priority: i % 5})
		if err != nil {
			t.Fatal(err)
		}
		if kind == "flaky" {
			flaky[res.Job.ID] = true
		}
	}

	var mu sync.Mutex
	runs := map[int64]int{}
	active := map[int64]bool{}
	var overlaps atomic.Int32
	handler := func(fail bool) func(context.Context, *worker.Job) error {
		return func(_ context.Context, j *worker.Job) error {
			mu.Lock()
			if active[j.ID] {
				overlaps.Add(1)
			}
			active[j.ID] = true
			runs[j.ID]++
			mu.Unlock()
			time.Sleep(time.Millisecond)
			mu.Lock()
			delete(active, j.ID)
			mu.Unlock()
			if fail && j.Attempts == 1 {
				return errors.New("first attempt always fails")
			}
			return nil
		}
	}

	for i := range 4 {
		cfg := fastConfig(map[string]int{"work": 6})
		cfg.ID = fmt.Sprintf("pg-worker-%d", i)
		cfg.LeaseTTL = 5 * time.Second
		cfg.HeartbeatInterval = time.Second
		w, err := worker.New(s, cfg)
		if err != nil {
			t.Fatal(err)
		}
		w.RegisterFunc("ok", handler(false))
		w.RegisterFunc("flaky", handler(true))
		start(t, w)
	}

	waitForLong(t, 60*time.Second, "all jobs succeeded", func() bool {
		st, err := s.Stats(ctx, "work")
		return err == nil && st[0].Counts[taskq.StateSucceeded] == jobs
	})
	if n := overlaps.Load(); n > 0 {
		t.Fatalf("%d overlapping executions of the same job", n)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(runs) != jobs {
		t.Fatalf("ran %d distinct jobs, want %d", len(runs), jobs)
	}
	for id, n := range runs {
		want := 1
		if flaky[id] {
			want = 2
		}
		if n != want {
			t.Fatalf("job %d ran %d times, want %d", id, n, want)
		}
	}
}

func waitForLong(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// TestPostgresCrashedWorkerJobsAreReclaimed simulates a worker that leased
// jobs and died: once the leases expire, reclaim hands them to a live worker.
func TestPostgresCrashedWorkerJobsAreReclaimed(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	ctx := context.Background()
	for range 20 {
		if _, err := s.Enqueue(ctx, taskq.EnqueueRequest{Queue: "q", Kind: "k"}); err != nil {
			t.Fatal(err)
		}
	}
	leased, err := s.Dequeue(ctx, "q", "crashed-worker", 20, 200*time.Millisecond)
	if err != nil || len(leased) != 20 {
		t.Fatalf("crashed worker lease: %d %v", len(leased), err)
	}

	var ran atomic.Int32
	w, _ := worker.New(s, fastConfig(map[string]int{"q": 4}))
	w.RegisterFunc("k", func(context.Context, *worker.Job) error {
		ran.Add(1)
		return nil
	})
	start(t, w)

	reclaimCtx, stopReclaim := context.WithCancel(ctx)
	defer stopReclaim()
	go func() {
		for reclaimCtx.Err() == nil {
			_, _ = s.ReclaimExpired(reclaimCtx, 100)
			time.Sleep(50 * time.Millisecond)
		}
	}()
	waitForLong(t, 20*time.Second, "reclaimed jobs to finish", func() bool {
		st, err := s.Stats(ctx, "q")
		return err == nil && st[0].Counts[taskq.StateSucceeded] == 20
	})
	if ran.Load() != 20 {
		t.Fatalf("handler ran %d times, want 20", ran.Load())
	}
	j, _ := s.Get(ctx, leased[0].ID)
	if j.Attempts != 2 || len(j.Errors) != 1 {
		t.Fatalf("reclaimed job history: attempts=%d errors=%+v", j.Attempts, j.Errors)
	}
}

// TestPostgresCancelStopsRunningJob cancels a job through the store while a
// worker runs it and expects the handler context to be cancelled.
func TestPostgresCancelStopsRunningJob(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	ctx := context.Background()
	res, err := s.Enqueue(ctx, taskq.EnqueueRequest{Queue: "q", Kind: "long"})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	stopped := make(chan error, 1)
	w, _ := worker.New(s, fastConfig(map[string]int{"q": 1}))
	w.RegisterFunc("long", func(ctx context.Context, _ *worker.Job) error {
		close(started)
		<-ctx.Done()
		stopped <- context.Cause(ctx)
		return ctx.Err()
	})
	start(t, w)
	<-started
	if _, err := s.Cancel(ctx, res.Job.ID); err != nil {
		t.Fatal(err)
	}
	select {
	case cause := <-stopped:
		if !errors.Is(cause, worker.ErrJobCancelled) {
			t.Fatalf("cause = %v", cause)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler was not cancelled")
	}
	j, _ := s.Get(ctx, res.Job.ID)
	if j.State != taskq.StateCancelled {
		t.Fatalf("state = %s, want cancelled", j.State)
	}
}
