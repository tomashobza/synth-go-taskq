package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/synthetics/go-taskq/internal/store"
	"github.com/synthetics/go-taskq/internal/testdb"
	"github.com/synthetics/go-taskq/pkg/taskq"
)

func setup(t *testing.T) (*store.Store, *pgxpool.Pool) {
	t.Helper()
	pool := testdb.New(t)
	return store.New(pool), pool
}

func enqueue(t *testing.T, s *store.Store, req taskq.EnqueueRequest) taskq.Job {
	t.Helper()
	res, err := s.Enqueue(context.Background(), req)
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	return res.Job
}

func dequeueOne(t *testing.T, s *store.Store, queue, owner string) taskq.Job {
	t.Helper()
	jobs, err := s.Dequeue(context.Background(), queue, owner, 1, time.Minute)
	if err != nil {
		t.Fatalf("dequeue: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("dequeue: got %d jobs, want 1", len(jobs))
	}
	return jobs[0]
}

func leaseOf(j taskq.Job) taskq.Lease {
	return taskq.Lease{JobID: j.ID, Owner: *j.LeaseOwner, Attempt: j.Attempts}
}

func TestEnqueueDefaultsAndGet(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	job := enqueue(t, s, taskq.EnqueueRequest{Queue: "default", Kind: "email.send", Payload: json.RawMessage(`{"to":"a@example.com"}`)})
	if job.State != taskq.StatePending || job.MaxAttempts != taskq.DefaultMaxAttempts || job.Attempts != 0 {
		t.Fatalf("unexpected job: %+v", job)
	}
	got, err := s.Get(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	var payload map[string]string
	if err := json.Unmarshal(got.Payload, &payload); err != nil || payload["to"] != "a@example.com" {
		t.Fatalf("payload round trip: %s (%v)", got.Payload, err)
	}
	if len(got.Errors) != 0 {
		t.Fatalf("errors = %v, want empty", got.Errors)
	}
	if _, err := s.Get(ctx, 999999); !errors.Is(err, taskq.ErrNotFound) {
		t.Fatalf("get missing: %v", err)
	}
}

func TestEnqueueValidation(t *testing.T) {
	s, _ := setup(t)
	_, err := s.Enqueue(context.Background(), taskq.EnqueueRequest{Queue: "bad queue", Kind: "x"})
	var ve *taskq.ValidationError
	if !errors.As(err, &ve) || ve.Field != "queue" {
		t.Fatalf("got %v, want queue validation error", err)
	}
}

func TestUniqueKeyDedupWhileActive(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	req := taskq.EnqueueRequest{Queue: "q", Kind: "k", UniqueKey: "order-42"}
	first, err := s.Enqueue(ctx, req)
	if err != nil || first.Duplicate {
		t.Fatalf("first enqueue: %+v %v", first, err)
	}
	second, err := s.Enqueue(ctx, req)
	if err != nil || !second.Duplicate || second.Job.ID != first.Job.ID {
		t.Fatalf("second enqueue should dedup: %+v %v", second, err)
	}
	// Same key in another queue is independent.
	other, err := s.Enqueue(ctx, taskq.EnqueueRequest{Queue: "q2", Kind: "k", UniqueKey: "order-42"})
	if err != nil || other.Duplicate {
		t.Fatalf("other queue: %+v %v", other, err)
	}
	// Still deduped while running.
	job := dequeueOne(t, s, "q", "w1")
	if dup, _ := s.Enqueue(ctx, req); !dup.Duplicate {
		t.Fatal("running job should still dedup")
	}
	// Once finished, the key is free again.
	if err := s.Complete(ctx, leaseOf(job), nil); err != nil {
		t.Fatal(err)
	}
	third, err := s.Enqueue(ctx, req)
	if err != nil || third.Duplicate || third.Job.ID == first.Job.ID {
		t.Fatalf("after completion key should be reusable: %+v %v", third, err)
	}
}

func TestDequeueOrdersByPriorityThenRunAt(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	past := time.Now().Add(-time.Hour)
	low := enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k", Priority: -5})
	highLate := enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k", Priority: 10})
	highEarly := enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k", Priority: 10, RunAt: &past})
	mid := enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k"})

	jobs, err := s.Dequeue(ctx, "q", "w", 10, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	want := []int64{highEarly.ID, highLate.ID, mid.ID, low.ID}
	if len(jobs) != len(want) {
		t.Fatalf("got %d jobs", len(jobs))
	}
	for i, j := range jobs {
		if j.ID != want[i] {
			t.Fatalf("position %d: got job %d, want %d", i, j.ID, want[i])
		}
		if j.State != taskq.StateRunning || j.Attempts != 1 || j.LeaseOwner == nil || *j.LeaseOwner != "w" {
			t.Fatalf("job not leased: %+v", j)
		}
	}
}

func TestDequeueRespectsRunAtAndQueue(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	future := time.Now().Add(time.Hour)
	enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k", RunAt: &future})
	enqueue(t, s, taskq.EnqueueRequest{Queue: "other", Kind: "k"})
	jobs, err := s.Dequeue(ctx, "q", "w", 10, time.Minute)
	if err != nil || len(jobs) != 0 {
		t.Fatalf("got %d jobs (%v), want none", len(jobs), err)
	}
}

func TestPausedQueueIsNotDequeued(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k"})
	if err := s.SetPaused(ctx, "q", true); err != nil {
		t.Fatal(err)
	}
	if jobs, _ := s.Dequeue(ctx, "q", "w", 10, time.Minute); len(jobs) != 0 {
		t.Fatalf("paused queue yielded %d jobs", len(jobs))
	}
	stats, err := s.Stats(ctx, "q")
	if err != nil || !stats[0].Paused {
		t.Fatalf("stats should show paused: %+v %v", stats, err)
	}
	if err := s.SetPaused(ctx, "q", false); err != nil {
		t.Fatal(err)
	}
	dequeueOne(t, s, "q", "w")
}

func TestFailRetriesWithBackoffThenDies(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k", MaxAttempts: 2})

	job := dequeueOne(t, s, "q", "w")
	before := time.Now()
	out, err := s.Fail(ctx, leaseOf(job), "boom 1", 30*time.Second, false)
	if err != nil {
		t.Fatal(err)
	}
	if out.State != taskq.StatePending || out.RunAt.Before(before.Add(25*time.Second)) {
		t.Fatalf("first failure should reschedule ~30s out: %+v", out)
	}
	// Not runnable until run_at.
	if jobs, _ := s.Dequeue(ctx, "q", "w", 1, time.Minute); len(jobs) != 0 {
		t.Fatal("job ran before its backoff elapsed")
	}
	makeRunnable(t, s, job.ID)

	job = dequeueOne(t, s, "q", "w")
	if job.Attempts != 2 {
		t.Fatalf("attempts = %d, want 2", job.Attempts)
	}
	out, err = s.Fail(ctx, leaseOf(job), "boom 2", time.Second, false)
	if err != nil || out.State != taskq.StateDead {
		t.Fatalf("second failure should be dead: %+v %v", out, err)
	}
	got, _ := s.Get(ctx, job.ID)
	if got.FinishedAt == nil || *got.LastError != "boom 2" || len(got.Errors) != 2 || got.Errors[0].Error != "boom 1" {
		t.Fatalf("dead job record: %+v", got)
	}
}

func makeRunnable(t *testing.T, s *store.Store, id int64) {
	t.Helper()
	// Tests cannot wait out real backoff; pull run_at into the past instead.
	if _, err := store.DBOf(s).Exec(context.Background(), `UPDATE jobs SET run_at = now() - interval '1 second' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
}

func TestPermanentFailureSkipsRetries(t *testing.T) {
	s, _ := setup(t)
	enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k", MaxAttempts: 10})
	job := dequeueOne(t, s, "q", "w")
	out, err := s.Fail(context.Background(), leaseOf(job), "bad payload", time.Second, true)
	if err != nil || out.State != taskq.StateDead {
		t.Fatalf("permanent failure: %+v %v", out, err)
	}
}

func TestStaleLeaseCannotComplete(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k"})
	job := dequeueOne(t, s, "q", "w1")
	stale := leaseOf(job)

	expireLeases(t, s)
	res, err := s.ReclaimExpired(ctx, 100)
	if err != nil || res.Retried != 1 {
		t.Fatalf("reclaim: %+v %v", res, err)
	}
	again := dequeueOne(t, s, "q", "w2")
	if again.ID != job.ID || again.Attempts != 2 {
		t.Fatalf("reclaimed job: %+v", again)
	}
	if err := s.Complete(ctx, stale, nil); !errors.Is(err, taskq.ErrLeaseLost) {
		t.Fatalf("stale complete: %v, want ErrLeaseLost", err)
	}
	if _, err := s.Fail(ctx, stale, "x", time.Second, false); !errors.Is(err, taskq.ErrLeaseLost) {
		t.Fatalf("stale fail: %v, want ErrLeaseLost", err)
	}
	if err := s.Complete(ctx, leaseOf(again), json.RawMessage(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}
	got, _ := s.Get(ctx, job.ID)
	if got.State != taskq.StateSucceeded || string(got.Result) != `{"ok": true}` {
		t.Fatalf("completed job: state=%s result=%s", got.State, got.Result)
	}
	if len(got.Errors) != 1 || got.Errors[0].Attempt != 1 {
		t.Fatalf("reclaim should record an error for attempt 1: %+v", got.Errors)
	}
}

func expireLeases(t *testing.T, s *store.Store) {
	t.Helper()
	if _, err := store.DBOf(s).Exec(context.Background(), `UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE state = 'running'`); err != nil {
		t.Fatal(err)
	}
}

func TestReclaimKillsJobsOutOfAttempts(t *testing.T) {
	s, _ := setup(t)
	enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k", MaxAttempts: 1})
	dequeueOne(t, s, "q", "w")
	expireLeases(t, s)
	res, err := s.ReclaimExpired(context.Background(), 100)
	if err != nil || res.Dead != 1 || res.Retried != 0 {
		t.Fatalf("reclaim: %+v %v", res, err)
	}
}

func TestHeartbeatExtendsOnlyOwnedLeases(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	a := enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k"})
	b := enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k"})
	ja := dequeueOne(t, s, "q", "w1")
	dequeueOne(t, s, "q", "w2")

	alive, err := s.Heartbeat(ctx, "w1", []int64{a.ID, b.ID}, 10*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(alive) != 1 || alive[0] != ja.ID {
		t.Fatalf("alive = %v, want [%d]", alive, ja.ID)
	}
	got, _ := s.Get(ctx, ja.ID)
	if got.LeaseExpiresAt.Before(time.Now().Add(9 * time.Minute)) {
		t.Fatalf("lease not extended: %v", got.LeaseExpiresAt)
	}
	if _, err := s.Cancel(ctx, ja.ID); err != nil {
		t.Fatal(err)
	}
	alive, _ = s.Heartbeat(ctx, "w1", []int64{ja.ID}, time.Minute)
	if len(alive) != 0 {
		t.Fatalf("cancelled job still alive: %v", alive)
	}
}

func TestCancel(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	job := enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k"})
	got, err := s.Cancel(ctx, job.ID)
	if err != nil || got.State != taskq.StateCancelled || got.FinishedAt == nil {
		t.Fatalf("cancel: %+v %v", got, err)
	}
	if _, err := s.Cancel(ctx, job.ID); !errors.Is(err, taskq.ErrConflict) {
		t.Fatalf("second cancel: %v, want ErrConflict", err)
	}
	if _, err := s.Cancel(ctx, 424242); !errors.Is(err, taskq.ErrNotFound) {
		t.Fatalf("cancel missing: %v, want ErrNotFound", err)
	}
}

func TestRetryDeadJob(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	job := enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k", MaxAttempts: 1, UniqueKey: "u"})
	leased := dequeueOne(t, s, "q", "w")
	if _, err := s.Fail(ctx, leaseOf(leased), "x", 0, false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Retry(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	again := dequeueOne(t, s, "q", "w")
	if again.ID != job.ID || again.Attempts != 1 {
		t.Fatalf("retried job: %+v", again)
	}
	if _, err := s.Retry(ctx, job.ID); !errors.Is(err, taskq.ErrConflict) {
		t.Fatalf("retrying running job: %v, want ErrConflict", err)
	}
}

func TestRetryConflictsWithActiveUniqueKey(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	job := enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k", UniqueKey: "u"})
	if _, err := s.Cancel(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k", UniqueKey: "u"})
	if _, err := s.Retry(ctx, job.ID); !errors.Is(err, taskq.ErrConflict) {
		t.Fatalf("retry with taken key: %v, want ErrConflict", err)
	}
}

func TestListFiltersAndPaginates(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	for range 7 {
		enqueue(t, s, taskq.EnqueueRequest{Queue: "a", Kind: "k1"})
	}
	enqueue(t, s, taskq.EnqueueRequest{Queue: "b", Kind: "k2"})

	var seen []int64
	cursor := int64(0)
	for {
		page, err := s.List(ctx, taskq.ListFilter{Queue: "a", Limit: 3, BeforeID: cursor})
		if err != nil {
			t.Fatal(err)
		}
		for _, j := range page.Jobs {
			if j.Queue != "a" {
				t.Fatalf("filter leaked job from %s", j.Queue)
			}
			seen = append(seen, j.ID)
		}
		if page.NextCursor == 0 {
			break
		}
		cursor = page.NextCursor
	}
	if len(seen) != 7 {
		t.Fatalf("paged %d jobs, want 7", len(seen))
	}
	for i := 1; i < len(seen); i++ {
		if seen[i] >= seen[i-1] {
			t.Fatalf("not newest first: %v", seen)
		}
	}
	page, err := s.List(ctx, taskq.ListFilter{Kind: "k2", State: taskq.StatePending})
	if err != nil || len(page.Jobs) != 1 {
		t.Fatalf("kind+state filter: %d jobs %v", len(page.Jobs), err)
	}
}

func TestStats(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	old := time.Now().Add(-time.Minute)
	enqueue(t, s, taskq.EnqueueRequest{Queue: "a", Kind: "k", RunAt: &old})
	enqueue(t, s, taskq.EnqueueRequest{Queue: "a", Kind: "k"})
	enqueue(t, s, taskq.EnqueueRequest{Queue: "a", Kind: "k"})
	enqueue(t, s, taskq.EnqueueRequest{Queue: "b", Kind: "k"})
	job := dequeueOne(t, s, "a", "w")
	if err := s.Complete(ctx, leaseOf(job), nil); err != nil {
		t.Fatal(err)
	}
	dequeueOne(t, s, "a", "w")

	all, err := s.Stats(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 2 || all[0].Queue != "a" || all[1].Queue != "b" {
		t.Fatalf("stats queues: %+v", all)
	}
	a := all[0]
	if a.Counts[taskq.StatePending] != 1 || a.Counts[taskq.StateRunning] != 1 || a.Counts[taskq.StateSucceeded] != 1 || a.Counts[taskq.StateDead] != 0 {
		t.Fatalf("queue a counts: %+v", a.Counts)
	}
	if all[1].OldestPendingAge > 30 {
		t.Fatalf("queue b age too large: %v", all[1].OldestPendingAge)
	}
	if _, err := s.Stats(ctx, "missing"); !errors.Is(err, taskq.ErrNotFound) {
		t.Fatalf("missing queue: %v", err)
	}
}

func TestPruneFinished(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	done := enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k"})
	keep := enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k"})
	if _, err := s.Cancel(ctx, done.ID); err != nil {
		t.Fatal(err)
	}
	n, err := s.PruneFinished(ctx, time.Now().Add(time.Second), 100)
	if err != nil || n != 1 {
		t.Fatalf("prune: %d %v", n, err)
	}
	if _, err := s.Get(ctx, keep.ID); err != nil {
		t.Fatalf("pending job was pruned: %v", err)
	}
}

func TestErrorHistoryIsBounded(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	job := enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k", MaxAttempts: 30})
	for range 25 {
		leased := dequeueOne(t, s, "q", "w")
		if _, err := s.Fail(ctx, leaseOf(leased), "nope", 0, false); err != nil {
			t.Fatal(err)
		}
		makeRunnable(t, s, job.ID)
	}
	got, _ := s.Get(ctx, job.ID)
	if len(got.Errors) != 20 || got.Errors[len(got.Errors)-1].Attempt != 25 {
		t.Fatalf("errors len=%d last=%+v", len(got.Errors), got.Errors[len(got.Errors)-1])
	}
}

func TestEnqueueInsideTransactionRollsBack(t *testing.T) {
	s, pool := setup(t)
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	res, err := s.WithTx(tx).Enqueue(ctx, taskq.EnqueueRequest{Queue: "q", Kind: "k"})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(ctx, res.Job.ID); !errors.Is(err, taskq.ErrNotFound) {
		t.Fatalf("rolled back job visible: %v", err)
	}
}
