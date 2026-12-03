package store_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/synthetics/go-taskq/internal/store"
	"github.com/synthetics/go-taskq/pkg/taskq"
)

// TestConcurrentDequeueNeverDoubleDelivers races many consumers over one
// queue and checks every job is leased exactly once.
func TestConcurrentDequeueNeverDoubleDelivers(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	const jobs = 1500
	const consumers = 12
	for i := range jobs {
		enqueue(t, s, taskq.EnqueueRequest{Queue: "race", Kind: "k", Priority: i % 7})
	}

	var mu sync.Mutex
	seen := make(map[int64]string, jobs)
	var dupes []string
	var wg sync.WaitGroup
	errs := make(chan error, consumers)
	for c := range consumers {
		owner := fmt.Sprintf("consumer-%d", c)
		wg.Go(func() {
			for {
				batch, err := s.Dequeue(ctx, "race", owner, 1+c%5, time.Minute)
				if err != nil {
					errs <- err
					return
				}
				if len(batch) == 0 {
					return
				}
				for _, j := range batch {
					mu.Lock()
					if prev, ok := seen[j.ID]; ok {
						dupes = append(dupes, fmt.Sprintf("job %d leased by %s and %s", j.ID, prev, owner))
					}
					seen[j.ID] = owner
					mu.Unlock()
					if err := s.Complete(ctx, store.Lease{JobID: j.ID, Owner: owner, Attempt: j.Attempts}, nil); err != nil {
						errs <- err
						return
					}
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if len(dupes) > 0 {
		t.Fatalf("double delivery: %v", dupes[:min(len(dupes), 5)])
	}
	if len(seen) != jobs {
		t.Fatalf("delivered %d jobs, want %d", len(seen), jobs)
	}
	stats, err := s.Stats(ctx, "race")
	if err != nil {
		t.Fatal(err)
	}
	if stats[0].Counts[taskq.StateSucceeded] != jobs {
		t.Fatalf("succeeded = %d, want %d", stats[0].Counts[taskq.StateSucceeded], jobs)
	}
}

// TestConcurrentUniqueEnqueueCreatesOneJob races producers on one unique key.
func TestConcurrentUniqueEnqueueCreatesOneJob(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	const producers = 16
	ids := make(chan int64, producers)
	var wg sync.WaitGroup
	for range producers {
		wg.Go(func() {
			res, err := s.Enqueue(ctx, taskq.EnqueueRequest{Queue: "q", Kind: "k", UniqueKey: "only-once"})
			if err != nil {
				t.Error(err)
				return
			}
			ids <- res.Job.ID
		})
	}
	wg.Wait()
	close(ids)
	first := int64(0)
	for id := range ids {
		if first == 0 {
			first = id
		}
		if id != first {
			t.Fatalf("got distinct jobs %d and %d for one unique key", first, id)
		}
	}
	page, _ := s.List(ctx, taskq.ListFilter{Queue: "q"})
	if len(page.Jobs) != 1 {
		t.Fatalf("%d jobs stored, want 1", len(page.Jobs))
	}
}

// TestConcurrentReclaimIsExclusive runs reclaimers in parallel over expired
// leases; each job must be reclaimed exactly once.
func TestConcurrentReclaimIsExclusive(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	const jobs = 300
	for range jobs {
		enqueue(t, s, taskq.EnqueueRequest{Queue: "q", Kind: "k"})
	}
	if got, err := s.Dequeue(ctx, "q", "dead-worker", jobs, time.Minute); err != nil || len(got) != jobs {
		t.Fatalf("dequeue: %d %v", len(got), err)
	}
	expireLeases(t, s)

	var mu sync.Mutex
	total := 0
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			for {
				res, err := s.ReclaimExpired(ctx, 17)
				if err != nil {
					t.Error(err)
					return
				}
				n := res.Retried + res.Dead
				if n == 0 {
					return
				}
				mu.Lock()
				total += n
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if total != jobs {
		t.Fatalf("reclaimed %d, want %d", total, jobs)
	}
}
