package maintenance_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/synthetics/go-taskq/internal/maintenance"
	"github.com/synthetics/go-taskq/internal/store"
	"github.com/synthetics/go-taskq/internal/testdb"
	"github.com/synthetics/go-taskq/pkg/taskq"
)

func TestReclaimAndPrune(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	ctx := context.Background()
	const n = 1200 // more than one reclaim batch
	for range n {
		if _, err := s.Enqueue(ctx, taskq.EnqueueRequest{Queue: "q", Kind: "k", MaxAttempts: 1}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Dequeue(ctx, "q", "gone", n, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)

	clock := time.Now()
	r := &maintenance.Runner{Store: s, Retention: time.Hour, Logger: slog.New(slog.DiscardHandler), Now: func() time.Time { return clock }}
	res := r.Reclaim(ctx)
	if res.Dead != n || res.Retried != 0 {
		t.Fatalf("reclaim: %+v", res)
	}
	if pruned := r.Prune(ctx); pruned != 0 {
		t.Fatalf("pruned %d jobs inside retention", pruned)
	}
	clock = clock.Add(2 * time.Hour)
	if pruned := r.Prune(ctx); pruned != n {
		t.Fatalf("pruned %d, want %d", pruned, n)
	}
}

func TestRunStopsWithContext(t *testing.T) {
	pool := testdb.New(t)
	r := &maintenance.Runner{Store: store.New(pool), Interval: 10 * time.Millisecond, Retention: time.Hour, PruneEvery: 3, Logger: slog.New(slog.DiscardHandler)}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}
