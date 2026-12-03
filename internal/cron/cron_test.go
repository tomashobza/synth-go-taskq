package cron_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/synthetics/go-taskq/internal/cron"
	"github.com/synthetics/go-taskq/internal/store"
	"github.com/synthetics/go-taskq/internal/testdb"
	"github.com/synthetics/go-taskq/pkg/taskq"
)

func TestNext(t *testing.T) {
	base := time.Date(2026, 3, 14, 10, 7, 30, 0, time.UTC)
	cases := []struct {
		spec string
		want time.Time
	}{
		{"*/15 * * * *", time.Date(2026, 3, 14, 10, 15, 0, 0, time.UTC)},
		{"0 0 * * *", time.Date(2026, 3, 15, 0, 0, 0, 0, time.UTC)},
		{"@hourly", time.Date(2026, 3, 14, 11, 0, 0, 0, time.UTC)},
		{"@every 10s", base.Add(10 * time.Second)},
		{"45 * * * * *", time.Date(2026, 3, 14, 10, 7, 45, 0, time.UTC)},
		{"0 9 * * MON", time.Date(2026, 3, 16, 9, 0, 0, 0, time.UTC)},
	}
	for _, c := range cases {
		got, err := cron.Next(c.spec, base)
		if err != nil {
			t.Fatalf("%q: %v", c.spec, err)
		}
		if !got.Equal(c.want) {
			t.Errorf("%q: got %v, want %v", c.spec, got, c.want)
		}
	}
}

func TestNextRejectsInvalidSpecs(t *testing.T) {
	for _, spec := range []string{"", "not a cron", "61 * * * *", "* * * *", "@sometimes"} {
		_, err := cron.Next(spec, time.Now())
		var ve *taskq.ValidationError
		if !errors.As(err, &ve) || ve.Field != "spec" {
			t.Errorf("%q: got %v, want spec validation error", spec, err)
		}
	}
}

func TestNextUsesUTC(t *testing.T) {
	loc := time.FixedZone("UTC+5", 5*3600)
	got, err := cron.Next("0 12 * * *", time.Date(2026, 1, 1, 10, 0, 0, 0, loc)) // 05:00 UTC
	if err != nil {
		t.Fatal(err)
	}
	if want := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC); !got.Equal(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func upsert(t *testing.T, s *store.Store, name, spec string, now time.Time) {
	t.Helper()
	next, err := cron.Next(spec, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpsertSchedule(context.Background(), taskq.CronSchedule{
		Name: name, Spec: spec, Queue: "cron", Kind: "report", MaxAttempts: 3, Enabled: true, NextRunAt: &next,
	}); err != nil {
		t.Fatal(err)
	}
}

func TestTickFiresDueSchedulesOnce(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	ctx := context.Background()
	clk := &clock{now: time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)}
	upsert(t, s, "every-minute", "* * * * *", clk.Now())
	upsert(t, s, "hourly", "0 * * * *", clk.Now())
	sch := cron.NewScheduler(pool, cron.Options{Now: clk.Now})

	if n, err := sch.Tick(ctx); err != nil || n != 0 {
		t.Fatalf("nothing due yet: %d %v", n, err)
	}
	clk.Advance(time.Minute)
	if n, err := sch.Tick(ctx); err != nil || n != 1 {
		t.Fatalf("first due tick: %d %v", n, err)
	}
	if n, _ := sch.Tick(ctx); n != 0 {
		t.Fatalf("same instant fired again: %d", n)
	}
	got, _ := s.GetSchedule(ctx, "every-minute")
	if got.LastRunAt == nil || !got.NextRunAt.After(clk.Now()) {
		t.Fatalf("schedule not advanced: %+v", got)
	}
	page, _ := s.List(ctx, taskq.ListFilter{Queue: "cron"})
	if len(page.Jobs) != 1 || page.Jobs[0].Kind != "report" || *page.Jobs[0].UniqueKey != cron.UniqueKey("every-minute") {
		t.Fatalf("enqueued jobs: %+v", page.Jobs)
	}
}

func TestTickSkipsWhilePreviousRunActiveAndCatchesUpOnce(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	ctx := context.Background()
	clk := &clock{now: time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)}
	upsert(t, s, "m", "* * * * *", clk.Now())
	sch := cron.NewScheduler(pool, cron.Options{Now: clk.Now})

	clk.Advance(time.Minute)
	if n, _ := sch.Tick(ctx); n != 1 {
		t.Fatalf("first fire: %d", n)
	}
	clk.Advance(time.Minute)
	if n, _ := sch.Tick(ctx); n != 0 {
		t.Fatalf("should skip while previous run pending, fired %d", n)
	}
	page, _ := s.List(ctx, taskq.ListFilter{Queue: "cron"})
	if _, err := s.Cancel(ctx, page.Jobs[0].ID); err != nil {
		t.Fatal(err)
	}
	// Ten missed minutes produce a single run.
	clk.Advance(10 * time.Minute)
	if n, _ := sch.Tick(ctx); n != 1 {
		t.Fatalf("catch-up should fire once, fired %d", n)
	}
	got, _ := s.GetSchedule(ctx, "m")
	if !got.NextRunAt.Equal(clk.Now().Add(time.Minute)) {
		t.Fatalf("next run = %v, want %v", got.NextRunAt, clk.Now().Add(time.Minute))
	}
}

func TestTickDisablesBrokenSpecAndSkipsDisabled(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	ctx := context.Background()
	past := time.Now().Add(-time.Minute)
	if _, err := s.UpsertSchedule(ctx, taskq.CronSchedule{Name: "broken", Spec: "nope", Queue: "cron", Kind: "k", MaxAttempts: 1, Enabled: true, NextRunAt: &past}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpsertSchedule(ctx, taskq.CronSchedule{Name: "off", Spec: "* * * * *", Queue: "cron", Kind: "k", MaxAttempts: 1, Enabled: false, NextRunAt: &past}); err != nil {
		t.Fatal(err)
	}
	sch := cron.NewScheduler(pool, cron.Options{})
	if n, err := sch.Tick(ctx); err != nil || n != 0 {
		t.Fatalf("tick: %d %v", n, err)
	}
	got, _ := s.GetSchedule(ctx, "broken")
	if got.Enabled {
		t.Fatal("broken schedule should be disabled")
	}
}

func TestLeaderElection(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	a := cron.NewScheduler(pool, cron.Options{Interval: 20 * time.Millisecond})
	b := cron.NewScheduler(pool, cron.Options{Interval: 20 * time.Millisecond})

	ctxA, stopA := context.WithCancel(ctx)
	doneA := make(chan struct{})
	go func() { defer close(doneA); _ = a.Run(ctxA) }()
	waitFor(t, "a leads", a.IsLeader)

	ctxB, stopB := context.WithCancel(ctx)
	defer stopB()
	doneB := make(chan struct{})
	go func() { defer close(doneB); _ = b.Run(ctxB) }()

	// b must stay a follower while a holds the lock.
	for range 10 {
		time.Sleep(20 * time.Millisecond)
		if b.IsLeader() {
			t.Fatal("two leaders at once")
		}
	}
	stopA()
	<-doneA
	if a.IsLeader() {
		t.Fatal("a still leader after stopping")
	}
	waitFor(t, "b takes over", b.IsLeader)
	stopB()
	<-doneB
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestLeaderFiresScheduledJobs(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	upsert(t, s, "fast", "@every 1s", time.Now().Add(-2*time.Second))
	sch := cron.NewScheduler(pool, cron.Options{Interval: 50 * time.Millisecond})
	go func() { _ = sch.Run(ctx) }()
	waitFor(t, "a cron job", func() bool {
		page, err := s.List(ctx, taskq.ListFilter{Queue: "cron"})
		return err == nil && len(page.Jobs) == 1
	})
}
