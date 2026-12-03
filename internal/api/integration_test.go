package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/synthetics/go-taskq/internal/api"
	"github.com/synthetics/go-taskq/internal/store"
	"github.com/synthetics/go-taskq/internal/testdb"
	"github.com/synthetics/go-taskq/pkg/client"
	"github.com/synthetics/go-taskq/pkg/taskq"
)

func newIntegration(t *testing.T) (*client.Client, *store.Store) {
	t.Helper()
	pool := testdb.New(t)
	s := store.New(pool)
	srv := httptest.NewServer(api.New(api.Options{Store: s, Token: "tok", Ready: pool.Ping}))
	t.Cleanup(srv.Close)
	c, err := client.New(srv.URL, client.WithToken("tok"))
	if err != nil {
		t.Fatal(err)
	}
	return c, s
}

func TestAPIJobLifecycle(t *testing.T) {
	c, s := newIntegration(t)
	ctx := context.Background()
	runAt := time.Now().Add(-time.Second).UTC()
	res, err := c.Enqueue(ctx, taskq.EnqueueRequest{
		Queue: "emails", Kind: "welcome", Payload: json.RawMessage(`{"user":1}`),
		Priority: 5, RunAt: &runAt, UniqueKey: "welcome-1", MaxAttempts: 3,
	})
	if err != nil || res.Duplicate {
		t.Fatalf("enqueue: %+v %v", res, err)
	}
	dup, err := c.Enqueue(ctx, taskq.EnqueueRequest{Queue: "emails", Kind: "welcome", UniqueKey: "welcome-1"})
	if err != nil || !dup.Duplicate || dup.Job.ID != res.Job.ID {
		t.Fatalf("dedup: %+v %v", dup, err)
	}

	got, err := c.Get(ctx, res.Job.ID)
	if err != nil || got.Priority != 5 || got.MaxAttempts != 3 || !got.RunAt.Equal(runAt.Truncate(time.Microsecond)) {
		t.Fatalf("get: %+v %v", got, err)
	}
	if _, err := c.Get(ctx, 123456); !errors.Is(err, taskq.ErrNotFound) {
		t.Fatalf("get missing: %v", err)
	}

	q, err := c.Pause(ctx, "emails")
	if err != nil || !q.Paused || q.Counts[taskq.StatePending] != 1 {
		t.Fatalf("pause: %+v %v", q, err)
	}
	if jobs, _ := s.Dequeue(ctx, "emails", "w", 1, time.Minute); len(jobs) != 0 {
		t.Fatal("paused via API but still dequeued")
	}
	if q, err := c.Resume(ctx, "emails"); err != nil || q.Paused {
		t.Fatalf("resume: %+v %v", q, err)
	}

	cancelled, err := c.Cancel(ctx, res.Job.ID)
	if err != nil || cancelled.State != taskq.StateCancelled {
		t.Fatalf("cancel: %+v %v", cancelled, err)
	}
	if _, err := c.Cancel(ctx, res.Job.ID); !errors.Is(err, taskq.ErrConflict) {
		t.Fatalf("double cancel: %v", err)
	}
	retried, err := c.Retry(ctx, res.Job.ID)
	if err != nil || retried.State != taskq.StatePending {
		t.Fatalf("retry: %+v %v", retried, err)
	}

	queues, err := c.Queues(ctx)
	if err != nil || len(queues) != 1 || queues[0].Queue != "emails" {
		t.Fatalf("queues: %+v %v", queues, err)
	}
	if _, err := c.Queue(ctx, "nope"); !errors.Is(err, taskq.ErrNotFound) {
		t.Fatalf("missing queue: %v", err)
	}
}

func TestAPIListPagination(t *testing.T) {
	c, _ := newIntegration(t)
	ctx := context.Background()
	for range 5 {
		if _, err := c.Enqueue(ctx, taskq.EnqueueRequest{Queue: "q", Kind: "k"}); err != nil {
			t.Fatal(err)
		}
	}
	page1, err := c.List(ctx, taskq.ListFilter{Queue: "q", Limit: 3})
	if err != nil || len(page1.Jobs) != 3 || page1.NextCursor == 0 {
		t.Fatalf("page1: %+v %v", page1, err)
	}
	page2, err := c.List(ctx, taskq.ListFilter{Queue: "q", Limit: 3, BeforeID: page1.NextCursor})
	if err != nil || len(page2.Jobs) != 2 || page2.NextCursor != 0 {
		t.Fatalf("page2: %+v %v", page2, err)
	}
	if _, err := c.List(ctx, taskq.ListFilter{State: "weird"}); !client.IsValidation(err) {
		t.Fatalf("invalid state: %v", err)
	}
}

func TestAPICronCRUD(t *testing.T) {
	c, _ := newIntegration(t)
	ctx := context.Background()
	off := false
	saved, err := c.PutCron(ctx, "nightly-report", taskq.CronInput{Spec: "0 2 * * *", Queue: "reports", Kind: "report.build", Enabled: &off})
	if err != nil || saved.Enabled || saved.NextRunAt == nil {
		t.Fatalf("put: %+v %v", saved, err)
	}
	saved, err = c.PutCron(ctx, "nightly-report", taskq.CronInput{Spec: "30 2 * * *", Queue: "reports", Kind: "report.build"})
	if err != nil || !saved.Enabled || saved.Spec != "30 2 * * *" || saved.NextRunAt.Minute() != 30 {
		t.Fatalf("replace: %+v %v", saved, err)
	}
	got, err := c.GetCron(ctx, "nightly-report")
	if err != nil || got.Spec != "30 2 * * *" {
		t.Fatalf("get: %+v %v", got, err)
	}
	list, err := c.ListCron(ctx)
	if err != nil || len(list) != 1 {
		t.Fatalf("list: %+v %v", list, err)
	}
	if _, err := c.PutCron(ctx, "x", taskq.CronInput{Spec: "every day", Queue: "q", Kind: "k"}); !client.IsValidation(err) {
		t.Fatalf("bad spec: %v", err)
	}
	if err := c.DeleteCron(ctx, "nightly-report"); err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteCron(ctx, "nightly-report"); !errors.Is(err, taskq.ErrNotFound) {
		t.Fatalf("second delete: %v", err)
	}
}

func TestAPIRejectsWrongToken(t *testing.T) {
	pool := testdb.New(t)
	srv := httptest.NewServer(api.New(api.Options{Store: store.New(pool), Token: "right"}))
	defer srv.Close()
	c, _ := client.New(srv.URL, client.WithToken("wrong"))
	_, err := c.Queues(context.Background())
	var ae *client.APIError
	if !errors.As(err, &ae) || ae.Status != 401 || ae.Code != "unauthorized" {
		t.Fatalf("got %v", err)
	}
}
