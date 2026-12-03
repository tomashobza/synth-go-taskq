package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/synthetics/go-taskq/internal/api"
	"github.com/synthetics/go-taskq/internal/metrics"
	"github.com/synthetics/go-taskq/pkg/taskq"
)

// stubStore embeds the interface so unimplemented methods panic, which also
// exercises the API's panic recovery.
type stubStore struct {
	api.Store
	enqueue  func(taskq.EnqueueRequest) (taskq.EnqueueResult, error)
	get      func(int64) (taskq.Job, error)
	list     func(taskq.ListFilter) (taskq.JobList, error)
	upsert   func(taskq.CronSchedule) (taskq.CronSchedule, error)
	setPause func(string, bool) error
	stats    func(string) ([]taskq.QueueStats, error)
}

func (s *stubStore) Enqueue(_ context.Context, r taskq.EnqueueRequest) (taskq.EnqueueResult, error) {
	return s.enqueue(r)
}
func (s *stubStore) Get(_ context.Context, id int64) (taskq.Job, error) { return s.get(id) }
func (s *stubStore) List(_ context.Context, f taskq.ListFilter) (taskq.JobList, error) {
	return s.list(f)
}
func (s *stubStore) UpsertSchedule(_ context.Context, c taskq.CronSchedule) (taskq.CronSchedule, error) {
	return s.upsert(c)
}
func (s *stubStore) SetPaused(_ context.Context, q string, p bool) error { return s.setPause(q, p) }
func (s *stubStore) Stats(_ context.Context, q string) ([]taskq.QueueStats, error) {
	return s.stats(q)
}

type response struct {
	code   int
	header http.Header
	body   string
}

func (r response) errorCode(t *testing.T) (code, field string) {
	t.Helper()
	var eb struct {
		Error struct{ Code, Field string }
	}
	if err := json.Unmarshal([]byte(r.body), &eb); err != nil {
		t.Fatalf("decode error body %q: %v", r.body, err)
	}
	return eb.Error.Code, eb.Error.Field
}

func call(t *testing.T, h http.Handler, method, path, body string, hdr ...string) response {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	b, _ := io.ReadAll(rec.Result().Body)
	return response{rec.Code, rec.Header(), string(b)}
}

func TestHealthAndReady(t *testing.T) {
	ready := errors.New("db down")
	h := api.New(api.Options{Store: &stubStore{}, Ready: func(context.Context) error { return ready }})
	if r := call(t, h, "GET", "/healthz", ""); r.code != 200 {
		t.Fatalf("healthz: %d", r.code)
	}
	if r := call(t, h, "GET", "/readyz", ""); r.code != 503 || !strings.Contains(r.body, "db down") {
		t.Fatalf("readyz with failing dep: %d %s", r.code, r.body)
	}
	ready = nil
	if r := call(t, h, "GET", "/readyz", ""); r.code != 200 {
		t.Fatalf("readyz: %d", r.code)
	}
}

func TestAuth(t *testing.T) {
	st := &stubStore{get: func(id int64) (taskq.Job, error) { return taskq.Job{ID: id}, nil }}
	h := api.New(api.Options{Store: st, Token: "s3cret"})
	r := call(t, h, "GET", "/v1/jobs/1", "")
	if r.code != 401 || r.header.Get("WWW-Authenticate") == "" {
		t.Fatalf("no token: %d", r.code)
	}
	if r := call(t, h, "GET", "/v1/jobs/1", "", "Authorization", "Bearer wrong"); r.code != 401 {
		t.Fatalf("wrong token: %d", r.code)
	}
	if r := call(t, h, "GET", "/v1/jobs/1", "", "Authorization", "Bearer s3cret"); r.code != 200 {
		t.Fatalf("good token: %d %s", r.code, r.body)
	}
	if r := call(t, h, "GET", "/healthz", ""); r.code != 200 {
		t.Fatalf("healthz must not need auth: %d", r.code)
	}
}

func TestEnqueueStatusCodes(t *testing.T) {
	dup := false
	st := &stubStore{enqueue: func(r taskq.EnqueueRequest) (taskq.EnqueueResult, error) {
		if err := r.Normalize(); err != nil {
			return taskq.EnqueueResult{}, err
		}
		return taskq.EnqueueResult{Job: taskq.Job{ID: 7, Queue: r.Queue}, Duplicate: dup}, nil
	}}
	h := api.New(api.Options{Store: st})
	r := call(t, h, "POST", "/v1/jobs", `{"queue":"q","kind":"k","payload":{"a":1}}`)
	if r.code != 201 || r.header.Get("Location") != "/v1/jobs/7" {
		t.Fatalf("create: %d %v", r.code, r.header)
	}
	dup = true
	if r := call(t, h, "POST", "/v1/jobs", `{"queue":"q","kind":"k"}`); r.code != 200 || !strings.Contains(r.body, `"duplicate":true`) {
		t.Fatalf("duplicate: %d %s", r.code, r.body)
	}
}

func TestEnqueueRejectsBadInput(t *testing.T) {
	st := &stubStore{enqueue: func(r taskq.EnqueueRequest) (taskq.EnqueueResult, error) {
		return taskq.EnqueueResult{}, r.Normalize()
	}}
	h := api.New(api.Options{Store: st})
	cases := []struct{ body, field string }{
		{`not json`, "body"},
		{`{"queue":"q","kind":"k","bogus":1}`, "body"},
		{`{"queue":"q","kind":"k"} {}`, "body"},
		{`{"queue":"","kind":"k"}`, "queue"},
		{`{"queue":"q","kind":"k","priority":1000}`, "priority"},
		{`{"queue":"q","kind":"k","max_attempts":-1}`, "max_attempts"},
		{`{"queue":"q","kind":"k","unique_key":"` + strings.Repeat("x", 300) + `"}`, "unique_key"},
	}
	for _, c := range cases {
		r := call(t, h, "POST", "/v1/jobs", c.body)
		if r.code != 422 {
			t.Fatalf("%s: code %d, want 422", c.body, r.code)
		}
		if code, field := r.errorCode(t); code != "invalid" || field != c.field {
			t.Fatalf("%s: got %s/%s, want invalid/%s", c.body, code, field, c.field)
		}
	}
}

func TestEnqueueRejectsOversizedBody(t *testing.T) {
	h := api.New(api.Options{Store: &stubStore{}})
	big := `{"queue":"q","kind":"k","payload":"` + strings.Repeat("a", taskq.MaxPayloadBytes+128<<10) + `"}`
	r := call(t, h, "POST", "/v1/jobs", big)
	if code, field := r.errorCode(t); r.code != 422 || code != "invalid" || field != "body" {
		t.Fatalf("oversized: %d %s %s", r.code, code, field)
	}
}

func TestErrorMapping(t *testing.T) {
	var err error
	st := &stubStore{get: func(int64) (taskq.Job, error) { return taskq.Job{}, err }}
	h := api.New(api.Options{Store: st})
	cases := []struct {
		err  error
		code int
	}{
		{taskq.ErrNotFound, 404},
		{fmt.Errorf("wrapped: %w", taskq.ErrConflict), 409},
		{errors.New("pq: password=hunter2 connection refused"), 500},
	}
	for _, c := range cases {
		err = c.err
		r := call(t, h, "GET", "/v1/jobs/5", "")
		if r.code != c.code {
			t.Fatalf("%v: code %d, want %d", c.err, r.code, c.code)
		}
		if c.code == 500 && strings.Contains(r.body, "hunter2") {
			t.Fatal("internal error details leaked to client")
		}
	}
	if r := call(t, h, "GET", "/v1/jobs/abc", ""); r.code != 422 {
		t.Fatalf("bad id: %d", r.code)
	}
	if r := call(t, h, "GET", "/v1/jobs/-1", ""); r.code != 422 {
		t.Fatalf("negative id: %d", r.code)
	}
}

func TestListQueryValidation(t *testing.T) {
	var got taskq.ListFilter
	st := &stubStore{list: func(f taskq.ListFilter) (taskq.JobList, error) {
		got = f
		return taskq.JobList{Jobs: []taskq.Job{}}, nil
	}}
	h := api.New(api.Options{Store: st})
	if r := call(t, h, "GET", "/v1/jobs?queue=a&kind=b&state=dead&cursor=40&limit=10", ""); r.code != 200 {
		t.Fatalf("list: %d %s", r.code, r.body)
	}
	want := taskq.ListFilter{Queue: "a", Kind: "b", State: taskq.StateDead, BeforeID: 40, Limit: 10}
	if got != want {
		t.Fatalf("filter = %+v, want %+v", got, want)
	}
	for _, q := range []string{"state=nope", "limit=0", "limit=501", "limit=x", "cursor=-3"} {
		if r := call(t, h, "GET", "/v1/jobs?"+q, ""); r.code != 422 {
			t.Fatalf("%s: code %d, want 422", q, r.code)
		}
	}
}

func TestPanicRecovery(t *testing.T) {
	h := api.New(api.Options{Store: &stubStore{}})
	r := call(t, h, "POST", "/v1/jobs/1/cancel", "") // Cancel is unimplemented on the stub
	if r.code != 500 {
		t.Fatalf("panic: code %d", r.code)
	}
}

func TestPutCronValidates(t *testing.T) {
	var saved taskq.CronSchedule
	st := &stubStore{upsert: func(c taskq.CronSchedule) (taskq.CronSchedule, error) {
		saved = c
		return c, nil
	}}
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	h := api.New(api.Options{Store: st, Now: func() time.Time { return now }})
	cases := []struct{ body, field string }{
		{`{"spec":"bogus","queue":"q","kind":"k"}`, "spec"},
		{`{"spec":"* * * * *","queue":"bad queue","kind":"k"}`, "queue"},
		{`{"spec":"* * * * *","queue":"q","kind":"k","priority":101}`, "priority"},
	}
	for _, c := range cases {
		r := call(t, h, "PUT", "/v1/cron/nightly", c.body)
		if _, field := r.errorCode(t); r.code != 422 || field != c.field {
			t.Fatalf("%s: %d %s", c.body, r.code, field)
		}
	}
	r := call(t, h, "PUT", "/v1/cron/nightly", `{"spec":"0 3 * * *","queue":"q","kind":"k"}`)
	if r.code != 200 {
		t.Fatalf("valid put: %d %s", r.code, r.body)
	}
	if !saved.Enabled || saved.MaxAttempts != taskq.DefaultMaxAttempts || string(saved.Payload) != "{}" {
		t.Fatalf("defaults not applied: %+v", saved)
	}
	if want := time.Date(2026, 5, 2, 3, 0, 0, 0, time.UTC); !saved.NextRunAt.Equal(want) {
		t.Fatalf("next run %v, want %v", saved.NextRunAt, want)
	}
	if r := call(t, h, "PUT", "/v1/cron/bad%20name", `{"spec":"0 3 * * *","queue":"q","kind":"k"}`); r.code != 422 {
		t.Fatalf("bad name: %d", r.code)
	}
}

func TestPauseValidatesQueueName(t *testing.T) {
	st := &stubStore{setPause: func(q string, _ bool) error {
		if !taskq.ValidName(q) {
			return &taskq.ValidationError{Field: "queue", Message: "bad"}
		}
		return nil
	}, stats: func(q string) ([]taskq.QueueStats, error) {
		return []taskq.QueueStats{{Queue: q, Paused: true}}, nil
	}}
	h := api.New(api.Options{Store: st})
	if r := call(t, h, "POST", "/v1/queues/emails/pause", ""); r.code != 200 || !strings.Contains(r.body, `"paused":true`) {
		t.Fatalf("pause: %d %s", r.code, r.body)
	}
	if r := call(t, h, "POST", "/v1/queues/bad%20q/pause", ""); r.code != 422 {
		t.Fatalf("bad queue: %d", r.code)
	}
}

func TestMetricsAreLabelledByRoute(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := metrics.NewServer(reg)
	st := &stubStore{get: func(id int64) (taskq.Job, error) { return taskq.Job{ID: id}, nil }}
	h := api.New(api.Options{Store: st, Metrics: m, MetricsHandler: metrics.Handler(prometheus.NewRegistry())})
	call(t, h, "GET", "/v1/jobs/1", "")
	call(t, h, "GET", "/v1/jobs/2", "")
	call(t, h, "GET", "/nope", "")
	expected := `
# HELP taskq_http_requests_total HTTP requests by route and status code.
# TYPE taskq_http_requests_total counter
taskq_http_requests_total{code="200",method="GET",route="/v1/jobs/{id}"} 2
taskq_http_requests_total{code="404",method="GET",route="unmatched"} 1
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(expected), "taskq_http_requests_total"); err != nil {
		t.Fatal(err)
	}
	if r := call(t, h, "GET", "/metrics", ""); r.code != 200 {
		t.Fatalf("metrics endpoint: %d", r.code)
	}
}
