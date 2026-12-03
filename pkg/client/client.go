// Package client is a Go client for the taskq HTTP API.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/synthetics/go-taskq/pkg/taskq"
)

// Client talks to a taskq server.
type Client struct {
	base  *url.URL
	token string
	http  *http.Client
}

// Option configures a Client.
type Option func(*Client)

// WithToken sends token as a Bearer credential.
func WithToken(token string) Option { return func(c *Client) { c.token = token } }

// WithHTTPClient replaces the default http.Client (10s timeout).
func WithHTTPClient(h *http.Client) Option { return func(c *Client) { c.http = h } }

// New returns a client for the server at baseURL, e.g. http://localhost:8900.
func New(baseURL string, opts ...Option) (*Client, error) {
	u, err := url.Parse(strings.TrimRight(baseURL, "/"))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("client: invalid base URL %q", baseURL)
	}
	c := &Client{base: u, http: &http.Client{Timeout: 10 * time.Second}}
	for _, o := range opts {
		o(c)
	}
	return c, nil
}

// APIError is a non-2xx response. errors.Is matches it against
// taskq.ErrNotFound and taskq.ErrConflict by status.
type APIError struct {
	Status  int
	Code    string
	Message string
	Field   string
}

func (e *APIError) Error() string {
	if e.Field != "" {
		return fmt.Sprintf("taskq: %d %s: %s: %s", e.Status, e.Code, e.Field, e.Message)
	}
	return fmt.Sprintf("taskq: %d %s: %s", e.Status, e.Code, e.Message)
}

// Is maps HTTP statuses to the shared sentinel errors.
func (e *APIError) Is(target error) bool {
	switch target {
	case taskq.ErrNotFound:
		return e.Status == http.StatusNotFound
	case taskq.ErrConflict:
		return e.Status == http.StatusConflict
	}
	return false
}

func (c *Client) do(ctx context.Context, method, path string, query url.Values, body, out any) error {
	u := *c.base
	u.Path += path
	u.RawQuery = query.Encode()
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), rd)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		apiErr := &APIError{Status: resp.StatusCode, Code: http.StatusText(resp.StatusCode)}
		var eb struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
				Field   string `json:"field"`
			} `json:"error"`
		}
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		if json.Unmarshal(raw, &eb) == nil && eb.Error.Code != "" {
			apiErr.Code, apiErr.Message, apiErr.Field = eb.Error.Code, eb.Error.Message, eb.Error.Field
		} else {
			apiErr.Message = strings.TrimSpace(string(raw))
		}
		return apiErr
	}
	if out == nil {
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("taskq: decode %s %s response: %w", method, path, err)
	}
	return nil
}

// Enqueue adds a job.
func (c *Client) Enqueue(ctx context.Context, req taskq.EnqueueRequest) (taskq.EnqueueResult, error) {
	var res taskq.EnqueueResult
	err := c.do(ctx, http.MethodPost, "/v1/jobs", nil, req, &res)
	return res, err
}

// Get fetches a job.
func (c *Client) Get(ctx context.Context, id int64) (taskq.Job, error) {
	var j taskq.Job
	err := c.do(ctx, http.MethodGet, "/v1/jobs/"+strconv.FormatInt(id, 10), nil, nil, &j)
	return j, err
}

// List returns one page of jobs.
func (c *Client) List(ctx context.Context, f taskq.ListFilter) (taskq.JobList, error) {
	q := url.Values{}
	if f.Queue != "" {
		q.Set("queue", f.Queue)
	}
	if f.Kind != "" {
		q.Set("kind", f.Kind)
	}
	if f.State != "" {
		q.Set("state", string(f.State))
	}
	if f.BeforeID > 0 {
		q.Set("cursor", strconv.FormatInt(f.BeforeID, 10))
	}
	if f.Limit > 0 {
		q.Set("limit", strconv.Itoa(f.Limit))
	}
	var l taskq.JobList
	err := c.do(ctx, http.MethodGet, "/v1/jobs", q, nil, &l)
	return l, err
}

// Cancel cancels a pending or running job.
func (c *Client) Cancel(ctx context.Context, id int64) (taskq.Job, error) {
	var j taskq.Job
	err := c.do(ctx, http.MethodPost, "/v1/jobs/"+strconv.FormatInt(id, 10)+"/cancel", nil, nil, &j)
	return j, err
}

// Retry requeues a dead or cancelled job.
func (c *Client) Retry(ctx context.Context, id int64) (taskq.Job, error) {
	var j taskq.Job
	err := c.do(ctx, http.MethodPost, "/v1/jobs/"+strconv.FormatInt(id, 10)+"/retry", nil, nil, &j)
	return j, err
}

// Queues returns stats for every queue.
func (c *Client) Queues(ctx context.Context) ([]taskq.QueueStats, error) {
	var out struct {
		Queues []taskq.QueueStats `json:"queues"`
	}
	err := c.do(ctx, http.MethodGet, "/v1/queues", nil, nil, &out)
	return out.Queues, err
}

// Queue returns stats for one queue.
func (c *Client) Queue(ctx context.Context, name string) (taskq.QueueStats, error) {
	var out taskq.QueueStats
	err := c.do(ctx, http.MethodGet, "/v1/queues/"+url.PathEscape(name), nil, nil, &out)
	return out, err
}

// Pause stops workers from leasing new jobs from queue.
func (c *Client) Pause(ctx context.Context, queue string) (taskq.QueueStats, error) {
	var out taskq.QueueStats
	err := c.do(ctx, http.MethodPost, "/v1/queues/"+url.PathEscape(queue)+"/pause", nil, nil, &out)
	return out, err
}

// Resume undoes Pause.
func (c *Client) Resume(ctx context.Context, queue string) (taskq.QueueStats, error) {
	var out taskq.QueueStats
	err := c.do(ctx, http.MethodPost, "/v1/queues/"+url.PathEscape(queue)+"/resume", nil, nil, &out)
	return out, err
}

// PutCron creates or replaces a schedule.
func (c *Client) PutCron(ctx context.Context, name string, in taskq.CronInput) (taskq.CronSchedule, error) {
	var out taskq.CronSchedule
	err := c.do(ctx, http.MethodPut, "/v1/cron/"+url.PathEscape(name), nil, in, &out)
	return out, err
}

// GetCron fetches a schedule.
func (c *Client) GetCron(ctx context.Context, name string) (taskq.CronSchedule, error) {
	var out taskq.CronSchedule
	err := c.do(ctx, http.MethodGet, "/v1/cron/"+url.PathEscape(name), nil, nil, &out)
	return out, err
}

// ListCron returns all schedules.
func (c *Client) ListCron(ctx context.Context) ([]taskq.CronSchedule, error) {
	var out struct {
		Schedules []taskq.CronSchedule `json:"schedules"`
	}
	err := c.do(ctx, http.MethodGet, "/v1/cron", nil, nil, &out)
	return out.Schedules, err
}

// DeleteCron removes a schedule.
func (c *Client) DeleteCron(ctx context.Context, name string) error {
	return c.do(ctx, http.MethodDelete, "/v1/cron/"+url.PathEscape(name), nil, nil, nil)
}

// IsValidation reports whether err is a 422 validation response.
func IsValidation(err error) bool {
	var ae *APIError
	return errors.As(err, &ae) && ae.Status == http.StatusUnprocessableEntity
}
