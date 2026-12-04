// Package api is the taskq HTTP API.
package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/synthetics/go-taskq/internal/cron"
	"github.com/synthetics/go-taskq/internal/metrics"
	"github.com/synthetics/go-taskq/pkg/taskq"
)

// Store is the subset of *store.Store the API needs.
type Store interface {
	Enqueue(ctx context.Context, req taskq.EnqueueRequest) (taskq.EnqueueResult, error)
	Get(ctx context.Context, id int64) (taskq.Job, error)
	List(ctx context.Context, f taskq.ListFilter) (taskq.JobList, error)
	Cancel(ctx context.Context, id int64) (taskq.Job, error)
	Retry(ctx context.Context, id int64) (taskq.Job, error)
	Stats(ctx context.Context, queue string) ([]taskq.QueueStats, error)
	SetPaused(ctx context.Context, queue string, paused bool) error
	UpsertSchedule(ctx context.Context, c taskq.CronSchedule) (taskq.CronSchedule, error)
	GetSchedule(ctx context.Context, name string) (taskq.CronSchedule, error)
	ListSchedules(ctx context.Context) ([]taskq.CronSchedule, error)
	DeleteSchedule(ctx context.Context, name string) error
}

// Options configure the API.
type Options struct {
	Store  Store
	Logger *slog.Logger
	// Metrics may be nil.
	Metrics *metrics.Server
	// MetricsHandler, when set, is served at /metrics without auth.
	MetricsHandler http.Handler
	// Ready reports whether dependencies are reachable, for /readyz.
	Ready func(ctx context.Context) error
	// Token, when non-empty, is required as a Bearer token on /v1 routes.
	Token string
	// Now overrides the clock for computing cron next runs.
	Now func() time.Time
}

type server struct {
	Options
}

// New returns the API handler.
func New(opts Options) http.Handler {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Ready == nil {
		opts.Ready = func(context.Context) error { return nil }
	}
	s := &server{opts}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", s.ready)
	if opts.MetricsHandler != nil {
		mux.Handle("GET /metrics", opts.MetricsHandler)
	}

	v1 := http.NewServeMux()
	v1.HandleFunc("POST /v1/jobs", s.enqueue)
	v1.HandleFunc("GET /v1/jobs", s.listJobs)
	v1.HandleFunc("GET /v1/jobs/{id}", s.getJob)
	v1.HandleFunc("POST /v1/jobs/{id}/cancel", s.cancelJob)
	v1.HandleFunc("POST /v1/jobs/{id}/retry", s.retryJob)
	v1.HandleFunc("GET /v1/queues", s.listQueues)
	v1.HandleFunc("GET /v1/queues/{queue}", s.getQueue)
	v1.HandleFunc("POST /v1/queues/{queue}/pause", s.pauseQueue(true))
	v1.HandleFunc("POST /v1/queues/{queue}/resume", s.pauseQueue(false))
	v1.HandleFunc("GET /v1/cron", s.listCron)
	v1.HandleFunc("GET /v1/cron/{name}", s.getCron)
	v1.HandleFunc("PUT /v1/cron/{name}", s.putCron)
	v1.HandleFunc("DELETE /v1/cron/{name}", s.deleteCron)
	mux.Handle("/v1/", s.auth(v1))

	return s.observe(mux)
}

// errorBody is the JSON shape of every error response.
type errorBody struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
		Field   string `json:"field,omitempty"`
	} `json:"error"`
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, errCode, msg, field string) {
	var b errorBody
	b.Error.Code, b.Error.Message, b.Error.Field = errCode, msg, field
	writeJSON(w, code, b)
}

// fail maps domain errors to HTTP responses; anything unexpected is a 500
// whose details go to the log, not the client.
func (s *server) fail(w http.ResponseWriter, r *http.Request, err error) {
	var ve *taskq.ValidationError
	switch {
	case errors.As(err, &ve):
		writeError(w, http.StatusUnprocessableEntity, "invalid", ve.Message, ve.Field)
	case errors.Is(err, taskq.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", err.Error(), "")
	case errors.Is(err, taskq.ErrConflict):
		writeError(w, http.StatusConflict, "conflict", err.Error(), "")
	case errors.Is(err, context.Canceled):
		// Client went away; nothing useful to send.
	default:
		s.Logger.ErrorContext(r.Context(), "request failed", "method", r.Method, "path", r.URL.Path, "err", err)
		writeError(w, http.StatusInternalServerError, "internal", "internal server error", "")
	}
}

const maxBodyBytes = taskq.MaxPayloadBytes + 64<<10

func decodeBody(w http.ResponseWriter, r *http.Request, v any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return &taskq.ValidationError{Field: "body", Message: fmt.Sprintf("request body exceeds %d bytes", mbe.Limit)}
		}
		return &taskq.ValidationError{Field: "body", Message: "invalid JSON: " + err.Error()}
	}
	if dec.More() {
		return &taskq.ValidationError{Field: "body", Message: "unexpected data after JSON object"}
	}
	return nil
}

func pathID(r *http.Request) (int64, error) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		return 0, &taskq.ValidationError{Field: "id", Message: "must be a positive integer"}
	}
	return id, nil
}

func (s *server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.Ready(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "unavailable", err.Error(), "")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *server) auth(next http.Handler) http.Handler {
	if s.Token == "" {
		return next
	}
	want := []byte("Bearer " + s.Token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := []byte(r.Header.Get("Authorization"))
		if subtle.ConstantTimeCompare(got, want) != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="taskq"`)
			writeError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid bearer token", "")
			return
		}
		next.ServeHTTP(w, r)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.code = code
	r.ResponseWriter.WriteHeader(code)
}

func (s *server) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
		defer func() {
			if p := recover(); p != nil {
				s.Logger.Error("handler panic", "panic", p, "stack", string(debug.Stack()))
				writeError(rec, http.StatusInternalServerError, "internal", "internal server error", "")
			}
			// r.Pattern is set by the inner mux on the shared *Request; use
			// it so metrics are labelled by route, not by raw path.
			route := r.Pattern
			if route == "" {
				route = "unmatched"
			} else if i := strings.IndexByte(route, ' '); i >= 0 {
				route = route[i+1:]
			}
			d := time.Since(start)
			s.Metrics.ObserveHTTP(route, r.Method, rec.code, d)
			if route != "/healthz" && route != "/metrics" {
				s.Logger.Info("http request", "method", r.Method, "path", r.URL.Path, "route", route,
					"status", rec.code, "duration_ms", d.Milliseconds())
			}
		}()
		next.ServeHTTP(rec, r)
	})
}

func toSchedule(in taskq.CronInput, name string, now time.Time) (taskq.CronSchedule, error) {
	if !taskq.ValidName(name) {
		return taskq.CronSchedule{}, &taskq.ValidationError{Field: "name", Message: "invalid schedule name"}
	}
	// Reuse enqueue validation so a schedule can never produce an invalid job.
	probe := taskq.EnqueueRequest{Queue: in.Queue, Kind: in.Kind, Payload: in.Payload, Priority: in.Priority, MaxAttempts: in.MaxAttempts}
	if err := probe.Normalize(); err != nil {
		return taskq.CronSchedule{}, err
	}
	next, err := cron.Next(in.Spec, now)
	if err != nil {
		return taskq.CronSchedule{}, err
	}
	enabled := in.Enabled == nil || *in.Enabled
	return taskq.CronSchedule{
		Name: name, Spec: in.Spec, Queue: probe.Queue, Kind: probe.Kind, Payload: probe.Payload,
		Priority: probe.Priority, MaxAttempts: probe.MaxAttempts, Enabled: enabled, NextRunAt: &next,
	}, nil
}

// bench: 1796407290748
