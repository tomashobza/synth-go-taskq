package api

import (
	"net/http"
	"strconv"

	"github.com/synthetics/go-taskq/pkg/taskq"
)

func (s *server) enqueue(w http.ResponseWriter, r *http.Request) {
	var req taskq.EnqueueRequest
	if err := decodeBody(w, r, &req); err != nil {
		s.fail(w, r, err)
		return
	}
	res, err := s.Store.Enqueue(r.Context(), req)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.Metrics.Enqueued(res.Job.Queue, res.Duplicate)
	code := http.StatusCreated
	if res.Duplicate {
		code = http.StatusOK
	}
	w.Header().Set("Location", "/v1/jobs/"+strconv.FormatInt(res.Job.ID, 10))
	writeJSON(w, code, res)
}

func (s *server) getJob(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	job, err := s.Store.Get(r.Context(), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *server) listJobs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := taskq.ListFilter{Queue: q.Get("queue"), Kind: q.Get("kind"), State: taskq.State(q.Get("state"))}
	if f.State != "" && !f.State.Valid() {
		s.fail(w, r, &taskq.ValidationError{Field: "state", Message: "unknown state " + strconv.Quote(string(f.State))})
		return
	}
	if v := q.Get("cursor"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 0 {
			s.fail(w, r, &taskq.ValidationError{Field: "cursor", Message: "must be a non-negative integer"})
			return
		}
		f.BeforeID = n
	}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 500 {
			s.fail(w, r, &taskq.ValidationError{Field: "limit", Message: "must be between 1 and 500"})
			return
		}
		f.Limit = n
	}
	list, err := s.Store.List(r.Context(), f)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func (s *server) cancelJob(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	job, err := s.Store.Cancel(r.Context(), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *server) retryJob(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	job, err := s.Store.Retry(r.Context(), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *server) listQueues(w http.ResponseWriter, r *http.Request) {
	stats, err := s.Store.Stats(r.Context(), "")
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if stats == nil {
		stats = []taskq.QueueStats{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"queues": stats})
}

func (s *server) getQueue(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("queue")
	if !taskq.ValidName(name) {
		s.fail(w, r, &taskq.ValidationError{Field: "queue", Message: "invalid queue name"})
		return
	}
	stats, err := s.Store.Stats(r.Context(), name)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, stats[0])
}

func (s *server) pauseQueue(paused bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		name := r.PathValue("queue")
		if err := s.Store.SetPaused(r.Context(), name, paused); err != nil {
			s.fail(w, r, err)
			return
		}
		s.Logger.InfoContext(r.Context(), "queue pause changed", "queue", name, "paused", paused)
		s.getQueue(w, r)
	}
}

func (s *server) listCron(w http.ResponseWriter, r *http.Request) {
	list, err := s.Store.ListSchedules(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"schedules": list})
}

func (s *server) getCron(w http.ResponseWriter, r *http.Request) {
	c, err := s.Store.GetSchedule(r.Context(), r.PathValue("name"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, c)
}

func (s *server) putCron(w http.ResponseWriter, r *http.Request) {
	var in taskq.CronInput
	if err := decodeBody(w, r, &in); err != nil {
		s.fail(w, r, err)
		return
	}
	sched, err := toSchedule(in, r.PathValue("name"), s.Now())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	saved, err := s.Store.UpsertSchedule(r.Context(), sched)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

func (s *server) deleteCron(w http.ResponseWriter, r *http.Request) {
	if err := s.Store.DeleteSchedule(r.Context(), r.PathValue("name")); err != nil {
		s.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
