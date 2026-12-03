// Package store is the Postgres implementation of the job queue.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/synthetics/go-taskq/internal/db"
	"github.com/synthetics/go-taskq/pkg/taskq"
)

// Store runs queue operations against a pool or a transaction.
type Store struct {
	db db.DBTX
}

// New returns a Store over q (usually a *pgxpool.Pool).
func New(q db.DBTX) *Store { return &Store{db: q} }

// WithTx returns a Store whose operations run inside tx.
func (s *Store) WithTx(tx pgx.Tx) *Store { return &Store{db: tx} }

// maxErrorHistory bounds the per-job errors array so a job with hundreds of
// attempts does not grow an unbounded row.
const maxErrorHistory = 20

const jobColumns = `id, queue, kind, payload, priority, state, attempts, max_attempts, unique_key,
	run_at, lease_owner, lease_expires_at, last_error, errors, result,
	created_at, updated_at, started_at, finished_at`

// appendError returns an SQL expression that appends a failure record for the
// current attempt (message in placeholder $param), dropping the oldest entry
// once the history is full.
func appendError(param int) string {
	return fmt.Sprintf(`(CASE WHEN jsonb_array_length(errors) >= %d THEN errors - 0 ELSE errors END)
	|| jsonb_build_array(jsonb_build_object('attempt', attempts, 'error', $%d::text, 'at', now()))`, maxErrorHistory, param)
}

func scanJob(row pgx.Row) (taskq.Job, error) {
	var j taskq.Job
	var state string
	var errs []byte
	err := row.Scan(&j.ID, &j.Queue, &j.Kind, &j.Payload, &j.Priority, &state, &j.Attempts, &j.MaxAttempts,
		&j.UniqueKey, &j.RunAt, &j.LeaseOwner, &j.LeaseExpiresAt, &j.LastError, &errs, &j.Result,
		&j.CreatedAt, &j.UpdatedAt, &j.StartedAt, &j.FinishedAt)
	if err != nil {
		return j, err
	}
	j.State = taskq.State(state)
	j.Errors = []taskq.AttemptError{}
	if len(errs) > 0 {
		if err := json.Unmarshal(errs, &j.Errors); err != nil {
			return j, fmt.Errorf("decode errors of job %d: %w", j.ID, err)
		}
	}
	return j, nil
}

func collectJobs(rows pgx.Rows) ([]taskq.Job, error) {
	defer rows.Close()
	jobs := []taskq.Job{}
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

func notFound(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return taskq.ErrNotFound
	}
	return err
}

// Enqueue inserts a job. When req.UniqueKey matches an active (pending or
// running) job in the same queue, that job is returned with Duplicate set.
func (s *Store) Enqueue(ctx context.Context, req taskq.EnqueueRequest) (taskq.EnqueueResult, error) {
	if err := req.Normalize(); err != nil {
		return taskq.EnqueueResult{}, err
	}
	if _, err := s.db.Exec(ctx, `INSERT INTO queues (name) VALUES ($1) ON CONFLICT DO NOTHING`, req.Queue); err != nil {
		return taskq.EnqueueResult{}, fmt.Errorf("ensure queue: %w", err)
	}
	var uniqueKey *string
	if req.UniqueKey != "" {
		uniqueKey = &req.UniqueKey
	}
	// The dedup target can finish between the conflicting insert and the
	// lookup, freeing the key; retry a few times instead of failing.
	for range 5 {
		row := s.db.QueryRow(ctx, `
			INSERT INTO jobs (queue, kind, payload, priority, max_attempts, unique_key, run_at)
			VALUES ($1, $2, $3, $4, $5, $6, coalesce($7, now()))
			ON CONFLICT (queue, unique_key) WHERE unique_key IS NOT NULL AND state IN ('pending', 'running')
			DO NOTHING
			RETURNING `+jobColumns,
			req.Queue, req.Kind, []byte(req.Payload), req.Priority, req.MaxAttempts, uniqueKey, req.RunAt)
		job, err := scanJob(row)
		if err == nil {
			return taskq.EnqueueResult{Job: job}, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return taskq.EnqueueResult{}, fmt.Errorf("insert job: %w", err)
		}
		row = s.db.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs
			WHERE queue = $1 AND unique_key = $2 AND state IN ('pending', 'running')`, req.Queue, req.UniqueKey)
		job, err = scanJob(row)
		if err == nil {
			return taskq.EnqueueResult{Job: job, Duplicate: true}, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return taskq.EnqueueResult{}, fmt.Errorf("find duplicate: %w", err)
		}
	}
	return taskq.EnqueueResult{}, fmt.Errorf("enqueue %s/%s: unique key kept changing: %w", req.Queue, req.UniqueKey, taskq.ErrConflict)
}

// Get returns one job by id.
func (s *Store) Get(ctx context.Context, id int64) (taskq.Job, error) {
	job, err := scanJob(s.db.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = $1`, id))
	return job, notFound(err)
}

// List pages through jobs newest first.
func (s *Store) List(ctx context.Context, f taskq.ListFilter) (taskq.JobList, error) {
	if f.Limit <= 0 || f.Limit > 500 {
		f.Limit = 50
	}
	var where []string
	var args []any
	add := func(cond string, v any) {
		args = append(args, v)
		where = append(where, fmt.Sprintf(cond, len(args)))
	}
	if f.Queue != "" {
		add("queue = $%d", f.Queue)
	}
	if f.Kind != "" {
		add("kind = $%d", f.Kind)
	}
	if f.State != "" {
		add("state = $%d::job_state", string(f.State))
	}
	if f.BeforeID > 0 {
		add("id < $%d", f.BeforeID)
	}
	sql := `SELECT ` + jobColumns + ` FROM jobs`
	if len(where) > 0 {
		sql += " WHERE " + strings.Join(where, " AND ")
	}
	args = append(args, f.Limit+1)
	sql += fmt.Sprintf(" ORDER BY id DESC LIMIT $%d", len(args))
	rows, err := s.db.Query(ctx, sql, args...)
	if err != nil {
		return taskq.JobList{}, err
	}
	jobs, err := collectJobs(rows)
	if err != nil {
		return taskq.JobList{}, err
	}
	out := taskq.JobList{Jobs: jobs}
	if len(jobs) > f.Limit {
		out.Jobs = jobs[:f.Limit]
		out.NextCursor = out.Jobs[f.Limit-1].ID
	}
	return out, nil
}

// Cancel stops a pending or running job. A running job's worker notices on its
// next heartbeat. Cancelling a finished job returns it with ErrConflict.
func (s *Store) Cancel(ctx context.Context, id int64) (taskq.Job, error) {
	job, err := scanJob(s.db.QueryRow(ctx, `
		UPDATE jobs SET state = 'cancelled', lease_owner = NULL, lease_expires_at = NULL,
			finished_at = now(), updated_at = now()
		WHERE id = $1 AND state IN ('pending', 'running')
		RETURNING `+jobColumns, id))
	if err == nil {
		return job, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return job, err
	}
	job, err = s.Get(ctx, id)
	if err != nil {
		return job, err
	}
	return job, fmt.Errorf("job %d is already %s: %w", id, job.State, taskq.ErrConflict)
}

// Lease identifies one attempt of a job held by one worker. Completing or
// failing with a stale lease returns taskq.ErrLeaseLost.
type Lease struct {
	JobID   int64
	Owner   string
	Attempt int
}

// Dequeue leases up to limit runnable jobs from queue for owner. Jobs come
// back highest priority first, then oldest run_at. Paused queues yield nothing.
func (s *Store) Dequeue(ctx context.Context, queue, owner string, limit int, ttl time.Duration) ([]taskq.Job, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.db.Query(ctx, `
		WITH next AS (
			SELECT j.id FROM jobs j
			WHERE j.state = 'pending' AND j.queue = $1 AND j.run_at <= now()
				AND NOT EXISTS (SELECT 1 FROM queues q WHERE q.name = j.queue AND q.paused)
			ORDER BY j.priority DESC, j.run_at, j.id
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs SET state = 'running', attempts = attempts + 1, lease_owner = $3,
			lease_expires_at = now() + make_interval(secs => $4::float8),
			started_at = now(), updated_at = now()
		FROM next WHERE jobs.id = next.id
		RETURNING `+qualified("jobs"), queue, limit, owner, ttl.Seconds())
	if err != nil {
		return nil, fmt.Errorf("dequeue %s: %w", queue, err)
	}
	jobs, err := collectJobs(rows)
	if err != nil {
		return nil, err
	}
	sort.Slice(jobs, func(a, b int) bool {
		if jobs[a].Priority != jobs[b].Priority {
			return jobs[a].Priority > jobs[b].Priority
		}
		if !jobs[a].RunAt.Equal(jobs[b].RunAt) {
			return jobs[a].RunAt.Before(jobs[b].RunAt)
		}
		return jobs[a].ID < jobs[b].ID
	})
	return jobs, nil
}

func qualified(table string) string {
	cols := strings.Split(jobColumns, ",")
	for i, c := range cols {
		cols[i] = table + "." + strings.TrimSpace(c)
	}
	return strings.Join(cols, ", ")
}

// Heartbeat extends the leases owner holds on ids and returns the ids whose
// lease is still valid. Missing ids were cancelled or reclaimed.
func (s *Store) Heartbeat(ctx context.Context, owner string, ids []int64, ttl time.Duration) ([]int64, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := s.db.Query(ctx, `
		UPDATE jobs SET lease_expires_at = now() + make_interval(secs => $3::float8), updated_at = now()
		WHERE id = ANY($1) AND lease_owner = $2 AND state = 'running'
		RETURNING id`, ids, owner, ttl.Seconds())
	if err != nil {
		return nil, fmt.Errorf("heartbeat: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}

// Complete marks a leased job succeeded, storing an optional JSON result.
func (s *Store) Complete(ctx context.Context, l Lease, result json.RawMessage) error {
	var res []byte
	if len(result) > 0 {
		res = result
	}
	tag, err := s.db.Exec(ctx, `
		UPDATE jobs SET state = 'succeeded', result = $4, lease_owner = NULL, lease_expires_at = NULL,
			finished_at = now(), updated_at = now()
		WHERE id = $1 AND lease_owner = $2 AND attempts = $3 AND state = 'running'`,
		l.JobID, l.Owner, l.Attempt, res)
	if err != nil {
		return fmt.Errorf("complete job %d: %w", l.JobID, err)
	}
	if tag.RowsAffected() == 0 {
		return taskq.ErrLeaseLost
	}
	return nil
}

// FailOutcome reports what happened to a failed job.
type FailOutcome struct {
	State taskq.State
	RunAt time.Time
}

// Fail records a failed attempt. The job is retried after retryIn unless
// permanent is set or it has used all attempts, in which case it is dead.
func (s *Store) Fail(ctx context.Context, l Lease, msg string, retryIn time.Duration, permanent bool) (FailOutcome, error) {
	var out FailOutcome
	var state string
	err := s.db.QueryRow(ctx, `
		UPDATE jobs SET
			state = CASE WHEN $5 OR attempts >= max_attempts THEN 'dead'::job_state ELSE 'pending'::job_state END,
			run_at = CASE WHEN $5 OR attempts >= max_attempts THEN run_at
				ELSE now() + make_interval(secs => $6::float8) END,
			finished_at = CASE WHEN $5 OR attempts >= max_attempts THEN now() END,
			lease_owner = NULL, lease_expires_at = NULL, last_error = $4::text,
			errors = `+appendError(4)+`,
			updated_at = now()
		WHERE id = $1 AND lease_owner = $2 AND attempts = $3 AND state = 'running'
		RETURNING state, run_at`,
		l.JobID, l.Owner, l.Attempt, msg, permanent, retryIn.Seconds()).Scan(&state, &out.RunAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, taskq.ErrLeaseLost
	}
	if err != nil {
		return out, fmt.Errorf("fail job %d: %w", l.JobID, err)
	}
	out.State = taskq.State(state)
	return out, nil
}

// ReclaimResult counts jobs whose leases expired.
type ReclaimResult struct {
	Retried int
	Dead    int
}

// ReclaimExpired returns jobs with expired leases to pending (or dead when out
// of attempts). The attempt that was in flight counts as used.
func (s *Store) ReclaimExpired(ctx context.Context, limit int) (ReclaimResult, error) {
	rows, err := s.db.Query(ctx, `
		WITH expired AS (
			SELECT id FROM jobs
			WHERE state = 'running' AND lease_expires_at < now()
			ORDER BY lease_expires_at
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs SET
			state = CASE WHEN attempts >= max_attempts THEN 'dead'::job_state ELSE 'pending'::job_state END,
			finished_at = CASE WHEN attempts >= max_attempts THEN now() END,
			run_at = now(),
			last_error = $2::text,
			errors = `+appendError(2)+`,
			lease_owner = NULL, lease_expires_at = NULL, updated_at = now()
		FROM expired WHERE jobs.id = expired.id
		RETURNING jobs.state`, limit, "lease expired: worker stopped heartbeating")
	if err != nil {
		return ReclaimResult{}, fmt.Errorf("reclaim: %w", err)
	}
	states, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return ReclaimResult{}, err
	}
	var res ReclaimResult
	for _, st := range states {
		if taskq.State(st) == taskq.StateDead {
			res.Dead++
		} else {
			res.Retried++
		}
	}
	return res, nil
}

// PruneFinished deletes up to limit terminal jobs that finished before cutoff.
func (s *Store) PruneFinished(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	tag, err := s.db.Exec(ctx, `
		DELETE FROM jobs WHERE id IN (
			SELECT id FROM jobs
			WHERE state IN ('succeeded', 'cancelled', 'dead') AND finished_at < $1
			LIMIT $2
		)`, cutoff, limit)
	if err != nil {
		return 0, fmt.Errorf("prune: %w", err)
	}
	return tag.RowsAffected(), nil
}

// Retry moves a dead or cancelled job back to pending with a fresh attempt budget.
func (s *Store) Retry(ctx context.Context, id int64) (taskq.Job, error) {
	job, err := scanJob(s.db.QueryRow(ctx, `
		UPDATE jobs SET state = 'pending', attempts = 0, run_at = now(), finished_at = NULL, updated_at = now()
		WHERE id = $1 AND state IN ('dead', 'cancelled')
		RETURNING `+jobColumns, id))
	if err == nil {
		return job, nil
	}
	var pgErr interface{ SQLState() string }
	if errors.As(err, &pgErr) && pgErr.SQLState() == "23505" {
		return job, fmt.Errorf("job %d: another active job holds its unique key: %w", id, taskq.ErrConflict)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return job, err
	}
	job, err = s.Get(ctx, id)
	if err != nil {
		return job, err
	}
	return job, fmt.Errorf("job %d is %s, only dead or cancelled jobs can be retried: %w", id, job.State, taskq.ErrConflict)
}
