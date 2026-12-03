// Package cron enqueues periodic jobs. Only one scheduler in a deployment
// fires schedules at a time; leadership is a Postgres session advisory lock.
package cron

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	robfig "github.com/robfig/cron/v3"

	"github.com/synthetics/go-taskq/internal/metrics"
	"github.com/synthetics/go-taskq/internal/store"
	"github.com/synthetics/go-taskq/pkg/taskq"
)

var parser = robfig.NewParser(robfig.SecondOptional | robfig.Minute | robfig.Hour | robfig.Dom | robfig.Month | robfig.Dow | robfig.Descriptor)

// Next returns the first fire time of spec strictly after t. Specs are
// standard 5-field cron, an optional leading seconds field, or descriptors
// such as @hourly and @every 30s. Times are evaluated in UTC.
func Next(spec string, t time.Time) (time.Time, error) {
	s, err := parser.Parse(spec)
	if err != nil {
		return time.Time{}, &taskq.ValidationError{Field: "spec", Message: err.Error()}
	}
	next := s.Next(t.UTC())
	if next.IsZero() {
		return time.Time{}, &taskq.ValidationError{Field: "spec", Message: "schedule never fires"}
	}
	return next, nil
}

// UniqueKey is the dedup key of jobs enqueued by a schedule. Sharing one key
// per schedule means a run is skipped while the previous one is still active.
func UniqueKey(schedule string) string { return "cron:" + schedule }

// Scheduler fires due schedules while it holds leadership.
type Scheduler struct {
	pool     *pgxpool.Pool
	log      *slog.Logger
	metrics  *metrics.Server
	interval time.Duration
	now      func() time.Time
	leader   atomic.Bool
}

// Options configure a Scheduler.
type Options struct {
	// Interval is both the tick while leading and the retry period for
	// followers trying to take over.
	Interval time.Duration
	Logger   *slog.Logger
	Metrics  *metrics.Server
	// Now overrides the clock in tests.
	Now func() time.Time
}

// NewScheduler builds a scheduler on pool.
func NewScheduler(pool *pgxpool.Pool, opts Options) *Scheduler {
	if opts.Interval <= 0 {
		opts.Interval = time.Second
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Scheduler{pool: pool, log: opts.Logger.With("component", "cron"), metrics: opts.Metrics, interval: opts.Interval, now: opts.Now}
}

// IsLeader reports whether this scheduler currently holds the lock.
func (s *Scheduler) IsLeader() bool { return s.leader.Load() }

const lockKey = `hashtext('taskq:cron:' || current_schema())`

// Run campaigns for leadership and fires schedules until ctx ends.
func (s *Scheduler) Run(ctx context.Context) error {
	for {
		if err := s.campaign(ctx); err != nil && ctx.Err() == nil {
			s.log.Error("cron leadership session failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(s.interval):
		}
	}
}

// campaign tries to take the lock once; if it wins, it leads until the
// session breaks or ctx ends.
func (s *Scheduler) campaign(ctx context.Context) error {
	// The advisory lock lives on this one session, so it is held outside the
	// pool for the whole leadership term.
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	var got bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(`+lockKey+`)`).Scan(&got); err != nil {
		return err
	}
	if !got {
		return nil
	}
	s.setLeader(true)
	s.log.Info("became cron leader")
	defer func() {
		s.setLeader(false)
		// note: unlock on a fresh context; if the session itself is broken the
		// lock is already gone with it
		uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, err := conn.Exec(uctx, `SELECT pg_advisory_unlock(`+lockKey+`)`); err != nil {
			conn.Conn().Close(uctx) //nolint:errcheck // closing drops the lock server-side
		}
		s.log.Info("stepped down as cron leader")
	}()

	t := time.NewTicker(s.interval)
	defer t.Stop()
	for {
		if err := conn.Ping(ctx); err != nil {
			return fmt.Errorf("leader session lost: %w", err)
		}
		if _, err := s.Tick(ctx); err != nil && ctx.Err() == nil {
			s.log.Error("cron tick failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

func (s *Scheduler) setLeader(v bool) {
	s.leader.Store(v)
	s.metrics.SetCronLeader(v)
}

// Tick fires every due schedule once and returns how many jobs it enqueued.
// A schedule that missed several fire times (e.g. during an outage) fires
// only once and then resumes from the next future time.
func (s *Scheduler) Tick(ctx context.Context) (int, error) {
	now := s.now()
	fired := 0
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		st := store.New(tx)
		due, err := st.DueSchedules(ctx, now, 100)
		if err != nil {
			return err
		}
		for _, sch := range due {
			next, err := Next(sch.Spec, now)
			if err != nil {
				// A spec that stopped parsing should not block the others; park it.
				s.log.Error("invalid cron spec, disabling", "schedule", sch.Name, "err", err)
				if _, err := tx.Exec(ctx, `UPDATE cron_schedules SET enabled = false, updated_at = now() WHERE name = $1`, sch.Name); err != nil {
					return err
				}
				continue
			}
			res, err := st.Enqueue(ctx, taskq.EnqueueRequest{
				Queue: sch.Queue, Kind: sch.Kind, Payload: sch.Payload,
				Priority: sch.Priority, MaxAttempts: sch.MaxAttempts, UniqueKey: UniqueKey(sch.Name),
			})
			var ve *taskq.ValidationError
			switch {
			case errors.As(err, &ve):
				s.log.Error("cron schedule produces invalid job, skipping run", "schedule", sch.Name, "err", err)
			case err != nil:
				return fmt.Errorf("enqueue for schedule %s: %w", sch.Name, err)
			case res.Duplicate:
				s.log.Warn("previous run still active, skipping", "schedule", sch.Name, "job_id", res.Job.ID)
			default:
				fired++
				s.metrics.CronFired(sch.Name)
				s.log.Info("cron fired", "schedule", sch.Name, "job_id", res.Job.ID, "next_run_at", next)
			}
			if err := st.AdvanceSchedule(ctx, sch.Name, now, next); err != nil {
				return err
			}
		}
		return nil
	})
	return fired, err
}
