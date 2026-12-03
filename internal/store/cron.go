package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/synthetics/go-taskq/pkg/taskq"
)

const cronColumns = `name, spec, queue, kind, payload, priority, max_attempts, enabled,
	next_run_at, last_run_at, created_at, updated_at`

func scanSchedule(row pgx.Row) (taskq.CronSchedule, error) {
	var c taskq.CronSchedule
	err := row.Scan(&c.Name, &c.Spec, &c.Queue, &c.Kind, &c.Payload, &c.Priority, &c.MaxAttempts,
		&c.Enabled, &c.NextRunAt, &c.LastRunAt, &c.CreatedAt, &c.UpdatedAt)
	return c, err
}

// UpsertSchedule creates or replaces a schedule. The caller computes
// NextRunAt from the spec so the store does not depend on a cron parser.
func (s *Store) UpsertSchedule(ctx context.Context, c taskq.CronSchedule) (taskq.CronSchedule, error) {
	payload := []byte(c.Payload)
	if len(payload) == 0 {
		payload = []byte("{}")
	}
	return scanSchedule(s.db.QueryRow(ctx, `
		INSERT INTO cron_schedules (name, spec, queue, kind, payload, priority, max_attempts, enabled, next_run_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (name) DO UPDATE SET
			spec = excluded.spec, queue = excluded.queue, kind = excluded.kind, payload = excluded.payload,
			priority = excluded.priority, max_attempts = excluded.max_attempts, enabled = excluded.enabled,
			next_run_at = excluded.next_run_at, updated_at = now()
		RETURNING `+cronColumns,
		c.Name, c.Spec, c.Queue, c.Kind, payload, c.Priority, c.MaxAttempts, c.Enabled, c.NextRunAt))
}

// GetSchedule returns one schedule.
func (s *Store) GetSchedule(ctx context.Context, name string) (taskq.CronSchedule, error) {
	c, err := scanSchedule(s.db.QueryRow(ctx, `SELECT `+cronColumns+` FROM cron_schedules WHERE name = $1`, name))
	return c, notFound(err)
}

// ListSchedules returns all schedules ordered by name.
func (s *Store) ListSchedules(ctx context.Context) ([]taskq.CronSchedule, error) {
	rows, err := s.db.Query(ctx, `SELECT `+cronColumns+` FROM cron_schedules ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []taskq.CronSchedule{}
	for rows.Next() {
		c, err := scanSchedule(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// DeleteSchedule removes a schedule; jobs it already enqueued are untouched.
func (s *Store) DeleteSchedule(ctx context.Context, name string) error {
	tag, err := s.db.Exec(ctx, `DELETE FROM cron_schedules WHERE name = $1`, name)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return taskq.ErrNotFound
	}
	return nil
}

// DueSchedules locks enabled schedules whose next run is at or before now.
// Call it inside a transaction so the lock covers enqueueing and advancing.
func (s *Store) DueSchedules(ctx context.Context, now time.Time, limit int) ([]taskq.CronSchedule, error) {
	rows, err := s.db.Query(ctx, `
		SELECT `+cronColumns+` FROM cron_schedules
		WHERE enabled AND next_run_at <= $1
		ORDER BY next_run_at
		LIMIT $2
		FOR UPDATE SKIP LOCKED`, now, limit)
	if err != nil {
		return nil, fmt.Errorf("due schedules: %w", err)
	}
	defer rows.Close()
	var out []taskq.CronSchedule
	for rows.Next() {
		c, err := scanSchedule(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// AdvanceSchedule records a fire time and the next one.
func (s *Store) AdvanceSchedule(ctx context.Context, name string, fired, next time.Time) error {
	tag, err := s.db.Exec(ctx, `
		UPDATE cron_schedules SET last_run_at = $2, next_run_at = $3, updated_at = now() WHERE name = $1`,
		name, fired, next)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return taskq.ErrNotFound
	}
	return nil
}
