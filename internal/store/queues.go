package store

import (
	"context"
	"fmt"

	"github.com/synthetics/go-taskq/pkg/taskq"
)

// SetPaused pauses or resumes a queue, creating it if needed. Pausing stops
// new dequeues; jobs already running finish normally.
func (s *Store) SetPaused(ctx context.Context, queue string, paused bool) error {
	if !taskq.ValidName(queue) {
		return &taskq.ValidationError{Field: "queue", Message: "invalid queue name"}
	}
	_, err := s.db.Exec(ctx, `
		INSERT INTO queues (name, paused) VALUES ($1, $2)
		ON CONFLICT (name) DO UPDATE SET paused = excluded.paused, updated_at = now()`, queue, paused)
	if err != nil {
		return fmt.Errorf("set paused %s: %w", queue, err)
	}
	return nil
}

// Stats returns per-queue counts. An empty queue name returns every queue.
func (s *Store) Stats(ctx context.Context, queue string) ([]taskq.QueueStats, error) {
	rows, err := s.db.Query(ctx, `
		SELECT q.name, q.paused, j.state::text, count(j.id),
			coalesce(extract(epoch FROM now() - min(j.run_at) FILTER (WHERE j.state = 'pending' AND j.run_at <= now())), 0)
		FROM queues q
		LEFT JOIN jobs j ON j.queue = q.name
		WHERE $1 = '' OR q.name = $1
		GROUP BY q.name, q.paused, j.state
		ORDER BY q.name`, queue)
	if err != nil {
		return nil, fmt.Errorf("stats: %w", err)
	}
	defer rows.Close()
	var out []taskq.QueueStats
	for rows.Next() {
		var (
			name   string
			paused bool
			state  *string
			count  int
			age    float64
		)
		if err := rows.Scan(&name, &paused, &state, &count, &age); err != nil {
			return nil, err
		}
		if len(out) == 0 || out[len(out)-1].Queue != name {
			counts := make(map[taskq.State]int, len(taskq.AllStates))
			for _, st := range taskq.AllStates {
				counts[st] = 0
			}
			out = append(out, taskq.QueueStats{Queue: name, Paused: paused, Counts: counts})
		}
		cur := &out[len(out)-1]
		if state != nil {
			cur.Counts[taskq.State(*state)] = count
		}
		cur.OldestPendingAge = max(cur.OldestPendingAge, age)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if queue != "" && len(out) == 0 {
		return nil, taskq.ErrNotFound
	}
	return out, nil
}
